//! OpenAI-compatible HTTP embedding client resolving `services.embedding`
//! from `data/user/settings/model_catalog.json` (or explicit env overrides).

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Duration;

use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::RagError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingProfile {
    pub binding: String,
    pub endpoint_url: String,
    pub api_key: String,
    pub model: String,
    pub extra_headers: HashMap<String, String>,
}

/// Resolve active embedding profile from `DEEPTUTOR_EMBEDDING_BASE_URL` + `DEEPTUTOR_EMBEDDING_MODEL`
/// first, then `data/user/settings/model_catalog.json -> services.embedding`.
pub fn resolve_active_embedding(paths: &RuntimePaths) -> Option<EmbeddingProfile> {
    if let (Ok(base_url), Ok(model)) = (
        std::env::var("DEEPTUTOR_EMBEDDING_BASE_URL"),
        std::env::var("DEEPTUTOR_EMBEDDING_MODEL"),
    ) {
        let endpoint_url = normalize_embedding_endpoint(base_url.trim());
        let model = model.trim().to_string();
        if !endpoint_url.is_empty() && !model.is_empty() {
            let api_key = std::env::var("DEEPTUTOR_EMBEDDING_API_KEY")
                .unwrap_or_else(|_| "sk-local".to_string());
            return Some(EmbeddingProfile {
                binding: "openai".to_string(),
                endpoint_url,
                api_key,
                model,
                extra_headers: HashMap::new(),
            });
        }
    }

    let catalog_path = paths.settings_dir().join("model_catalog.json");
    resolve_embedding_from_catalog(&catalog_path)
}

pub fn resolve_embedding_from_catalog(path: &Path) -> Option<EmbeddingProfile> {
    if !path.is_file() {
        return None;
    }
    let raw = fs::read_to_string(path).ok()?;
    let root: Value = serde_json::from_str(&raw).ok()?;
    let emb = root.get("services")?.get("embedding")?;
    let active_pid = emb
        .get("active_profile_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty());
    let profiles = emb.get("profiles")?.as_array()?;
    let profile = active_pid
        .and_then(|pid| {
            profiles
                .iter()
                .find(|p| p.get("id").and_then(Value::as_str) == Some(pid))
        })
        .or_else(|| profiles.first())?;

    let active_mid = emb
        .get("active_model_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            profile
                .get("active_model_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        });
    let models = profile.get("models").and_then(Value::as_array)?;
    let model_entry = active_mid
        .and_then(|mid| {
            models.iter().find(|m| {
                m.get("id").and_then(Value::as_str) == Some(mid)
                    || m.get("model").and_then(Value::as_str) == Some(mid)
            })
        })
        .or_else(|| models.first())?;
    let model = model_entry
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    if model.is_empty() {
        return None;
    }

    let conn_id = model_entry
        .pointer("/provider_ref/connection_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            profile
                .pointer("/provider_ref/connection_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            profile
                .get("connection_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        });
    let conn = conn_id.and_then(|cid| {
        root.get("connections")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
            })
    });

    let pick_str = |key: &str| -> String {
        profile
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                conn.and_then(|c| c.get(key))
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("")
            .trim()
            .to_string()
    };

    let binding = pick_str("binding").to_ascii_lowercase();
    let base_url = pick_str("base_url");
    let api_key = pick_str("api_key");
    if base_url.is_empty() {
        return None;
    }

    let mut extra_headers = HashMap::new();
    for src in [conn, Some(profile)] {
        if let Some(hdrs) = src
            .and_then(|s| s.get("extra_headers"))
            .and_then(Value::as_object)
        {
            for (k, v) in hdrs {
                if let Some(vs) = v.as_str() {
                    extra_headers.insert(k.clone(), vs.to_string());
                }
            }
        }
    }

    Some(EmbeddingProfile {
        binding,
        endpoint_url: normalize_embedding_endpoint(&base_url),
        api_key,
        model,
        extra_headers,
    })
}

/// Normalize either a base URL (`https://api.openai.com/v1`) or a fully-qualified
/// `/embeddings` endpoint URL (DeepTutor v1.3+ convention) into the exact POST URL.
pub fn normalize_embedding_endpoint(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.ends_with("/embeddings") || trimmed.ends_with("/api/embed") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/embeddings")
    }
}

/// Call an OpenAI-compatible `/embeddings` endpoint in batches of 32 texts.
pub async fn embed_texts(
    client: &reqwest::Client,
    profile: &EmbeddingProfile,
    texts: &[String],
) -> Result<Vec<Vec<f32>>, RagError> {
    if texts.is_empty() {
        return Ok(Vec::new());
    }
    let mut all_vectors = Vec::with_capacity(texts.len());
    for chunk in texts.chunks(32) {
        let mut req = client
            .post(&profile.endpoint_url)
            .timeout(Duration::from_secs(45))
            .json(&json!({
                "model": profile.model,
                "input": chunk,
            }));
        if !profile.api_key.is_empty() {
            req = req.bearer_auth(&profile.api_key);
        }
        for (k, v) in &profile.extra_headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            return Err(RagError::Provider(format!(
                "Embedding endpoint returned HTTP {}",
                resp.status()
            )));
        }
        let body: Value = resp.json().await?;
        let data = body.get("data").and_then(Value::as_array).ok_or_else(|| {
            RagError::Provider("Embedding response missing `data` array".to_string())
        })?;

        // Respect `index` field when present so ordering matches input slice verbatim.
        let mut indexed: Vec<(usize, Vec<f32>)> = Vec::with_capacity(data.len());
        for (fallback_i, row) in data.iter().enumerate() {
            let idx = row
                .get("index")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(fallback_i);
            let vec: Vec<f32> = row
                .get("embedding")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    RagError::Provider("Embedding item missing `embedding` array".to_string())
                })?
                .iter()
                .filter_map(|v| v.as_f64().map(|f| f as f32))
                .collect();
            indexed.push((idx, vec));
        }
        indexed.sort_by_key(|(idx, _)| *idx);
        if indexed.len() != chunk.len() {
            return Err(RagError::Provider(format!(
                "Embedding count mismatch: expected {}, got {}",
                chunk.len(),
                indexed.len()
            )));
        }
        for (_, v) in indexed {
            all_vectors.push(v);
        }
    }
    Ok(all_vectors)
}
