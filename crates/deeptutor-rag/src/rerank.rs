//! Dual-mode `M-04` Reranker:
//! - External HTTP `/rerank` API (Cohere / Jina / SiliconFlow / vLLM / TEI compatible)
//!   configured via `DEEPTUTOR_RERANK_BASE_URL` + `DEEPTUTOR_RERANK_MODEL` (+ optional `DEEPTUTOR_RERANK_API_KEY`)
//!   or `model_catalog.json` `services.rerank`.
//! - Pure-Rust local cross-term lexical + phrase-proximity + bigram reranker fallback
//!   so reranking always runs natively with zero Python dependencies.

use std::collections::HashSet;
use std::fs;
use std::time::Duration;

use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::RagError;
use crate::index::{RagHit, tokenize_bilingual};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerankProfile {
    pub base_url: String,
    pub model: String,
    pub api_key: String,
}

impl RerankProfile {
    pub fn rerank_endpoint(&self) -> String {
        let trimmed = self.base_url.trim_end_matches('/');
        if trimmed.ends_with("/rerank") {
            trimmed.to_string()
        } else {
            format!("{trimmed}/rerank")
        }
    }
}

/// Resolve active HTTP rerank profile from env vars or `model_catalog.json` (`services.rerank`).
pub fn resolve_active_rerank(paths: &RuntimePaths) -> Option<RerankProfile> {
    if let (Ok(base_url), Ok(model)) = (
        std::env::var("DEEPTUTOR_RERANK_BASE_URL"),
        std::env::var("DEEPTUTOR_RERANK_MODEL"),
    ) && !base_url.trim().is_empty()
        && !model.trim().is_empty()
    {
        return Some(RerankProfile {
            base_url: base_url.trim().to_string(),
            model: model.trim().to_string(),
            api_key: std::env::var("DEEPTUTOR_RERANK_API_KEY")
                .unwrap_or_default()
                .trim()
                .to_string(),
        });
    }

    let catalog_path = paths.settings_dir().join("model_catalog.json");
    let raw = fs::read_to_string(catalog_path).ok()?;
    let val: Value = serde_json::from_str(&raw).ok()?;
    let svc = val.get("services")?.get("rerank")?;
    let active_pid = svc.get("active_profile_id").and_then(Value::as_str)?;
    let active_mid = svc.get("active_model_id").and_then(Value::as_str);
    let profiles = svc.get("profiles")?.as_array()?;
    let profile = profiles
        .iter()
        .find(|p| p.get("id").and_then(Value::as_str) == Some(active_pid))?;
    let base_url = profile.get("base_url").and_then(Value::as_str)?.trim();
    if base_url.is_empty() {
        return None;
    }
    let api_key = profile
        .get("api_key")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let models = profile.get("models").and_then(Value::as_array)?;
    let model_name = models
        .iter()
        .find(|m| active_mid.is_none() || m.get("id").and_then(Value::as_str) == active_mid)
        .or_else(|| models.first())
        .and_then(|m| m.get("model").and_then(Value::as_str))?
        .trim()
        .to_string();
    if model_name.is_empty() {
        return None;
    }

    Some(RerankProfile {
        base_url: base_url.to_string(),
        model: model_name,
        api_key,
    })
}

/// Rerank candidate hits using external HTTP `/rerank` when configured, falling back to
/// pure-Rust cross-term coverage & proximity reranking.
pub async fn rerank_hits(
    query: &str,
    hits: Vec<RagHit>,
    top_k: usize,
    client: &reqwest::Client,
    profile: Option<&RerankProfile>,
) -> Result<(Vec<RagHit>, &'static str), RagError> {
    if hits.is_empty() {
        return Ok((hits, "none"));
    }
    let k = top_k.clamp(1, hits.len());

    if let Some(prof) = profile
        && let Ok(reranked) = rerank_via_http(query, &hits, k, client, prof).await
    {
        return Ok((reranked, "external_http_rerank"));
    }

    Ok((rerank_local_rust(query, hits, k), "rust_lexical_rerank"))
}

async fn rerank_via_http(
    query: &str,
    hits: &[RagHit],
    top_n: usize,
    client: &reqwest::Client,
    profile: &RerankProfile,
) -> Result<Vec<RagHit>, RagError> {
    let docs: Vec<&str> = hits.iter().map(|h| h.snippet.as_str()).collect();
    let mut req = client
        .post(profile.rerank_endpoint())
        .timeout(Duration::from_secs(30))
        .json(&json!({
            "model": profile.model,
            "query": query,
            "documents": docs,
            "top_n": top_n,
        }));
    if !profile.api_key.is_empty() {
        req = req.bearer_auth(&profile.api_key);
    }
    let resp = req.send().await?;
    if !resp.status().is_success() {
        return Err(RagError::Provider(format!("Rerank HTTP {}", resp.status())));
    }
    let body: Value = resp.json().await?;
    let results = body
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| RagError::Provider("Missing results array in rerank response".into()))?;

    let mut out = Vec::with_capacity(top_n);
    for item in results {
        let Some(idx) = item
            .get("index")
            .and_then(Value::as_u64)
            .map(|n| n as usize)
        else {
            continue;
        };
        if idx >= hits.len() {
            continue;
        }
        let mut h = hits[idx].clone();
        if let Some(score) = item
            .get("relevance_score")
            .or_else(|| item.get("score"))
            .and_then(Value::as_f64)
        {
            h.score = (score * 100_000.0).round() / 100_000.0;
        }
        out.push(h);
    }
    out.sort_by(|a, b| b.score.total_cmp(&a.score));
    out.truncate(top_n);
    Ok(out)
}

/// Pure-Rust local reranker combining exact phrase match, query term coverage,
/// adjacent bigram overlap, and original retrieval rank stability.
pub fn rerank_local_rust(query: &str, hits: Vec<RagHit>, top_k: usize) -> Vec<RagHit> {
    let q_lower = query.trim().to_lowercase();
    let q_tokens = tokenize_bilingual(&q_lower);
    let q_unique: HashSet<&str> = q_tokens.iter().map(String::as_str).collect();
    let q_bigrams: HashSet<(&str, &str)> = q_tokens
        .windows(2)
        .map(|w| (w[0].as_str(), w[1].as_str()))
        .collect();

    let mut rescored: Vec<(RagHit, f64)> = hits
        .into_iter()
        .enumerate()
        .map(|(orig_rank, hit)| {
            let d_lower = hit.snippet.to_lowercase();
            let d_tokens = tokenize_bilingual(&d_lower);
            let d_set: HashSet<&str> = d_tokens.iter().map(String::as_str).collect();

            let coverage = if q_unique.is_empty() {
                0.0
            } else {
                q_unique.intersection(&d_set).count() as f64 / q_unique.len() as f64
            };
            let phrase_bonus = if !q_lower.is_empty() && d_lower.contains(&q_lower) {
                0.65
            } else {
                0.0
            };
            let bigram_bonus = if q_bigrams.is_empty() {
                0.0
            } else {
                let matched_bg = d_tokens
                    .windows(2)
                    .filter(|w| q_bigrams.contains(&(w[0].as_str(), w[1].as_str())))
                    .count()
                    .min(q_bigrams.len());
                0.35 * (matched_bg as f64 / q_bigrams.len() as f64)
            };
            let prior = 0.25 / (1.0 + orig_rank as f64);
            let total = coverage + phrase_bonus + bigram_bonus + prior;
            (hit, total)
        })
        .collect();

    rescored.sort_by(|a, b| b.1.total_cmp(&a.1));
    rescored.truncate(top_k);
    rescored
        .into_iter()
        .map(|(mut hit, score)| {
            hit.score = (score * 100_000.0).round() / 100_000.0;
            hit
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::post;
    use tokio::net::TcpListener;

    fn sample_hit(id: &str, snippet: &str, score: f64) -> RagHit {
        RagHit {
            chunk_id: id.to_string(),
            doc_id: id.to_string(),
            filename: format!("{id}.md"),
            chunk_index: 0,
            score,
            bm25_rank: None,
            vector_rank: None,
            snippet: snippet.to_string(),
        }
    }

    #[tokio::test]
    async fn reranks_via_local_rust_and_external_http_api() {
        let hits = vec![
            sample_hit("weak", "Energy is a general physics quantity.", 0.9),
            sample_hit(
                "exact",
                "Parseval theorem states total energy in time and frequency domains are equal.",
                0.4,
            ),
        ];
        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // 1. Local pure-Rust reranker promotes exact phrase/coverage match
        let (local, engine) = rerank_hits(
            "Parseval theorem total energy",
            hits.clone(),
            2,
            &client,
            None,
        )
        .await
        .unwrap();
        assert_eq!(engine, "rust_lexical_rerank");
        assert_eq!(local[0].chunk_id, "exact");

        // 2. External HTTP `/rerank` endpoint override
        let app = Router::new().route(
            "/v1/rerank",
            post(|| async {
                axum::Json(json!({
                    "results": [
                        {"index": 1, "relevance_score": 0.987},
                        {"index": 0, "relevance_score": 0.111}
                    ]
                }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let prof = RerankProfile {
            base_url: format!("http://{addr}/v1"),
            model: "bge-reranker-v2-m3".to_string(),
            api_key: "sk-test".to_string(),
        };
        let (remote, engine_ext) = rerank_hits("Parseval", hits, 2, &client, Some(&prof))
            .await
            .unwrap();
        assert_eq!(engine_ext, "external_http_rerank");
        assert_eq!(remote[0].chunk_id, "exact");
        assert!((remote[0].score - 0.987).abs() < 1e-4);
    }
}
