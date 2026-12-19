//! Dual-Mode `M-02` LightRAG / EdgeQuake dual-level knowledge graph engine:
//! - `BuiltInRust`: builds/loads a local entity, relation, and community knowledge graph
//!   directly from a KB's indexed chunks, supporting `local`, `global`, `naive`, and `hybrid` (RRF) retrieval.
//! - `ExternalHttp (LightRagServer)`: delegates ingest, query, and graph inspection to an
//!   external HKUDS `lightrag-server` (`POST /query`, `POST /documents/text`, `GET /graphs`).
//! - `ExternalHttp (EdgeQuake)`: delegates ingest, query, and graph inspection to a
//!   Rust-native `EdgeQuake` GraphRAG server (`GET /api/v1/health`, `POST /api/v1/documents/upload`
//!   with optional `X-Use-Vision: true`, `POST /api/v1/query` across all 6 modes
//!   `naive`/`local`/`global`/`hybrid`/`mix`/`bypass`, and `GET /api/v1/graph`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::Duration;

use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::RagError;
use crate::embedder::EmbeddingProfile;
use crate::graph::KnowledgeGraph;
use crate::index::{HybridRagIndex, RagHit, RagSearchResult, tokenize_bilingual};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalProtocol {
    LightRagServer,
    EdgeQuake,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LightRagMode {
    BuiltInRust,
    ExternalHttp {
        protocol: ExternalProtocol,
        base_url: String,
        api_key: Option<String>,
        workspace_id: Option<String>,
        tenant_id: Option<String>,
        use_vision: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalIngestResult {
    pub ingested: bool,
    pub engine: String,
    pub document_id: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityNode {
    pub name: String,
    pub degree: usize,
    pub chunk_count: usize,
    pub neighbors: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelationEdge {
    pub source: String,
    pub target: String,
    pub weight: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LightRagSearchResult {
    pub query: String,
    pub kb_name: String,
    pub mode: String,
    pub engine: String,
    pub answer_context: String,
    pub matched_entities: Vec<EntityNode>,
    pub matched_relations: Vec<RelationEdge>,
    #[serde(default)]
    pub community_summaries: Vec<String>,
    pub hits: Vec<RagHit>,
}

/// Extract salient entities (capitalized multi-word phrases, technical identifiers, and CJK 2-4 char bigrams)
/// from a chunk of text for lightweight graph indexing.
pub fn extract_entities(text: &str) -> Vec<String> {
    let mut entities: BTreeSet<String> = BTreeSet::new();

    // 1. Capitalized English terms / multi-word proper concepts (e.g. "Fourier Transform", "Parseval")
    let mut phrase: Vec<String> = Vec::new();
    for raw_word in text.split(|c: char| !c.is_alphanumeric() && c != '-' && c != '_') {
        let w = raw_word.trim_matches(|c: char| c == '-' || c == '_');
        if w.len() >= 2
            && w.chars().next().is_some_and(|c| c.is_ascii_uppercase())
            && !is_common_sentence_starter(w)
        {
            phrase.push(w.to_string());
        } else {
            if !phrase.is_empty() {
                let joined = phrase.join(" ");
                if joined.len() >= 3 {
                    entities.insert(joined);
                }
                if phrase.len() > 1 {
                    for single in &phrase {
                        if single.len() >= 4 {
                            entities.insert(single.clone());
                        }
                    }
                }
                phrase.clear();
            }
        }
    }
    if !phrase.is_empty() {
        let joined = phrase.join(" ");
        if joined.len() >= 3 {
            entities.insert(joined);
        }
    }

    // 2. CJK contiguous runs (2..=4 chars)
    let mut cjk_run: Vec<char> = Vec::new();
    for ch in text.chars() {
        if ('\u{4e00}'..='\u{9fff}').contains(&ch) {
            cjk_run.push(ch);
        } else {
            flush_cjk_entities(&cjk_run, &mut entities);
            cjk_run.clear();
        }
    }
    flush_cjk_entities(&cjk_run, &mut entities);

    entities.into_iter().take(48).collect()
}

fn flush_cjk_entities(run: &[char], out: &mut BTreeSet<String>) {
    if run.len() >= 2 {
        let capped = run.len().min(4);
        let term: String = run[..capped].iter().collect();
        out.insert(term);
        if run.len() >= 4 {
            let tail: String = run[run.len() - 2..].iter().collect();
            out.insert(tail);
        }
    }
}

fn is_common_sentence_starter(w: &str) -> bool {
    matches!(
        w,
        "The"
            | "This"
            | "That"
            | "These"
            | "Those"
            | "When"
            | "Where"
            | "What"
            | "Which"
            | "With"
            | "From"
            | "Into"
            | "Here"
            | "There"
            | "Note"
            | "Section"
            | "Chapter"
            | "Figure"
            | "Table"
    )
}

#[derive(Debug, Clone)]
pub struct DualModeLightRag {
    mode: LightRagMode,
}

impl DualModeLightRag {
    pub fn builtin() -> Self {
        Self {
            mode: LightRagMode::BuiltInRust,
        }
    }

    pub fn external_http(base_url: impl Into<String>, api_key: Option<String>) -> Self {
        Self {
            mode: LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::LightRagServer,
                base_url: base_url.into().trim_end_matches('/').to_string(),
                api_key: api_key.filter(|s| !s.trim().is_empty()),
                workspace_id: None,
                tenant_id: None,
                use_vision: false,
            },
        }
    }

    pub fn edgequake(
        base_url: impl Into<String>,
        api_key: Option<String>,
        workspace_id: Option<String>,
        tenant_id: Option<String>,
        use_vision: bool,
    ) -> Self {
        Self {
            mode: LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::EdgeQuake,
                base_url: base_url.into().trim_end_matches('/').to_string(),
                api_key: api_key.filter(|s| !s.trim().is_empty()),
                workspace_id: workspace_id.filter(|s| !s.trim().is_empty()),
                tenant_id: tenant_id.filter(|s| !s.trim().is_empty()),
                use_vision,
            },
        }
    }

    pub fn from_env() -> Self {
        if let Ok(url) = std::env::var("DEEPTUTOR_LIGHTRAG_URL") {
            let trimmed = url.trim();
            if !trimmed.is_empty() {
                let api_key = std::env::var("DEEPTUTOR_LIGHTRAG_API_KEY").ok();
                return Self::external_http(trimmed, api_key);
            }
        }
        if let Ok(url) = std::env::var("DEEPTUTOR_EDGEQUAKE_URL") {
            let trimmed = url.trim();
            if !trimmed.is_empty() {
                return Self::edgequake_from_env(trimmed);
            }
        }
        Self::builtin()
    }

    fn edgequake_from_env(base_url: &str) -> Self {
        let api_key = std::env::var("DEEPTUTOR_EDGEQUAKE_API_KEY").ok();
        let workspace_id = std::env::var("DEEPTUTOR_EDGEQUAKE_WORKSPACE_ID").ok();
        let tenant_id = std::env::var("DEEPTUTOR_EDGEQUAKE_TENANT_ID").ok();
        let use_vision = std::env::var("DEEPTUTOR_EDGEQUAKE_USE_VISION")
            .ok()
            .is_some_and(|v| {
                matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
            });
        Self::edgequake(base_url, api_key, workspace_id, tenant_id, use_vision)
    }

    /// Resolve the active GraphRAG / LightRAG engine from per-KB `metadata.json`,
    /// `settings_dir/rag_pipelines.json`, and environment variables (`DEEPTUTOR_EDGEQUAKE_URL`,
    /// `DEEPTUTOR_LIGHTRAG_URL`), supporting both offline local instances and online third-party endpoints.
    pub fn from_env_and_settings(
        settings_dir: &Path,
        kb_dir: Option<&Path>,
        preferred_provider: Option<&str>,
    ) -> Self {
        let pref = preferred_provider.unwrap_or("").trim().to_ascii_lowercase();

        let kb_meta: Option<Value> = kb_dir
            .map(|d| d.join("metadata.json"))
            .and_then(|p| fs::read_to_string(p).ok())
            .and_then(|s| serde_json::from_str(&s).ok());
        let pipe_cfg: Option<Value> = fs::read_to_string(settings_dir.join("rag_pipelines.json"))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok());

        let extract_str = |obj: &Value, keys: &[&str]| -> Option<String> {
            for k in keys {
                if let Some(s) = obj.get(*k).and_then(Value::as_str) {
                    let t = s.trim();
                    if !t.is_empty() {
                        return Some(t.to_string());
                    }
                }
            }
            None
        };

        let parse_edgequake_obj = |obj: &Value| -> Option<Self> {
            let url = extract_str(obj, &["base_url", "api_base_url", "url", "server_url"])?;
            let api_key = extract_str(obj, &["api_key", "api_token", "token"]);
            let workspace_id = extract_str(obj, &["workspace_id", "workspace"]);
            let tenant_id = extract_str(obj, &["tenant_id", "tenant"]);
            let use_vision = obj
                .get("use_vision")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Some(Self::edgequake(
                url,
                api_key,
                workspace_id,
                tenant_id,
                use_vision,
            ))
        };

        let parse_lightrag_obj = |obj: &Value| -> Option<Self> {
            let url = extract_str(obj, &["base_url", "api_base_url", "url", "server_url"])?;
            let api_key = extract_str(obj, &["api_key", "api_token", "token"]);
            Some(Self::external_http(url, api_key))
        };

        // 1. Explicit EdgeQuake preference
        if pref == "edgequake" {
            if let Some(cc) = kb_meta.as_ref().and_then(|m| m.get("connector_config"))
                && let Some(e) = parse_edgequake_obj(cc)
            {
                return e;
            }
            if let Some(p) = pipe_cfg
                .as_ref()
                .and_then(|c| c.pointer("/pipelines/edgequake"))
                && let Some(e) = parse_edgequake_obj(p)
            {
                return e;
            }
            if let Ok(url) = std::env::var("DEEPTUTOR_EDGEQUAKE_URL")
                && !url.trim().is_empty()
            {
                return Self::edgequake_from_env(url.trim());
            }
            return Self::builtin();
        }

        // 2. Explicit LightRAG Server preference
        if matches!(pref.as_str(), "lightrag-server" | "lightrag_server") {
            if let Some(cc) = kb_meta.as_ref().and_then(|m| m.get("connector_config"))
                && let Some(e) = parse_lightrag_obj(cc)
            {
                return e;
            }
            if let Some(p) = pipe_cfg.as_ref().and_then(|c| {
                c.pointer("/pipelines/lightrag-server")
                    .or_else(|| c.pointer("/pipelines/lightrag_server"))
                    .or_else(|| c.pointer("/pipelines/lightrag"))
            }) && let Some(e) = parse_lightrag_obj(p)
            {
                return e;
            }
            if let Ok(url) = std::env::var("DEEPTUTOR_LIGHTRAG_URL")
                && !url.trim().is_empty()
            {
                let api_key = std::env::var("DEEPTUTOR_LIGHTRAG_API_KEY").ok();
                return Self::external_http(url.trim(), api_key);
            }
            return Self::builtin();
        }

        // 3. Auto-detect from KB metadata (`rag_provider` / `type` + `connector_config`)
        if let Some(meta) = kb_meta.as_ref() {
            let kb_prov = meta
                .get("rag_provider")
                .or_else(|| meta.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let cc = meta.get("connector_config").unwrap_or(meta);
            if kb_prov == "edgequake" {
                if let Some(e) = parse_edgequake_obj(cc) {
                    return e;
                }
                if let Some(p) = pipe_cfg
                    .as_ref()
                    .and_then(|c| c.pointer("/pipelines/edgequake"))
                    && let Some(e) = parse_edgequake_obj(p)
                {
                    return e;
                }
            } else if matches!(kb_prov.as_str(), "lightrag-server" | "lightrag_server") {
                if let Some(e) = parse_lightrag_obj(cc) {
                    return e;
                }
                if let Some(p) = pipe_cfg
                    .as_ref()
                    .and_then(|c| c.pointer("/pipelines/lightrag-server"))
                    && let Some(e) = parse_lightrag_obj(p)
                {
                    return e;
                }
            }
        }

        // 4. Settings `rag_pipelines.json` global external mode
        if let Some(cfg) = pipe_cfg.as_ref() {
            let eq_mode = cfg
                .pointer("/modes/edgequake")
                .and_then(Value::as_str)
                .unwrap_or("");
            if eq_mode.eq_ignore_ascii_case("external")
                && let Some(p) = cfg.pointer("/pipelines/edgequake")
                && let Some(e) = parse_edgequake_obj(p)
            {
                return e;
            }
            let lr_mode = cfg
                .pointer("/modes/lightrag")
                .and_then(Value::as_str)
                .unwrap_or("");
            if lr_mode.eq_ignore_ascii_case("external")
                && let Some(p) = cfg
                    .pointer("/pipelines/lightrag-server")
                    .or_else(|| cfg.pointer("/pipelines/lightrag"))
                && let Some(e) = parse_lightrag_obj(p)
            {
                return e;
            }
        }

        Self::from_env()
    }

    pub fn mode(&self) -> &LightRagMode {
        &self.mode
    }

    pub fn is_external(&self) -> bool {
        matches!(self.mode, LightRagMode::ExternalHttp { .. })
    }

    pub fn engine_label(&self) -> &'static str {
        match &self.mode {
            LightRagMode::BuiltInRust => "built_in_rust",
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::EdgeQuake,
                ..
            } => "edgequake",
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::LightRagServer,
                ..
            } => "external_http",
        }
    }

    /// Check connectivity to the configured GraphRAG engine.
    pub async fn health_check(&self, client: &reqwest::Client) -> Result<Value, RagError> {
        match &self.mode {
            LightRagMode::BuiltInRust => Ok(json!({
                "ok": true,
                "engine": "built_in_rust",
                "status": "ready",
            })),
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::EdgeQuake,
                base_url,
                api_key,
                workspace_id,
                tenant_id,
                ..
            } => {
                let mut req = client
                    .get(format!("{base_url}/api/v1/health"))
                    .timeout(Duration::from_secs(8));
                req = apply_edgequake_headers(
                    req,
                    api_key.as_deref(),
                    workspace_id.as_deref(),
                    tenant_id.as_deref(),
                );
                let resp = req.send().await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let parsed: Value =
                    serde_json::from_str(&body).unwrap_or_else(|_| json!({ "raw": body }));
                Ok(json!({
                    "ok": status.is_success(),
                    "engine": "edgequake",
                    "status_code": status.as_u16(),
                    "details": parsed,
                }))
            }
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::LightRagServer,
                base_url,
                api_key,
                ..
            } => {
                let mut req = client
                    .get(format!("{base_url}/health"))
                    .timeout(Duration::from_secs(8));
                if let Some(key) = api_key.as_deref() {
                    req = req.header("X-API-Key", key);
                }
                let resp = req.send().await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                Ok(json!({
                    "ok": status.is_success() || status.as_u16() < 500,
                    "engine": "lightrag_server",
                    "status_code": status.as_u16(),
                    "details": body,
                }))
            }
        }
    }

    /// Push a document into an external `EdgeQuake` or `lightrag-server` instance.
    #[allow(clippy::too_many_arguments)]
    pub async fn ingest_document(
        &self,
        kb_name: &str,
        filename: &str,
        markdown_text: &str,
        raw_bytes: Option<&[u8]>,
        use_vision_override: Option<bool>,
        client: &reqwest::Client,
    ) -> Result<ExternalIngestResult, RagError> {
        match &self.mode {
            LightRagMode::BuiltInRust => Ok(ExternalIngestResult {
                ingested: false,
                engine: "built_in_rust".to_string(),
                document_id: None,
                detail: "Built-in Rust engine indexes locally via HybridRagIndex.".to_string(),
            }),
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::EdgeQuake,
                base_url,
                api_key,
                workspace_id,
                tenant_id,
                use_vision,
            } => {
                let effective_vision = use_vision_override.unwrap_or(*use_vision);
                let ws = workspace_id.as_deref().unwrap_or(kb_name);
                let (upload_name, upload_bytes): (String, Vec<u8>) =
                    if effective_vision && let Some(raw) = raw_bytes {
                        (filename.to_string(), raw.to_vec())
                    } else if !markdown_text.trim().is_empty() {
                        let md_name = if filename.to_ascii_lowercase().ends_with(".md") {
                            filename.to_string()
                        } else {
                            format!("{filename}.md")
                        };
                        (md_name, markdown_text.as_bytes().to_vec())
                    } else if let Some(raw) = raw_bytes {
                        (filename.to_string(), raw.to_vec())
                    } else {
                        return Err(RagError::InvalidInput(
                            "Cannot ingest empty document into EdgeQuake.".to_string(),
                        ));
                    };

                let part = Part::bytes(upload_bytes).file_name(upload_name);
                let form = Form::new().part("file", part);
                let mut req = client
                    .post(format!("{base_url}/api/v1/documents/upload"))
                    .timeout(Duration::from_secs(120))
                    .multipart(form);
                req = apply_edgequake_headers(
                    req,
                    api_key.as_deref(),
                    Some(ws),
                    tenant_id.as_deref(),
                );
                if effective_vision {
                    req = req.header("X-Use-Vision", "true");
                }
                let resp = req.send().await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    let val: Value = serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
                    let doc_id = val
                        .get("document_id")
                        .or_else(|| val.get("id"))
                        .or_else(|| val.get("track_id"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    return Ok(ExternalIngestResult {
                        ingested: true,
                        engine: "edgequake".to_string(),
                        document_id: doc_id,
                        detail: format!("Uploaded '{filename}' to EdgeQuake workspace '{ws}'."),
                    });
                }

                // Fallback to JSON `POST /api/v1/documents` for text-only EdgeQuake deployments.
                if (status.as_u16() == 404 || status.as_u16() == 405)
                    && !markdown_text.trim().is_empty()
                {
                    let mut fallback_req = client
                        .post(format!("{base_url}/api/v1/documents"))
                        .timeout(Duration::from_secs(120))
                        .json(&json!({
                            "content": markdown_text,
                            "title": filename,
                            "metadata": { "kb_name": kb_name, "filename": filename },
                        }));
                    fallback_req = apply_edgequake_headers(
                        fallback_req,
                        api_key.as_deref(),
                        Some(ws),
                        tenant_id.as_deref(),
                    );
                    let fb_resp = fallback_req.send().await?;
                    let fb_status = fb_resp.status();
                    let fb_body = fb_resp.text().await.unwrap_or_default();
                    if fb_status.is_success() {
                        let val: Value =
                            serde_json::from_str(&fb_body).unwrap_or_else(|_| json!({}));
                        let doc_id = val
                            .get("document_id")
                            .or_else(|| val.get("id"))
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        return Ok(ExternalIngestResult {
                            ingested: true,
                            engine: "edgequake".to_string(),
                            document_id: doc_id,
                            detail: format!("Ingested '{filename}' via EdgeQuake JSON API."),
                        });
                    }
                    return Err(RagError::Provider(format!(
                        "EdgeQuake ingest HTTP {fb_status}: {fb_body}"
                    )));
                }

                Err(RagError::Provider(format!(
                    "EdgeQuake upload HTTP {status}: {body}"
                )))
            }
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::LightRagServer,
                base_url,
                api_key,
                ..
            } => {
                if markdown_text.trim().is_empty() {
                    return Err(RagError::InvalidInput(
                        "Cannot ingest empty text into lightrag-server.".to_string(),
                    ));
                }
                let mut req = client
                    .post(format!("{base_url}/documents/text"))
                    .timeout(Duration::from_secs(120))
                    .json(&json!({
                        "text": markdown_text,
                        "file_source": filename,
                        "kb_name": kb_name,
                    }));
                if let Some(key) = api_key.as_deref() {
                    req = req.header("X-API-Key", key);
                }
                let resp = req.send().await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    let val: Value = serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
                    let doc_id = val
                        .get("track_id")
                        .or_else(|| val.get("id"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    return Ok(ExternalIngestResult {
                        ingested: true,
                        engine: "lightrag_server".to_string(),
                        document_id: doc_id,
                        detail: format!("Ingested '{filename}' into lightrag-server."),
                    });
                }
                Err(RagError::Provider(format!(
                    "lightrag-server ingest HTTP {status}: {body}"
                )))
            }
        }
    }

    /// Fetch the external knowledge graph from `EdgeQuake` (`GET /api/v1/graph`) or
    /// `lightrag-server` (`GET /graphs`), normalized into `{ engine, entities, relationships, ... }`.
    pub async fn fetch_graph(
        &self,
        kb_name: &str,
        start_node: Option<&str>,
        depth: usize,
        client: &reqwest::Client,
    ) -> Result<Value, RagError> {
        match &self.mode {
            LightRagMode::BuiltInRust => Err(RagError::InvalidInput(
                "Built-in mode reads local KnowledgeGraph directly.".to_string(),
            )),
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::EdgeQuake,
                base_url,
                api_key,
                workspace_id,
                tenant_id,
                ..
            } => {
                let ws = workspace_id.as_deref().unwrap_or(kb_name);
                let mut url = format!(
                    "{base_url}/api/v1/graph?depth={}&max_nodes=200",
                    depth.clamp(1, 5)
                );
                if let Some(node) = start_node.map(str::trim).filter(|s| !s.is_empty()) {
                    url.push_str(&format!("&start_node={}", urlencoding_simple(node)));
                }
                let mut req = client.get(&url).timeout(Duration::from_secs(30));
                req = apply_edgequake_headers(
                    req,
                    api_key.as_deref(),
                    Some(ws),
                    tenant_id.as_deref(),
                );
                let resp = req.send().await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(RagError::Provider(format!(
                        "EdgeQuake graph HTTP {status}: {body}"
                    )));
                }
                let raw: Value = serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
                let nodes = raw
                    .get("nodes")
                    .or_else(|| raw.get("entities"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let edges = raw
                    .get("edges")
                    .or_else(|| raw.get("relationships"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                Ok(json!({
                    "kb_name": kb_name,
                    "engine": "edgequake",
                    "entity_count": nodes.len(),
                    "relationship_count": edges.len(),
                    "entities": nodes,
                    "relationships": edges,
                    "raw": raw,
                }))
            }
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::LightRagServer,
                base_url,
                api_key,
                ..
            } => {
                let label = start_node
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("*");
                let url = format!(
                    "{base_url}/graphs?label={}&max_depth={}",
                    urlencoding_simple(label),
                    depth.clamp(1, 5)
                );
                let mut req = client.get(&url).timeout(Duration::from_secs(30));
                if let Some(key) = api_key.as_deref() {
                    req = req.header("X-API-Key", key);
                }
                let resp = req.send().await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(RagError::Provider(format!(
                        "lightrag-server graph HTTP {status}: {body}"
                    )));
                }
                let raw: Value = serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
                let nodes = raw
                    .get("nodes")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let edges = raw
                    .get("edges")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                Ok(json!({
                    "kb_name": kb_name,
                    "engine": "lightrag_server",
                    "entity_count": nodes.len(),
                    "relationship_count": edges.len(),
                    "entities": nodes,
                    "relationships": edges,
                    "raw": raw,
                }))
            }
        }
    }

    /// Execute dual-level (`local` / `global` / `hybrid` / `naive` / `mix` / `bypass`) retrieval.
    #[allow(clippy::too_many_arguments)]
    pub async fn search(
        &self,
        kb_dir: &Path,
        kb_name: &str,
        query: &str,
        retrieval_mode: &str,
        top_k: usize,
        client: &reqwest::Client,
        embedder: Option<&EmbeddingProfile>,
    ) -> Result<LightRagSearchResult, RagError> {
        let q = query.trim();
        if q.is_empty() {
            return Err(RagError::InvalidInput(
                "query must not be empty".to_string(),
            ));
        }
        let k = top_k.clamp(1, 50);
        let norm_mode = match retrieval_mode.trim().to_ascii_lowercase().as_str() {
            "local" => "local",
            "global" => "global",
            "naive" => "naive",
            "mix" => "mix",
            "bypass" => "bypass",
            _ => "hybrid",
        };

        match &self.mode {
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::LightRagServer,
                base_url,
                api_key,
                ..
            } => {
                self.query_external_http(base_url, api_key.as_deref(), kb_name, q, norm_mode, k)
                    .await
            }
            LightRagMode::ExternalHttp {
                protocol: ExternalProtocol::EdgeQuake,
                base_url,
                api_key,
                workspace_id,
                tenant_id,
                ..
            } => {
                self.query_edgequake(
                    base_url,
                    api_key.as_deref(),
                    workspace_id.as_deref(),
                    tenant_id.as_deref(),
                    kb_name,
                    q,
                    norm_mode,
                    k,
                )
                .await
            }
            LightRagMode::BuiltInRust => {
                let local_mode = match norm_mode {
                    "mix" | "bypass" => "hybrid",
                    other => other,
                };
                self.query_builtin_graph(kb_dir, kb_name, q, local_mode, k, client, embedder)
                    .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn query_edgequake(
        &self,
        base_url: &str,
        api_key: Option<&str>,
        workspace_id: Option<&str>,
        tenant_id: Option<&str>,
        kb_name: &str,
        query: &str,
        mode: &str,
        top_k: usize,
    ) -> Result<LightRagSearchResult, RagError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(60))
            .build()?;
        let ws = workspace_id.unwrap_or(kb_name);
        let endpoint = format!("{base_url}/api/v1/query");
        let mut req = client.post(&endpoint).json(&json!({
            "query": query,
            "mode": mode,
            "top_k": top_k,
            "context_only": true,
            "include_references": true,
        }));
        req = apply_edgequake_headers(req, api_key, Some(ws), tenant_id);
        let resp = req.send().await?;
        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(RagError::Provider(format!(
                "EdgeQuake HTTP {status}: {body_text}"
            )));
        }
        let val: Value =
            serde_json::from_str(&body_text).unwrap_or_else(|_| json!({ "answer": body_text }));
        let context = val
            .get("answer")
            .or_else(|| val.get("response"))
            .or_else(|| val.get("context"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        let mut hits = Vec::new();
        let sources_arr = val
            .get("sources")
            .or_else(|| val.get("references"))
            .or_else(|| val.get("chunks"))
            .and_then(Value::as_array);
        if let Some(arr) = sources_arr {
            for (idx, item) in arr.iter().enumerate() {
                let snippet = item
                    .get("snippet")
                    .or_else(|| item.get("content"))
                    .or_else(|| item.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let filename = item
                    .get("file_path")
                    .or_else(|| item.get("filename"))
                    .or_else(|| item.get("title"))
                    .or_else(|| item.get("document_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("edgequake")
                    .to_string();
                let doc_id = item
                    .get("document_id")
                    .or_else(|| item.get("doc_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("edgequake")
                    .to_string();
                let chunk_id = item
                    .get("id")
                    .or_else(|| item.get("chunk_id"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("edgequake_{idx}"));
                let score = item
                    .get("score")
                    .or_else(|| item.get("relevance"))
                    .and_then(Value::as_f64)
                    .unwrap_or(1.0);
                if !snippet.is_empty() || !filename.is_empty() {
                    hits.push(RagHit {
                        chunk_id,
                        doc_id,
                        filename,
                        chunk_index: idx as i64,
                        score,
                        bm25_rank: None,
                        vector_rank: Some(idx + 1),
                        snippet: if snippet.is_empty() {
                            context.chars().take(600).collect()
                        } else {
                            snippet
                        },
                    });
                }
            }
        } else if !context.trim().is_empty() {
            hits.push(RagHit {
                chunk_id: "edgequake_0".to_string(),
                doc_id: "edgequake".to_string(),
                filename: format!("edgequake:{ws}"),
                chunk_index: 0,
                score: 1.0,
                bm25_rank: None,
                vector_rank: Some(1),
                snippet: context.chars().take(1200).collect(),
            });
        }

        let matched_entities: Vec<EntityNode> = val
            .get("entities")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|e| {
                        let name = e
                            .get("name")
                            .or_else(|| e.get("id"))
                            .and_then(Value::as_str)?
                            .to_string();
                        Some(EntityNode {
                            name,
                            degree: e.get("degree").and_then(Value::as_u64).unwrap_or(1) as usize,
                            chunk_count: e.get("chunk_count").and_then(Value::as_u64).unwrap_or(1)
                                as usize,
                            neighbors: Vec::new(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        let matched_relations: Vec<RelationEdge> = val
            .get("relationships")
            .or_else(|| val.get("edges"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|r| {
                        let source = r.get("source").and_then(Value::as_str)?.to_string();
                        let target = r.get("target").and_then(Value::as_str)?.to_string();
                        let weight = r.get("weight").and_then(Value::as_u64).unwrap_or(1) as usize;
                        Some(RelationEdge {
                            source,
                            target,
                            weight,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(LightRagSearchResult {
            query: query.to_string(),
            kb_name: kb_name.to_string(),
            mode: mode.to_string(),
            engine: "edgequake".to_string(),
            answer_context: context,
            matched_entities,
            matched_relations,
            community_summaries: Vec::new(),
            hits,
        })
    }

    async fn query_external_http(
        &self,
        base_url: &str,
        api_key: Option<&str>,
        kb_name: &str,
        query: &str,
        mode: &str,
        top_k: usize,
    ) -> Result<LightRagSearchResult, RagError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(60))
            .build()?;
        let endpoint = format!("{base_url}/query");
        let mut req = client.post(&endpoint).json(&json!({
            "query": query,
            "mode": mode,
            "top_k": top_k,
            "only_need_context": true,
            "kb_name": kb_name,
        }));
        if let Some(key) = api_key {
            req = req.header("X-API-Key", key);
        }
        let resp = req.send().await?;
        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(RagError::Provider(format!(
                "External LightRAG HTTP {status}: {body_text}"
            )));
        }
        let val: Value =
            serde_json::from_str(&body_text).unwrap_or_else(|_| json!({ "response": body_text }));
        let context = val
            .get("response")
            .or_else(|| val.get("context"))
            .or_else(|| val.get("answer"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        let mut hits = Vec::new();
        if let Some(arr) = val.get("hits").and_then(Value::as_array) {
            for (idx, h) in arr.iter().enumerate() {
                hits.push(RagHit {
                    chunk_id: h
                        .get("chunk_id")
                        .and_then(Value::as_str)
                        .unwrap_or("ext")
                        .to_string(),
                    doc_id: h
                        .get("doc_id")
                        .and_then(Value::as_str)
                        .unwrap_or("lightrag_server")
                        .to_string(),
                    filename: h
                        .get("filename")
                        .and_then(Value::as_str)
                        .unwrap_or("lightrag-server")
                        .to_string(),
                    chunk_index: idx as i64,
                    score: h.get("score").and_then(Value::as_f64).unwrap_or(1.0),
                    bm25_rank: None,
                    vector_rank: None,
                    snippet: h
                        .get("snippet")
                        .or_else(|| h.get("content"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                });
            }
        } else if !context.trim().is_empty() {
            hits.push(RagHit {
                chunk_id: "lightrag_ext_0".to_string(),
                doc_id: "lightrag_server".to_string(),
                filename: "lightrag-server".to_string(),
                chunk_index: 0,
                score: 1.0,
                bm25_rank: None,
                vector_rank: None,
                snippet: context.chars().take(1200).collect(),
            });
        }

        Ok(LightRagSearchResult {
            query: query.to_string(),
            kb_name: kb_name.to_string(),
            mode: mode.to_string(),
            engine: "external_http".to_string(),
            answer_context: context,
            matched_entities: Vec::new(),
            matched_relations: Vec::new(),
            community_summaries: Vec::new(),
            hits,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn query_builtin_graph(
        &self,
        kb_dir: &Path,
        kb_name: &str,
        query: &str,
        mode: &str,
        top_k: usize,
        client: &reqwest::Client,
        embedder: Option<&EmbeddingProfile>,
    ) -> Result<LightRagSearchResult, RagError> {
        let index = HybridRagIndex::open_for_kb(kb_dir)?;
        let _ = index.sync_kb_directory(kb_dir, client, embedder).await?;
        let raw_chunks = index.load_all_chunks()?;

        // Baseline M-01 hybrid scores for naive/hybrid fusion
        let base_res: RagSearchResult = index
            .search(
                kb_name,
                query,
                "hybrid",
                (top_k * 2).max(10),
                client,
                embedder,
            )
            .await?;

        if raw_chunks.is_empty() {
            return Ok(LightRagSearchResult {
                query: query.to_string(),
                kb_name: kb_name.to_string(),
                mode: mode.to_string(),
                engine: "built_in_rust".to_string(),
                answer_context: String::new(),
                matched_entities: Vec::new(),
                matched_relations: Vec::new(),
                community_summaries: Vec::new(),
                hits: Vec::new(),
            });
        }

        // Build entity -> chunk_indices map and weighted undirected entity co-occurrence graph,
        // enriched with persisted LLM/petgraph `rust_knowledge_graph.json` entities, cross-lingual
        // aliases, typed relationships, and community summaries when available!
        let mut entity_to_chunks: HashMap<String, Vec<usize>> = HashMap::new();
        let mut entity_display: HashMap<String, String> = HashMap::new();
        let mut entity_aliases: HashMap<String, Vec<String>> = HashMap::new();
        let mut edge_weights: BTreeMap<(String, String), usize> = BTreeMap::new();
        let mut adj: HashMap<String, HashSet<String>> = HashMap::new();

        let chunk_id_to_idx: HashMap<&str, usize> = raw_chunks
            .iter()
            .enumerate()
            .map(|(i, (cid, _, _, _, _))| (cid.as_str(), i))
            .collect();

        let persisted_graph = KnowledgeGraph::load_from_kb(kb_dir);
        if let Some(ref pg) = persisted_graph {
            for ent in pg.entities() {
                let key = ent.name.to_lowercase();
                entity_display
                    .entry(key.clone())
                    .or_insert_with(|| ent.original.clone());
                if !ent.aliases.is_empty() {
                    entity_aliases
                        .entry(key.clone())
                        .or_default()
                        .extend(ent.aliases.iter().map(|a| a.to_lowercase()));
                }
                for cid in &ent.source_chunks {
                    if let Some(&idx) = chunk_id_to_idx.get(cid.as_str()) {
                        entity_to_chunks.entry(key.clone()).or_default().push(idx);
                    }
                }
                // Also link chunks whose content mentions the entity or its aliases (handles
                // differing chunk_id schemes between `HybridRagIndex` and `collect_kb_raw_chunks`).
                if entity_to_chunks.get(&key).is_none_or(Vec::is_empty) {
                    for (idx, (_, _, _, _, text)) in raw_chunks.iter().enumerate() {
                        let lower_txt = text.to_lowercase();
                        if lower_txt.contains(&key)
                            || ent
                                .aliases
                                .iter()
                                .any(|a| lower_txt.contains(&a.to_lowercase()))
                        {
                            entity_to_chunks.entry(key.clone()).or_default().push(idx);
                        }
                    }
                }
            }
            for rel in pg.relationships() {
                let a = rel.source.to_lowercase();
                let b = rel.target.to_lowercase();
                if a != b {
                    let pair = if a < b {
                        (a.clone(), b.clone())
                    } else {
                        (b.clone(), a.clone())
                    };
                    let w = (rel.weight.round().max(1.0)) as usize;
                    *edge_weights.entry(pair).or_insert(0) += w;
                    adj.entry(a.clone()).or_default().insert(b.clone());
                    adj.entry(b).or_default().insert(a);
                }
            }
        }

        for (idx, (_, _, _, _, text)) in raw_chunks.iter().enumerate() {
            let ents = extract_entities(text);
            let mut norm_ents = Vec::with_capacity(ents.len());
            for ent in ents {
                let key = ent.to_lowercase();
                entity_display.entry(key.clone()).or_insert(ent);
                entity_to_chunks.entry(key.clone()).or_default().push(idx);
                norm_ents.push(key);
            }
            norm_ents.sort();
            norm_ents.dedup();
            for i in 0..norm_ents.len() {
                for j in (i + 1)..norm_ents.len() {
                    let a = &norm_ents[i];
                    let b = &norm_ents[j];
                    *edge_weights.entry((a.clone(), b.clone())).or_insert(0) += 1;
                    adj.entry(a.clone()).or_default().insert(b.clone());
                    adj.entry(b.clone()).or_default().insert(a.clone());
                }
            }
        }
        for cids in entity_to_chunks.values_mut() {
            cids.sort_unstable();
            cids.dedup();
        }

        let q_lower = query.to_lowercase();
        let q_tokens: HashSet<String> = tokenize_bilingual(query).into_iter().collect();
        let q_entities: Vec<String> = extract_entities(query)
            .into_iter()
            .map(|e| e.to_lowercase())
            .collect();

        // Score matched entities against query (exact phrase / cross-lingual alias / token overlap)
        let mut entity_scores: Vec<(String, f64)> = Vec::new();
        for (ekey, chunk_ids) in &entity_to_chunks {
            let mut s = 0.0f64;
            let alias_hit = entity_aliases
                .get(ekey)
                .is_some_and(|als| als.iter().any(|a| q_lower.contains(a)));
            if q_lower.contains(ekey) || alias_hit || q_entities.iter().any(|qe| qe == ekey) {
                s += 3.0;
            } else {
                let etoks = tokenize_bilingual(ekey);
                let overlap = etoks.iter().filter(|t| q_tokens.contains(*t)).count();
                if overlap > 0 {
                    s += (overlap as f64 / etoks.len().max(1) as f64) * 2.0;
                }
            }
            if s > 0.0 {
                // Slight centrality boost in global mode
                let deg = adj.get(ekey).map_or(0, HashSet::len) as f64;
                if mode == "global" {
                    s += (1.0 + deg).ln() * 0.6 + (1.0 + chunk_ids.len() as f64).ln() * 0.3;
                }
                entity_scores.push((ekey.clone(), s));
            }
        }
        entity_scores.sort_by(|a, b| b.1.total_cmp(&a.1));
        entity_scores.truncate(12);

        // In `global` or `hybrid` mode, retrieve relevant GraphRAG community reports from
        // persisted `rust_knowledge_graph.json`.
        let mut matched_community_summaries: Vec<String> = Vec::new();
        if mode != "naive"
            && let Some(ref pg) = persisted_graph
            && !pg.communities().is_empty()
        {
            let mut scored_comms: Vec<(&crate::graph::CommunitySummary, f64)> = pg
                .communities()
                .iter()
                .filter_map(|c| {
                    let combined = format!("{} {} {}", c.title, c.summary, c.entities.join(" "));
                    let ctoks = tokenize_bilingual(&combined);
                    let overlap = ctoks.iter().filter(|t| q_tokens.contains(*t)).count();
                    let entity_overlap = c
                        .entities
                        .iter()
                        .filter(|e| {
                            let el = e.to_lowercase();
                            q_lower.contains(&el) || entity_scores.iter().any(|(ek, _)| ek == &el)
                        })
                        .count();
                    let score = (overlap as f64) * 0.5
                        + (entity_overlap as f64) * 2.5
                        + (1.0 + c.rank).ln() * 0.25;
                    if overlap > 0 || entity_overlap > 0 || mode == "global" {
                        Some((c, score))
                    } else {
                        None
                    }
                })
                .collect();
            scored_comms.sort_by(|a, b| b.1.total_cmp(&a.1));
            for (c, _) in scored_comms
                .into_iter()
                .take(if mode == "global" { 4 } else { 2 })
            {
                matched_community_summaries.push(format!("[{}] {}", c.title, c.summary));
            }
        }

        let seed_set: HashSet<String> = entity_scores.iter().map(|(k, _)| k.clone()).collect();
        let mut chunk_graph_score: HashMap<usize, f64> = HashMap::new();

        // Local level: direct chunks containing seed entities + 1-hop neighbor boost
        for (ekey, escore) in &entity_scores {
            if let Some(cids) = entity_to_chunks.get(ekey) {
                for &cid in cids {
                    *chunk_graph_score.entry(cid).or_insert(0.0) += *escore;
                }
            }
            if mode != "naive"
                && let Some(neighbors) = adj.get(ekey)
            {
                for nb in neighbors {
                    let w = edge_weights
                        .get(&(ekey.min(nb).clone(), ekey.max(nb).clone()))
                        .copied()
                        .unwrap_or(1) as f64;
                    let hop_boost = if mode == "global" { 0.75 } else { 0.4 } * (1.0 + w.ln());
                    if let Some(cids) = entity_to_chunks.get(nb) {
                        for &cid in cids {
                            *chunk_graph_score.entry(cid).or_insert(0.0) += hop_boost;
                        }
                    }
                }
            }
        }

        // Fuse graph ranks with M-01 base hybrid ranks via RRF
        let mut graph_ranked: Vec<(usize, f64)> = chunk_graph_score.into_iter().collect();
        graph_ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
        let graph_rank_map: HashMap<String, usize> = graph_ranked
            .iter()
            .enumerate()
            .map(|(r, (idx, _))| (raw_chunks[*idx].0.clone(), r + 1))
            .collect();
        let base_rank_map: HashMap<String, usize> = base_res
            .hits
            .iter()
            .enumerate()
            .map(|(r, h)| (h.chunk_id.clone(), r + 1))
            .collect();

        let mut fused_chunks: Vec<(usize, f64)> = Vec::new();
        for (idx, (chunk_id, _, _, _, _)) in raw_chunks.iter().enumerate() {
            let gr = graph_rank_map.get(chunk_id).copied();
            let br = base_rank_map.get(chunk_id).copied();
            if gr.is_none() && br.is_none() {
                continue;
            }
            let mut score = 0.0;
            if let Some(r) = gr {
                let weight = if mode == "naive" { 0.25 } else { 1.1 };
                score += weight / (60.0 + r as f64);
            }
            if let Some(r) = br {
                score += 1.0 / (60.0 + r as f64);
            }
            fused_chunks.push((idx, score));
        }
        fused_chunks.sort_by(|a, b| b.1.total_cmp(&a.1));
        fused_chunks.truncate(top_k);

        let hits: Vec<RagHit> = fused_chunks
            .into_iter()
            .map(|(idx, score)| {
                let (chunk_id, doc_id, filename, chunk_index, text) = &raw_chunks[idx];
                RagHit {
                    chunk_id: chunk_id.clone(),
                    doc_id: doc_id.clone(),
                    filename: filename.clone(),
                    chunk_index: *chunk_index,
                    score: (score * 100_000.0).round() / 100_000.0,
                    bm25_rank: base_rank_map.get(chunk_id).copied(),
                    vector_rank: graph_rank_map.get(chunk_id).copied(),
                    snippet: text.chars().take(600).collect(),
                }
            })
            .collect();

        let matched_entities: Vec<EntityNode> = entity_scores
            .iter()
            .take(8)
            .map(|(k, _)| {
                let mut nbs: Vec<String> = adj
                    .get(k)
                    .map(|s| {
                        s.iter()
                            .take(6)
                            .map(|n| entity_display.get(n).cloned().unwrap_or_else(|| n.clone()))
                            .collect()
                    })
                    .unwrap_or_default();
                nbs.sort();
                EntityNode {
                    name: entity_display.get(k).cloned().unwrap_or_else(|| k.clone()),
                    degree: adj.get(k).map_or(0, HashSet::len),
                    chunk_count: entity_to_chunks.get(k).map_or(0, Vec::len),
                    neighbors: nbs,
                }
            })
            .collect();

        let mut matched_relations: Vec<RelationEdge> = edge_weights
            .iter()
            .filter(|((a, b), _)| seed_set.contains(a) || seed_set.contains(b))
            .map(|((a, b), &w)| RelationEdge {
                source: entity_display.get(a).cloned().unwrap_or_else(|| a.clone()),
                target: entity_display.get(b).cloned().unwrap_or_else(|| b.clone()),
                weight: w,
            })
            .collect();
        matched_relations.sort_by_key(|a| std::cmp::Reverse(a.weight));
        matched_relations.truncate(12);

        let mut ctx_parts = Vec::new();
        if !matched_community_summaries.is_empty() {
            ctx_parts.push(format!(
                "Community Summaries:\n{}",
                matched_community_summaries.join("\n")
            ));
        }
        if !matched_entities.is_empty() {
            let names: Vec<&str> = matched_entities.iter().map(|e| e.name.as_str()).collect();
            ctx_parts.push(format!("Entities: {}", names.join(", ")));
        }
        for (i, h) in hits.iter().enumerate() {
            ctx_parts.push(format!("[{}] ({}) {}", i + 1, h.filename, h.snippet));
        }

        Ok(LightRagSearchResult {
            query: query.to_string(),
            kb_name: kb_name.to_string(),
            mode: mode.to_string(),
            engine: "built_in_rust".to_string(),
            answer_context: ctx_parts.join("\n\n"),
            matched_entities,
            matched_relations,
            community_summaries: matched_community_summaries,
            hits,
        })
    }
}

fn apply_edgequake_headers(
    mut req: reqwest::RequestBuilder,
    api_key: Option<&str>,
    workspace_id: Option<&str>,
    tenant_id: Option<&str>,
) -> reqwest::RequestBuilder {
    if let Some(key) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-API-Key", key).bearer_auth(key);
    }
    if let Some(ws) = workspace_id.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-Workspace-ID", ws);
    }
    if let Some(tid) = tenant_id.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-Tenant-ID", tid);
    }
    req
}

fn urlencoding_simple(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'*') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::HeaderMap;
    use axum::routing::{get, post};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn executes_lightrag_dual_mode_builtin_graph_and_external_http() {
        let dir = tempfile::tempdir().unwrap();
        let raw_dir = dir.path().join("raw");
        std::fs::create_dir_all(&raw_dir).unwrap();
        std::fs::write(
            raw_dir.join("calculus.md"),
            "# Vector Calculus\n\nGreen's Theorem relates a line integral around a closed curve to a double integral over the plane region. Stokes Theorem generalizes Green's Theorem to 3D surfaces.",
        )
        .unwrap();
        std::fs::write(
            raw_dir.join("electromagnetism.md"),
            "# Electromagnetism\n\nMaxwell Equations use Stokes Theorem and Gauss Divergence Theorem to connect curl and flux.",
        )
        .unwrap();

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let builtin = DualModeLightRag::builtin();
        let res = builtin
            .search(
                dir.path(),
                "math",
                "How does Stokes Theorem connect to Maxwell Equations?",
                "hybrid",
                3,
                &client,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.engine, "built_in_rust");
        assert!(!res.matched_entities.is_empty());
        assert!(!res.matched_relations.is_empty());
        assert!(!res.hits.is_empty());
        assert!(
            res.matched_entities
                .iter()
                .any(|e| e.name.contains("Stokes"))
        );

        // External HTTP lightrag-server mode
        let app = Router::new().route(
            "/query",
            post(|| async {
                axum::Json(json!({
                    "response": "External LightRAG server context for Stokes Theorem."
                }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let ext = DualModeLightRag::external_http(format!("http://{addr}"), Some("k1".into()));
        let ext_res = ext
            .search(dir.path(), "math", "Stokes", "global", 2, &client, None)
            .await
            .unwrap();
        assert_eq!(ext_res.engine, "external_http");
        assert!(ext_res.answer_context.contains("External LightRAG"));
        assert_eq!(ext_res.hits.len(), 1);
    }

    #[tokio::test]
    async fn executes_edgequake_and_lightrag_server_ingest_query_graph_and_settings_resolution() {
        // 1. Mock EdgeQuake REST server (`/api/v1/health`, `/api/v1/documents/upload`, `/api/v1/query`, `/api/v1/graph`)
        let eq_app = Router::new()
            .route(
                "/api/v1/health",
                get(|| async { axum::Json(json!({ "status": "ok", "version": "0.9.5" })) }),
            )
            .route(
                "/api/v1/documents/upload",
                post(|headers: HeaderMap| async move {
                    let ws = headers
                        .get("x-workspace-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let vision = headers
                        .get("x-use-vision")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("false");
                    axum::Json(json!({
                        "document_id": format!("eq_{ws}_{vision}"),
                        "status": "processed"
                    }))
                }),
            )
            .route(
                "/api/v1/query",
                post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                    let ws = headers
                        .get("x-workspace-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let mode = body["mode"].as_str().unwrap_or("hybrid");
                    axum::Json(json!({
                        "answer": format!("EdgeQuake({mode}/{ws}): 拉格朗日中值定理与傅里叶变换"),
                        "sources": [
                            {
                                "id": "eq_c1",
                                "document_id": "doc_math_1",
                                "file_path": "textbook.pdf.md",
                                "score": 0.94,
                                "snippet": "$$f(b)-f(a)=f'(\\xi)(b-a)$$"
                            }
                        ],
                        "entities": [
                            { "name": "拉格朗日中值定理", "degree": 4, "chunk_count": 2 }
                        ],
                        "relationships": [
                            { "source": "拉格朗日中值定理", "target": "罗尔定理", "weight": 3 }
                        ]
                    }))
                }),
            )
            .route(
                "/api/v1/graph",
                get(|| async {
                    axum::Json(json!({
                        "nodes": [
                            { "id": "n1", "name": "傅里叶变换", "type": "concept" },
                            { "id": "n2", "name": "帕塞瓦尔恒等式", "type": "theorem" }
                        ],
                        "edges": [
                            { "source": "傅里叶变换", "target": "帕塞瓦尔恒等式", "relation": "implies" }
                        ]
                    }))
                }),
            );
        let eq_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let eq_addr = eq_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(eq_listener, eq_app).await;
        });

        let settings_dir = tempfile::tempdir().unwrap();
        let kb_dir = tempfile::tempdir().unwrap();
        fs::write(
            settings_dir.path().join("rag_pipelines.json"),
            serde_json::to_string_pretty(&json!({
                "modes": { "edgequake": "external" },
                "pipelines": {
                    "edgequake": {
                        "base_url": format!("http://{eq_addr}"),
                        "api_key": "eq-secret",
                        "workspace_id": "math_ws",
                        "use_vision": true
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let engine = DualModeLightRag::from_env_and_settings(
            settings_dir.path(),
            Some(kb_dir.path()),
            Some("edgequake"),
        );
        assert_eq!(engine.engine_label(), "edgequake");

        let health = engine.health_check(&client).await.unwrap();
        assert_eq!(health["ok"], true);
        assert_eq!(health["engine"], "edgequake");

        let ingest = engine
            .ingest_document(
                "math",
                "ch3.pdf",
                "# 傅里叶变换",
                Some(b"%PDF-1.4 mock"),
                Some(true),
                &client,
            )
            .await
            .unwrap();
        assert!(ingest.ingested);
        assert_eq!(ingest.document_id.as_deref(), Some("eq_math_ws_true"));

        let res = engine
            .search(
                kb_dir.path(),
                "math",
                "拉格朗日中值定理是什么",
                "mix",
                5,
                &client,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.engine, "edgequake");
        assert_eq!(res.mode, "mix");
        assert!(res.answer_context.contains("mix/math_ws"));
        assert_eq!(res.hits.len(), 1);
        assert_eq!(res.matched_entities.len(), 1);
        assert_eq!(res.matched_relations.len(), 1);

        let graph = engine
            .fetch_graph("math", Some("傅里叶变换"), 2, &client)
            .await
            .unwrap();
        assert_eq!(graph["engine"], "edgequake");
        assert_eq!(graph["entity_count"], 2);
        assert_eq!(graph["relationship_count"], 1);

        // 2. Mock official HKUDS `lightrag-server` ingest & graph endpoints
        let lr_app = Router::new()
            .route(
                "/documents/text",
                post(|| async { axum::Json(json!({ "status": "success", "track_id": "lr_t1" })) }),
            )
            .route(
                "/graphs",
                get(|| async {
                    axum::Json(json!({
                        "nodes": [{ "id": "Green", "label": "Green" }],
                        "edges": []
                    }))
                }),
            );
        let lr_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lr_addr = lr_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(lr_listener, lr_app).await;
        });

        let lr_engine =
            DualModeLightRag::external_http(format!("http://{lr_addr}"), Some("k2".into()));
        let lr_ing = lr_engine
            .ingest_document("math", "green.md", "Green's Theorem", None, None, &client)
            .await
            .unwrap();
        assert!(lr_ing.ingested);
        assert_eq!(lr_ing.document_id.as_deref(), Some("lr_t1"));
        let lr_graph = lr_engine
            .fetch_graph("math", None, 2, &client)
            .await
            .unwrap();
        assert_eq!(lr_graph["engine"], "lightrag_server");
        assert_eq!(lr_graph["entity_count"], 1);
    }
}
