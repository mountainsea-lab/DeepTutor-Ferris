//! Dual-mode (`BuiltIn` Rust / `ExternalHttp` third-party service) implementations for:
//! - **M-07**: Document parsing (`DualModeDocumentParser`: built-in `deeptutor-docs` OR external
//!   Docling/MinerU-compatible HTTP parsing endpoint via `DEEPTUTOR_PARSER_HTTP_URL`)
//! - **M-03**: GraphRAG retrieval (`DualModeGraphRag`: built-in chunking + Okapi BM25 + entity
//!   co-occurrence graph OR external GraphRAG HTTP endpoint via `DEEPTUTOR_GRAPHRAG_HTTP_URL`).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{DEFAULT_MAX_EXTRACTED_CHARS, DocsError, ExtractedDocument, extract_document_bytes};

// ── Dual-Mode M-07: Document Parser (BuiltIn Rust OR External HTTP) ──

#[derive(Debug, Clone)]
pub enum DocumentParserMode {
    BuiltInRust,
    ExternalHttp {
        base_url: String,
        api_key: Option<String>,
        timeout_secs: u64,
    },
}

#[derive(Debug, Clone)]
pub struct DualModeDocumentParser {
    mode: DocumentParserMode,
    client: reqwest::Client,
}

impl DualModeDocumentParser {
    pub fn from_env() -> Self {
        let mode = match std::env::var("DEEPTUTOR_PARSER_HTTP_URL") {
            Ok(url) if !url.trim().is_empty() => DocumentParserMode::ExternalHttp {
                base_url: url.trim().trim_end_matches('/').to_string(),
                api_key: std::env::var("DEEPTUTOR_PARSER_HTTP_API_KEY")
                    .ok()
                    .filter(|s| !s.trim().is_empty()),
                timeout_secs: 60,
            },
            _ => DocumentParserMode::BuiltInRust,
        };
        Self::new(mode)
    }

    pub fn new(mode: DocumentParserMode) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("HTTP client for dual-mode parser");
        Self { mode, client }
    }

    pub fn is_external_http(&self) -> bool {
        matches!(self.mode, DocumentParserMode::ExternalHttp { .. })
    }

    /// Parse document bytes via either built-in Rust `deeptutor-docs` or an external HTTP parser
    /// (`POST <base_url>/parse` multipart upload returning `{ text/markdown, title?, pages? }`).
    pub async fn parse_bytes(
        &self,
        filename: &str,
        bytes: &[u8],
        max_chars: usize,
    ) -> Result<ExtractedDocument, DocsError> {
        match &self.mode {
            DocumentParserMode::BuiltInRust => extract_document_bytes(filename, bytes, max_chars),
            DocumentParserMode::ExternalHttp {
                base_url,
                api_key,
                timeout_secs,
            } => {
                let endpoint = if base_url.ends_with("/parse") || base_url.ends_with("/convert") {
                    base_url.clone()
                } else {
                    format!("{base_url}/parse")
                };
                let part =
                    reqwest::multipart::Part::bytes(bytes.to_vec()).file_name(filename.to_string());
                let form = reqwest::multipart::Form::new().part("file", part);
                let mut req = self
                    .client
                    .post(&endpoint)
                    .timeout(Duration::from_secs((*timeout_secs).max(5)))
                    .multipart(form);
                if let Some(key) = api_key {
                    req = req.bearer_auth(key);
                }
                let resp = req.send().await?;
                if !resp.status().is_success() {
                    return Err(DocsError::Parse(format!(
                        "External parser HTTP {}",
                        resp.status()
                    )));
                }
                let payload: Value = resp.json().await?;
                let text = payload
                    .get("markdown")
                    .or_else(|| payload.get("text"))
                    .or_else(|| payload.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let title = payload
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let pages = payload
                    .get("pages")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_else(|| vec![text.clone()]);
                let ext = filename
                    .rsplit('.')
                    .next()
                    .unwrap_or("bin")
                    .to_ascii_lowercase();
                Ok(ExtractedDocument {
                    format: ext,
                    title,
                    text,
                    pages,
                    outline: Vec::new(),
                    truncated: false,
                    engine: format!("external-http:{base_url}"),
                })
            }
        }
    }
}

// ── Dual-Mode M-03: GraphRAG (BuiltIn BM25 + Entity Graph OR External HTTP) ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkRecord {
    pub chunk_id: String,
    pub doc_id: String,
    pub text: String,
    pub entities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphEdge {
    pub source: String,
    pub target: String,
    pub weight: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphQueryHit {
    pub chunk_id: String,
    pub doc_id: String,
    pub score: f64,
    pub snippet: String,
    pub entities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphQueryResponse {
    pub engine: String,
    pub mode: String,
    pub hits: Vec<GraphQueryHit>,
    pub related_entities: Vec<String>,
    pub edges: Vec<GraphEdge>,
}

/// Pure-Rust built-in Okapi BM25 + Entity Co-Occurrence Graph index (M-01 / M-03 built-in core).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BuiltInGraphIndex {
    pub chunks: Vec<ChunkRecord>,
    /// Entity co-occurrence graph edges keyed by sorted `(a, b)` pairs.
    edge_weights: HashMap<(String, String), usize>,
}

impl BuiltInGraphIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Split `text` into overlapping chunks, extract salient terms/entities, and update graph edges.
    pub fn ingest_document(
        &mut self,
        doc_id: &str,
        text: &str,
        chunk_chars: usize,
        overlap: usize,
    ) -> usize {
        let chunks =
            split_overlapping_chunks(text, chunk_chars.max(128), overlap.min(chunk_chars / 2));
        let mut added = 0usize;
        for (idx, chunk_text) in chunks.into_iter().enumerate() {
            let entities = extract_salient_entities(&chunk_text);
            for i in 0..entities.len() {
                for j in (i + 1)..entities.len() {
                    let (a, b) = if entities[i] <= entities[j] {
                        (entities[i].clone(), entities[j].clone())
                    } else {
                        (entities[j].clone(), entities[i].clone())
                    };
                    *self.edge_weights.entry((a, b)).or_insert(0) += 1;
                }
            }
            self.chunks.push(ChunkRecord {
                chunk_id: format!("{doc_id}#c{idx}"),
                doc_id: doc_id.to_string(),
                text: chunk_text,
                entities,
            });
            added += 1;
        }
        added
    }

    /// Execute Okapi BM25 + 1-hop graph entity expansion query.
    pub fn query(&self, query: &str, mode: &str, top_k: usize) -> GraphQueryResponse {
        let q_terms = tokenize_terms(query);
        if self.chunks.is_empty() || q_terms.is_empty() {
            return GraphQueryResponse {
                engine: "deeptutor-docs/bm25-graph".to_string(),
                mode: mode.to_string(),
                hits: Vec::new(),
                related_entities: Vec::new(),
                edges: Vec::new(),
            };
        }

        let n = self.chunks.len() as f64;
        let doc_tokens: Vec<Vec<String>> = self
            .chunks
            .iter()
            .map(|c| tokenize_terms(&c.text))
            .collect();
        let avg_dl = (doc_tokens.iter().map(Vec::len).sum::<usize>() as f64 / n).max(1.0);

        // Document frequency per query term
        let mut df: HashMap<&str, usize> = HashMap::new();
        for term in &q_terms {
            let count = doc_tokens
                .iter()
                .filter(|toks| toks.iter().any(|t| t == term))
                .count();
            df.insert(term.as_str(), count);
        }

        // Collect 1-hop neighbor entities for graph-assisted boost
        let q_set: HashSet<String> = q_terms.iter().cloned().collect();
        let mut neighbor_scores: HashMap<String, usize> = HashMap::new();
        let mut matched_edges = Vec::new();
        for ((a, b), w) in &self.edge_weights {
            let a_hit = q_set.contains(a);
            let b_hit = q_set.contains(b);
            if a_hit || b_hit {
                matched_edges.push(GraphEdge {
                    source: a.clone(),
                    target: b.clone(),
                    weight: *w,
                });
                if a_hit && !b_hit {
                    *neighbor_scores.entry(b.clone()).or_insert(0) += *w;
                } else if b_hit && !a_hit {
                    *neighbor_scores.entry(a.clone()).or_insert(0) += *w;
                }
            }
        }
        matched_edges.sort_by_key(|x| std::cmp::Reverse(x.weight));
        matched_edges.truncate(16);

        let k1 = 1.5f64;
        let b_param = 0.75f64;
        let mut scored: Vec<(usize, f64)> = Vec::new();
        for (idx, toks) in doc_tokens.iter().enumerate() {
            let dl = toks.len() as f64;
            let mut tf_map: HashMap<&str, usize> = HashMap::new();
            for t in toks {
                *tf_map.entry(t.as_str()).or_insert(0) += 1;
            }
            let mut bm25 = 0.0f64;
            for term in &q_terms {
                let tf = *tf_map.get(term.as_str()).unwrap_or(&0) as f64;
                if tf == 0.0 {
                    continue;
                }
                let doc_freq = *df.get(term.as_str()).unwrap_or(&0) as f64;
                let idf = ((n - doc_freq + 0.5) / (doc_freq + 0.5) + 1.0).ln();
                bm25 +=
                    idf * ((tf * (k1 + 1.0)) / (tf + k1 * (1.0 - b_param + b_param * dl / avg_dl)));
            }
            // Small graph neighbor bonus when mode != "bm25_only"
            if mode != "bm25_only" {
                for ent in &self.chunks[idx].entities {
                    if let Some(&w) = neighbor_scores.get(ent) {
                        bm25 += 0.15 * (1.0 + (w as f64).ln());
                    }
                }
            }
            if bm25 > 0.0 {
                scored.push((idx, bm25));
            }
        }

        scored.sort_by(|a, b| b.1.total_cmp(&a.1));
        scored.truncate(top_k.clamp(1, 50));

        let hits = scored
            .into_iter()
            .map(|(idx, score)| {
                let c = &self.chunks[idx];
                GraphQueryHit {
                    chunk_id: c.chunk_id.clone(),
                    doc_id: c.doc_id.clone(),
                    score: (score * 10_000.0).round() / 10_000.0,
                    snippet: c.text.chars().take(400).collect(),
                    entities: c.entities.clone(),
                }
            })
            .collect();

        let mut related: Vec<(String, usize)> = neighbor_scores.into_iter().collect();
        related.sort_by_key(|a| std::cmp::Reverse(a.1));
        let related_entities = related.into_iter().take(12).map(|(e, _)| e).collect();

        GraphQueryResponse {
            engine: "deeptutor-docs/bm25-graph".to_string(),
            mode: mode.to_string(),
            hits,
            related_entities,
            edges: matched_edges,
        }
    }
}

#[derive(Debug, Clone)]
pub enum GraphRagMode {
    BuiltInRust,
    ExternalHttp {
        base_url: String,
        api_key: Option<String>,
        timeout_secs: u64,
    },
}

#[derive(Debug, Clone)]
pub struct DualModeGraphRag {
    mode: GraphRagMode,
    client: reqwest::Client,
}

impl DualModeGraphRag {
    pub fn from_env() -> Self {
        let mode = match std::env::var("DEEPTUTOR_GRAPHRAG_HTTP_URL") {
            Ok(url) if !url.trim().is_empty() => GraphRagMode::ExternalHttp {
                base_url: url.trim().trim_end_matches('/').to_string(),
                api_key: std::env::var("DEEPTUTOR_GRAPHRAG_HTTP_API_KEY")
                    .ok()
                    .filter(|s| !s.trim().is_empty()),
                timeout_secs: 60,
            },
            _ => GraphRagMode::BuiltInRust,
        };
        Self::new(mode)
    }

    pub fn new(mode: GraphRagMode) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("HTTP client for dual-mode GraphRAG");
        Self { mode, client }
    }

    pub fn is_external_http(&self) -> bool {
        matches!(self.mode, GraphRagMode::ExternalHttp { .. })
    }

    pub async fn query(
        &self,
        kb_name: &str,
        query: &str,
        search_mode: &str,
        top_k: usize,
        local_index: Option<&BuiltInGraphIndex>,
    ) -> Result<GraphQueryResponse, DocsError> {
        match &self.mode {
            GraphRagMode::BuiltInRust => {
                let idx = local_index.ok_or_else(|| {
                    DocsError::InvalidInput(
                        "Built-in GraphRAG query requires local index.".to_string(),
                    )
                })?;
                Ok(idx.query(query, search_mode, top_k))
            }
            GraphRagMode::ExternalHttp {
                base_url,
                api_key,
                timeout_secs,
            } => {
                let endpoint = format!("{base_url}/query");
                let mut req = self
                    .client
                    .post(&endpoint)
                    .timeout(Duration::from_secs((*timeout_secs).max(5)))
                    .json(&json!({
                        "kb_name": kb_name,
                        "query": query,
                        "mode": search_mode,
                        "top_k": top_k,
                    }));
                if let Some(key) = api_key {
                    req = req.bearer_auth(key);
                }
                let resp = req.send().await?;
                if !resp.status().is_success() {
                    return Err(DocsError::Parse(format!(
                        "External GraphRAG HTTP {}",
                        resp.status()
                    )));
                }
                let payload: Value = resp.json().await?;
                let hits = payload
                    .get("hits")
                    .and_then(|v| serde_json::from_value::<Vec<GraphQueryHit>>(v.clone()).ok())
                    .unwrap_or_default();
                let related_entities = payload
                    .get("related_entities")
                    .and_then(|v| serde_json::from_value::<Vec<String>>(v.clone()).ok())
                    .unwrap_or_default();
                let edges = payload
                    .get("edges")
                    .and_then(|v| serde_json::from_value::<Vec<GraphEdge>>(v.clone()).ok())
                    .unwrap_or_default();
                Ok(GraphQueryResponse {
                    engine: format!("external-http:{base_url}"),
                    mode: search_mode.to_string(),
                    hits,
                    related_entities,
                    edges,
                })
            }
        }
    }
}

fn split_overlapping_chunks(text: &str, chunk_chars: usize, overlap: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return Vec::new();
    }
    if chars.len() <= chunk_chars {
        return vec![text.trim().to_string()];
    }
    let step = chunk_chars.saturating_sub(overlap).max(1);
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < chars.len() {
        let end = (start + chunk_chars).min(chars.len());
        let slice: String = chars[start..end].iter().collect();
        let trimmed = slice.trim();
        if !trimmed.is_empty() {
            out.push(trimmed.to_string());
        }
        if end == chars.len() {
            break;
        }
        start += step;
    }
    out
}

fn tokenize_terms(text: &str) -> Vec<String> {
    let mut terms = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            cur.push(ch.to_ascii_lowercase());
        } else {
            if cur.len() >= 2 {
                terms.push(std::mem::take(&mut cur));
            } else {
                cur.clear();
            }
            if ('\u{4e00}'..='\u{9fff}').contains(&ch) {
                terms.push(ch.to_string());
            }
        }
    }
    if cur.len() >= 2 {
        terms.push(cur);
    }
    terms
}

const STOPWORDS: &[&str] = &[
    "the", "and", "for", "with", "that", "this", "from", "into", "are", "was", "were", "have",
    "has", "not", "but", "can", "will", "about", "using", "used", "also", "more", "than",
];

fn extract_salient_entities(text: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for tok in tokenize_terms(text) {
        if (tok.len() >= 4 || tok.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)))
            && !STOPWORDS.contains(&tok.as_str())
            && seen.insert(tok.clone())
        {
            out.push(tok);
            if out.len() >= 16 {
                break;
            }
        }
    }
    out
}

/// Convenience helper: parse document via dual-mode parser with default 200K char budget.
pub async fn parse_with_default_budget(
    parser: &DualModeDocumentParser,
    filename: &str,
    bytes: &[u8],
) -> Result<ExtractedDocument, DocsError> {
    parser
        .parse_bytes(filename, bytes, DEFAULT_MAX_EXTRACTED_CHARS)
        .await
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::response::Json;
    use axum::routing::post;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn executes_dual_mode_parser_builtin_and_external_http() {
        // 1. Built-in Rust mode
        let builtin = DualModeDocumentParser::new(DocumentParserMode::BuiltInRust);
        let doc = builtin
            .parse_bytes("notes.md", b"# Rust\nZero-cost abstractions.", 10_000)
            .await
            .unwrap();
        assert_eq!(doc.engine, "deeptutor-docs/text");
        assert!(doc.text.contains("Zero-cost abstractions."));

        // 2. External HTTP mode (third-party Docling/MinerU compatible)
        let app = Router::new().route(
            "/parse",
            post(|| async {
                Json(json!({
                    "title": "External Parsed PDF",
                    "markdown": "# Formula\nE = mc^2",
                    "pages": ["# Formula\nE = mc^2"]
                }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let external = DualModeDocumentParser::new(DocumentParserMode::ExternalHttp {
            base_url: format!("http://{addr}"),
            api_key: Some("ext-key".to_string()),
            timeout_secs: 15,
        });
        let ext_doc = external
            .parse_bytes("paper.pdf", b"%PDF-1.4 fake", 10_000)
            .await
            .unwrap();
        assert!(ext_doc.engine.starts_with("external-http:"));
        assert_eq!(ext_doc.title, "External Parsed PDF");
        assert!(ext_doc.text.contains("E = mc^2"));
    }

    #[tokio::test]
    async fn executes_dual_mode_graphrag_builtin_bm25_and_external_http() {
        // 1. Built-in Rust BM25 + entity co-occurrence graph
        let mut idx = BuiltInGraphIndex::new();
        idx.ingest_document(
            "la.md",
            "Eigenvalues and eigenvectors characterize linear transformations on vector spaces.",
            300,
            50,
        );
        idx.ingest_document(
            "os.md",
            "Virtual memory page tables translate virtual addresses into physical frames.",
            300,
            50,
        );

        let builtin = DualModeGraphRag::new(GraphRagMode::BuiltInRust);
        let resp = builtin
            .query(
                "math",
                "eigenvalues linear transformations",
                "hybrid",
                3,
                Some(&idx),
            )
            .await
            .unwrap();
        assert_eq!(resp.engine, "deeptutor-docs/bm25-graph");
        assert_eq!(resp.hits.len(), 1);
        assert_eq!(resp.hits[0].doc_id, "la.md");
        assert!(!resp.edges.is_empty());

        // 2. External HTTP GraphRAG service
        let app = Router::new().route(
            "/query",
            post(|| async {
                Json(json!({
                    "hits": [{
                        "chunk_id": "ext#1",
                        "doc_id": "remote.pdf",
                        "score": 0.98,
                        "snippet": "Remote GraphRAG community summary",
                        "entities": ["graphrag"]
                    }],
                    "related_entities": ["community_report"],
                    "edges": [{"source": "graphrag", "target": "community_report", "weight": 3}]
                }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let external = DualModeGraphRag::new(GraphRagMode::ExternalHttp {
            base_url: format!("http://{addr}"),
            api_key: None,
            timeout_secs: 15,
        });
        let ext_resp = external
            .query("math", "graphrag", "global", 5, None)
            .await
            .unwrap();
        assert!(ext_resp.engine.starts_with("external-http:"));
        assert_eq!(ext_resp.hits.len(), 1);
        assert_eq!(ext_resp.hits[0].doc_id, "remote.pdf");
    }
}
