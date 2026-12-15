//! Dual-Mode `M-02` LightRAG dual-level knowledge graph engine:
//! - `BuiltInRust`: builds a local entity & weighted co-occurrence relation graph directly
//!   from a KB's indexed chunks, supporting `local`, `global`, and `hybrid` (RRF) retrieval.
//! - `ExternalHttp`: delegates queries to an external `lightrag-server` (`DEEPTUTOR_LIGHTRAG_URL`)
//!   via `POST <url>/query` (optional `X-API-Key` via `DEEPTUTOR_LIGHTRAG_API_KEY`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::RagError;
use crate::embedder::EmbeddingProfile;
use crate::index::{HybridRagIndex, RagHit, RagSearchResult, tokenize_bilingual};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LightRagMode {
    BuiltInRust,
    ExternalHttp {
        base_url: String,
        api_key: Option<String>,
    },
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
                base_url: base_url.into().trim_end_matches('/').to_string(),
                api_key: api_key.filter(|s| !s.trim().is_empty()),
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
        Self::builtin()
    }

    pub fn mode(&self) -> &LightRagMode {
        &self.mode
    }

    /// Execute dual-level (`local` / `global` / `hybrid`) LightRAG retrieval.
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
            _ => "hybrid",
        };

        match &self.mode {
            LightRagMode::ExternalHttp { base_url, api_key } => {
                self.query_external_http(base_url, api_key.as_deref(), kb_name, q, norm_mode, k)
                    .await
            }
            LightRagMode::BuiltInRust => {
                self.query_builtin_graph(kb_dir, kb_name, q, norm_mode, k, client, embedder)
                    .await
            }
        }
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
                hits: Vec::new(),
            });
        }

        // Build entity -> chunk_indices map and weighted undirected entity co-occurrence graph
        let mut entity_to_chunks: HashMap<String, Vec<usize>> = HashMap::new();
        let mut entity_display: HashMap<String, String> = HashMap::new();
        let mut edge_weights: BTreeMap<(String, String), usize> = BTreeMap::new();
        let mut adj: HashMap<String, HashSet<String>> = HashMap::new();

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

        let q_lower = query.to_lowercase();
        let q_tokens: HashSet<String> = tokenize_bilingual(query).into_iter().collect();
        let q_entities: Vec<String> = extract_entities(query)
            .into_iter()
            .map(|e| e.to_lowercase())
            .collect();

        // Score matched entities against query (exact phrase / substring / token overlap)
        let mut entity_scores: Vec<(String, f64)> = Vec::new();
        for (ekey, chunk_ids) in &entity_to_chunks {
            let mut s = 0.0f64;
            if q_lower.contains(ekey) || q_entities.iter().any(|qe| qe == ekey) {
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
            hits,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::post;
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
}
