//! High-accuracy LLM-driven Knowledge Graph construction, cross-lingual entity deduplication,
//! and community summarization for DeepTutor's native Rust GraphRAG / LightRAG engine.
//!
//! Supports both:
//! - **Offline local models** (Ollama / vLLM / LM Studio via OpenAI-compatible `/chat/completions`
//!   or Ollama `/api/chat`)
//! - **Online third-party LLM APIs** (OpenAI, DeepSeek, Qwen, SiliconFlow, Gemini-compatible, etc.)
//!
//! Automatically resolves the active LLM from `DEEPTUTOR_GRAPH_LLM_*` / `DEEPTUTOR_LLM_*` env vars
//! or `data/user/settings/model_catalog.json -> services.llm`, and gracefully degrades to
//! upgraded deterministic heuristic extraction + Label Propagation communities when offline without
//! any LLM configured.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::chunk::TextChunk;
use crate::embedder::{EmbeddingProfile, embed_texts};
use crate::graph::{
    CommunitySummary, Entity, EntityType, GraphConfig, KnowledgeGraph, RelationType, Relationship,
    build_graph, extract_entities, extract_relationships,
};

const GRAPH_EXTRACTION_SYSTEM_PROMPT: &str = "\
You are an expert academic knowledge-graph extractor for Chinese, English, and multilingual textbooks containing LaTeX mathematics.\n\
Extract ONLY salient, reusable domain entities and typed semantic relationships from the passage.\n\
Rules:\n\
1. Keep canonical entity names in the passage's primary language (e.g. `傅里叶变换`, `拉格朗日中值定理`, `Stokes Theorem`).\n\
2. When a standard bilingual equivalent or abbreviation exists, include it in `aliases` (e.g. `[\"Fourier Transform\", \"FT\"]`).\n\
3. Capture named theorems, laws, formulas, definitions, methods, and key concepts; NEVER extract bare single-letter math variables (x, y, t, n) or LaTeX keywords (\\frac, \\begin).\n\
4. Provide a concise 1-sentence `description` (preserving key LaTeX expressions when central to a formula/theorem).\n\
5. Entity types MUST be one of: `concept`, `theorem`, `formula`, `method`, `person`, `term`, `technology`, `organization`, `acronym`, `location`.\n\
6. Relationship types MUST be one of: `defines`, `uses`, `depends_on`, `is_a`, `part_of`, `contains`, `related_to`.\n\
7. Output STRICT JSON only (no prose or markdown outside JSON) with shape:\n\
{\"entities\":[{\"name\":\"...\",\"type\":\"theorem\",\"description\":\"...\",\"aliases\":[\"...\"]}],\"relationships\":[{\"source\":\"...\",\"target\":\"...\",\"type\":\"depends_on\",\"description\":\"...\",\"weight\":0.9}]}";

const COMMUNITY_SUMMARY_SYSTEM_PROMPT: &str = "\
You synthesize a concise GraphRAG community report for a cluster of closely related textbook concepts, theorems, and formulas.\n\
Preserve the primary language of the entities (Chinese, English, or bilingual) and keep essential LaTeX notation intact.\n\
Output STRICT JSON only with shape: {\"title\":\"...\",\"summary\":\"2-3 concise sentences summarizing the core theme, key theorems/formulas, and how the concepts connect.\"}";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphLlmProfile {
    pub binding: String,
    pub endpoint_url: String,
    pub api_key: String,
    pub model: String,
    pub extra_headers: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct LlmGraphBuildOptions {
    pub max_concurrency: usize,
    pub max_chunks: usize,
    pub summarize_communities: bool,
    pub max_communities_to_summarize: usize,
    pub embedding_merge_threshold: f64,
    pub timeout_secs: u64,
}

impl Default for LlmGraphBuildOptions {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            max_chunks: 80,
            summarize_communities: true,
            max_communities_to_summarize: 12,
            embedding_merge_threshold: 0.90,
            timeout_secs: 45,
        }
    }
}

/// Resolve an LLM profile for Knowledge Graph construction from env vars first, then
/// `<settings_dir>/model_catalog.json -> services.llm`.
pub fn resolve_graph_llm(settings_dir: &Path) -> Option<GraphLlmProfile> {
    for (url_var, model_var, key_var) in [
        (
            "DEEPTUTOR_GRAPH_LLM_BASE_URL",
            "DEEPTUTOR_GRAPH_LLM_MODEL",
            "DEEPTUTOR_GRAPH_LLM_API_KEY",
        ),
        (
            "DEEPTUTOR_LLM_BASE_URL",
            "DEEPTUTOR_LLM_MODEL",
            "DEEPTUTOR_LLM_API_KEY",
        ),
    ] {
        if let (Ok(base_url), Ok(model)) = (std::env::var(url_var), std::env::var(model_var)) {
            let endpoint_url = normalize_chat_endpoint(base_url.trim());
            let model = model.trim().to_string();
            if !endpoint_url.is_empty() && !model.is_empty() {
                let api_key = std::env::var(key_var).unwrap_or_default();
                let binding = if endpoint_url.contains("/api/chat") {
                    "ollama".to_string()
                } else {
                    "openai".to_string()
                };
                return Some(GraphLlmProfile {
                    binding,
                    endpoint_url,
                    api_key,
                    model,
                    extra_headers: HashMap::new(),
                });
            }
        }
    }

    resolve_llm_from_catalog(&settings_dir.join("model_catalog.json"))
}

pub fn resolve_llm_from_catalog(path: &Path) -> Option<GraphLlmProfile> {
    if !path.is_file() {
        return None;
    }
    let raw = fs::read_to_string(path).ok()?;
    let root: Value = serde_json::from_str(&raw).ok()?;
    let llm = root.get("services")?.get("llm")?;
    let profiles = llm.get("profiles")?.as_array()?;
    let active_pid = llm.get("active_profile_id").and_then(Value::as_str);
    let profile = active_pid
        .and_then(|pid| {
            profiles
                .iter()
                .find(|p| p.get("id").and_then(Value::as_str) == Some(pid))
        })
        .or_else(|| profiles.first())?;

    let active_mid = llm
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

    Some(GraphLlmProfile {
        binding,
        endpoint_url: normalize_chat_endpoint(&base_url),
        api_key,
        model,
        extra_headers,
    })
}

pub fn normalize_chat_endpoint(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.ends_with("/chat/completions") || trimmed.ends_with("/api/chat") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/chat/completions")
    }
}

#[derive(Debug, Default)]
struct ChunkExtractionResult {
    entities: Vec<Entity>,
    relationships: Vec<Relationship>,
    used_llm: bool,
}

/// Build a high-accuracy Knowledge Graph using LLM extraction (when available) + cross-lingual
/// alias & semantic embedding deduplication + Label Propagation community detection + LLM
/// community summaries. Automatically falls back to enhanced offline heuristic extraction when no
/// LLM is configured or reachable.
pub async fn build_knowledge_graph_hybrid(
    chunks: &[TextChunk],
    settings_dir: &Path,
    client: &reqwest::Client,
    embedder: Option<&EmbeddingProfile>,
    options: &LlmGraphBuildOptions,
) -> KnowledgeGraph {
    let llm = resolve_graph_llm(settings_dir);
    build_knowledge_graph_with_profile(chunks, llm.as_ref(), client, embedder, options).await
}

/// Explicit-profile variant (useful for tests, CLI, and custom overrides).
pub async fn build_knowledge_graph_with_profile(
    chunks: &[TextChunk],
    llm: Option<&GraphLlmProfile>,
    client: &reqwest::Client,
    embedder: Option<&EmbeddingProfile>,
    options: &LlmGraphBuildOptions,
) -> KnowledgeGraph {
    let graph_cfg = GraphConfig::default();
    if chunks.is_empty() {
        return KnowledgeGraph::new(graph_cfg);
    }

    let Some(profile) = llm else {
        let mut g = build_graph(chunks, &graph_cfg);
        g.set_build_engine("heuristic_petgraph");
        return g;
    };

    // Select up to `max_chunks` evenly spaced chunks so huge textbooks stay bounded.
    let selected: Vec<TextChunk> = select_representative_chunks(chunks, options.max_chunks);
    let sem = Arc::new(Semaphore::new(options.max_concurrency.clamp(1, 12)));
    let mut handles = Vec::with_capacity(selected.len());

    for chunk in selected {
        let permit_sem = Arc::clone(&sem);
        let client_c = client.clone();
        let profile_c = profile.clone();
        let cfg_c = graph_cfg.clone();
        let timeout_secs = options.timeout_secs;
        handles.push(tokio::spawn(async move {
            let _permit = permit_sem.acquire_owned().await.ok();
            extract_chunk_with_llm_or_fallback(&client_c, &profile_c, &chunk, &cfg_c, timeout_secs)
                .await
        }));
    }

    let mut graph = KnowledgeGraph::new(graph_cfg.clone());
    let mut llm_successes = 0usize;
    let mut all_rels: Vec<Relationship> = Vec::new();

    for handle in handles {
        if let Ok(res) = handle.await {
            if res.used_llm {
                llm_successes += 1;
            }
            for ent in res.entities {
                if ent.confidence >= graph_cfg.min_confidence {
                    graph.add_entity(ent);
                }
            }
            all_rels.extend(res.relationships);
        }
    }
    for rel in all_rels {
        let _ = graph.add_relationship(rel);
    }

    // Optional semantic entity deduplication via dense embeddings (merges e.g. subtle spelling /
    // bilingual variants with cosine similarity >= threshold).
    if let Some(emb_prof) = embedder
        && graph.entity_count() >= 2
        && graph.entity_count() <= 250
    {
        graph = deduplicate_entities_with_embeddings(
            graph,
            client,
            emb_prof,
            options.embedding_merge_threshold,
        )
        .await;
    }

    // Run deterministic Label Propagation community detection.
    let mut communities = graph.detect_communities(15);

    // Enrich top communities with LLM-synthesized GraphRAG reports when LLM succeeded.
    if options.summarize_communities && llm_successes > 0 && !communities.is_empty() {
        let limit = communities.len().min(options.max_communities_to_summarize);
        let comm_sem = Arc::new(Semaphore::new(options.max_concurrency.clamp(1, 8)));
        let mut comm_handles = Vec::with_capacity(limit);

        for comm in communities.iter().take(limit).cloned() {
            let entity_lines: Vec<String> = comm
                .entities
                .iter()
                .take(14)
                .filter_map(|name| {
                    graph.get_entity(name).map(|e| {
                        if e.description.trim().is_empty() {
                            format!("- {} ({})", e.original, e.entity_type)
                        } else {
                            format!("- {} ({}): {}", e.original, e.entity_type, e.description)
                        }
                    })
                })
                .collect();
            let member_set: HashSet<String> =
                comm.entities.iter().map(|s| s.to_lowercase()).collect();
            let rel_lines: Vec<String> = graph
                .relationships()
                .into_iter()
                .filter(|r| member_set.contains(&r.source) && member_set.contains(&r.target))
                .take(15)
                .map(|r| {
                    if r.description.trim().is_empty() {
                        format!("- {} -[{}]-> {}", r.source, r.relation_type, r.target)
                    } else {
                        format!(
                            "- {} -[{}]-> {}: {}",
                            r.source, r.relation_type, r.target, r.description
                        )
                    }
                })
                .collect();

            let permit_sem = Arc::clone(&comm_sem);
            let client_c = client.clone();
            let profile_c = profile.clone();
            let timeout_secs = options.timeout_secs;
            comm_handles.push(tokio::spawn(async move {
                let _permit = permit_sem.acquire_owned().await.ok();
                summarize_community_with_llm(
                    &client_c,
                    &profile_c,
                    comm,
                    &entity_lines,
                    &rel_lines,
                    timeout_secs,
                )
                .await
            }));
        }

        for (i, handle) in comm_handles.into_iter().enumerate() {
            if let Ok(updated) = handle.await
                && i < communities.len()
            {
                communities[i] = updated;
            }
        }
        graph.set_communities(communities);
    }

    graph.set_build_engine(if llm_successes > 0 {
        "llm_petgraph"
    } else {
        "heuristic_petgraph"
    });
    graph
}

fn select_representative_chunks(chunks: &[TextChunk], max_chunks: usize) -> Vec<TextChunk> {
    if max_chunks == 0 || chunks.len() <= max_chunks {
        return chunks.to_vec();
    }
    let step = chunks.len() as f64 / max_chunks as f64;
    (0..max_chunks)
        .map(|i| {
            let idx = ((i as f64) * step).floor() as usize;
            chunks[idx.min(chunks.len() - 1)].clone()
        })
        .collect()
}

async fn extract_chunk_with_llm_or_fallback(
    client: &reqwest::Client,
    profile: &GraphLlmProfile,
    chunk: &TextChunk,
    graph_cfg: &GraphConfig,
    timeout_secs: u64,
) -> ChunkExtractionResult {
    let user_prompt = format!(
        "Document: {}\nChunk ID: {}\n\nPassage:\n{}",
        chunk.document_title,
        chunk.id,
        chunk.content.chars().take(3000).collect::<String>()
    );
    if let Ok(raw_text) = call_llm_json(
        client,
        profile,
        GRAPH_EXTRACTION_SYSTEM_PROMPT,
        &user_prompt,
        timeout_secs,
    )
    .await
        && let Some(val) = parse_llm_json_value(&raw_text)
    {
        let (entities, rels) = parse_extraction_json(&val, &chunk.id);
        if !entities.is_empty() {
            return ChunkExtractionResult {
                entities,
                relationships: rels,
                used_llm: true,
            };
        }
    }

    // Graceful deterministic fallback per chunk if LLM failed or returned invalid JSON.
    let entities = extract_entities(chunk, graph_cfg);
    let relationships = extract_relationships(chunk, &entities);
    ChunkExtractionResult {
        entities,
        relationships,
        used_llm: false,
    }
}

fn parse_extraction_json(val: &Value, chunk_id: &str) -> (Vec<Entity>, Vec<Relationship>) {
    let mut entities = Vec::new();
    let mut relationships = Vec::new();

    if let Some(arr) = val.get("entities").and_then(Value::as_array) {
        for item in arr.iter().take(32) {
            let Some(orig_raw) = item.get("name").and_then(Value::as_str) else {
                continue;
            };
            let orig = orig_raw.trim();
            if orig.chars().count() < 2 || orig.chars().count() > 80 {
                continue;
            }
            let etype = item
                .get("type")
                .or_else(|| item.get("entity_type"))
                .and_then(Value::as_str)
                .map(EntityType::from_str_lossy)
                .unwrap_or(EntityType::Concept);
            let description = item
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .chars()
                .take(400)
                .collect::<String>();
            let aliases: Vec<String> = item
                .get("aliases")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|s| s.chars().count() >= 2 && s.chars().count() <= 80)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            entities.push(Entity {
                name: orig.to_lowercase(),
                original: orig.to_string(),
                entity_type: etype,
                confidence: 0.92,
                frequency: 1,
                source_chunks: vec![chunk_id.to_string()],
                description,
                aliases,
            });
        }
    }

    if let Some(arr) = val.get("relationships").and_then(Value::as_array) {
        for item in arr.iter().take(48) {
            let Some(src) = item.get("source").and_then(Value::as_str) else {
                continue;
            };
            let Some(tgt) = item.get("target").and_then(Value::as_str) else {
                continue;
            };
            let s = src.trim().to_lowercase();
            let t = tgt.trim().to_lowercase();
            if s.is_empty() || t.is_empty() || s == t {
                continue;
            }
            let rel_type = item
                .get("type")
                .or_else(|| item.get("relation_type"))
                .and_then(Value::as_str)
                .map(RelationType::from_str_lossy)
                .unwrap_or(RelationType::RelatedTo);
            let weight = item
                .get("weight")
                .and_then(Value::as_f64)
                .unwrap_or(0.85)
                .clamp(0.1, 5.0);
            let description = item
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .chars()
                .take(300)
                .collect::<String>();
            relationships.push(Relationship {
                source: s,
                target: t,
                relation_type: rel_type,
                weight,
                source_chunks: vec![chunk_id.to_string()],
                description,
            });
        }
    }

    (entities, relationships)
}

async fn summarize_community_with_llm(
    client: &reqwest::Client,
    profile: &GraphLlmProfile,
    mut comm: CommunitySummary,
    entity_lines: &[String],
    rel_lines: &[String],
    timeout_secs: u64,
) -> CommunitySummary {
    let prompt = format!(
        "Entities:\n{}\n\nRelationships:\n{}",
        entity_lines.join("\n"),
        if rel_lines.is_empty() {
            "(none)".to_string()
        } else {
            rel_lines.join("\n")
        }
    );
    if let Ok(raw) = call_llm_json(
        client,
        profile,
        COMMUNITY_SUMMARY_SYSTEM_PROMPT,
        &prompt,
        timeout_secs,
    )
    .await
        && let Some(val) = parse_llm_json_value(&raw)
    {
        if let Some(title) = val
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            comm.title = title.chars().take(120).collect();
        }
        if let Some(summary) = val
            .get("summary")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            comm.summary = summary.chars().take(600).collect();
        }
    }
    comm
}

async fn call_llm_json(
    client: &reqwest::Client,
    profile: &GraphLlmProfile,
    system_prompt: &str,
    user_prompt: &str,
    timeout_secs: u64,
) -> Result<String, String> {
    let is_ollama_native = profile.endpoint_url.ends_with("/api/chat");
    let body = if is_ollama_native {
        json!({
            "model": profile.model,
            "stream": false,
            "format": "json",
            "messages": [
                { "role": "system", "content": system_prompt },
                { "role": "user", "content": user_prompt }
            ],
            "options": { "temperature": 0.1 }
        })
    } else {
        json!({
            "model": profile.model,
            "temperature": 0.1,
            "messages": [
                { "role": "system", "content": system_prompt },
                { "role": "user", "content": user_prompt }
            ]
        })
    };

    let mut req = client
        .post(&profile.endpoint_url)
        .timeout(Duration::from_secs(timeout_secs))
        .json(&body);
    if !profile.api_key.trim().is_empty() {
        req = req.bearer_auth(profile.api_key.trim());
    }
    for (k, v) in &profile.extra_headers {
        req = req.header(k, v);
    }

    let resp = req.send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("LLM HTTP {status}: {text}"));
    }
    let val: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;

    // OpenAI-compatible format
    if let Some(content) = val
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
    {
        return Ok(content.to_string());
    }
    // Ollama native `/api/chat` format
    if let Some(content) = val.pointer("/message/content").and_then(Value::as_str) {
        return Ok(content.to_string());
    }
    Err("LLM response contained no message content.".to_string())
}

/// Extract the outermost JSON object from raw LLM output (handling ```json fences or wrapper prose).
pub fn parse_llm_json_value(raw: &str) -> Option<Value> {
    let trimmed = raw.trim();
    if let Ok(v) = serde_json::from_str::<Value>(trimmed)
        && v.is_object()
    {
        return Some(v);
    }
    let stripped = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .map(|s| s.trim_end_matches("```").trim())
        .unwrap_or(trimmed);
    if let Ok(v) = serde_json::from_str::<Value>(stripped)
        && v.is_object()
    {
        return Some(v);
    }
    let start = stripped.find('{')?;
    let end = stripped.rfind('}')?;
    if end > start {
        serde_json::from_str::<Value>(&stripped[start..=end])
            .ok()
            .filter(Value::is_object)
    } else {
        None
    }
}

fn cosine_sim(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let xf = f64::from(x);
        let yf = f64::from(y);
        dot += xf * yf;
        na += xf * xf;
        nb += yf * yf;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom <= 1e-12 { 0.0 } else { dot / denom }
}

/// Merge semantically identical entities whose dense embedding cosine similarity >= `threshold`,
/// preserving aliases, descriptions, and rewiring all relationships cleanly.
async fn deduplicate_entities_with_embeddings(
    graph: KnowledgeGraph,
    client: &reqwest::Client,
    embedder: &EmbeddingProfile,
    threshold: f64,
) -> KnowledgeGraph {
    let data = graph.export();
    if data.entities.len() < 2 {
        return graph;
    }
    let texts: Vec<String> = data
        .entities
        .iter()
        .map(|e| {
            if e.description.trim().is_empty() {
                e.original.clone()
            } else {
                format!("{}: {}", e.original, e.description)
            }
        })
        .collect();
    let Ok(vectors) = embed_texts(client, embedder, &texts).await else {
        return graph;
    };
    if vectors.len() != data.entities.len() {
        return graph;
    }

    // Order entities by frequency desc so the most prominent form becomes the canonical entity.
    let mut order: Vec<usize> = (0..data.entities.len()).collect();
    order.sort_by(|&a, &b| {
        data.entities[b]
            .frequency
            .cmp(&data.entities[a].frequency)
            .then_with(|| data.entities[a].name.cmp(&data.entities[b].name))
    });

    let mut canonical_of: HashMap<String, String> = HashMap::new();
    let mut kept_indices: Vec<usize> = Vec::new();
    let mut alias_additions: HashMap<usize, Vec<String>> = HashMap::new();

    for idx in order {
        let ent = &data.entities[idx];
        let mut merged_into = None;
        for &kept in &kept_indices {
            if cosine_sim(&vectors[idx], &vectors[kept]) >= threshold {
                merged_into = Some(kept);
                break;
            }
        }
        if let Some(target_idx) = merged_into {
            let target_name = data.entities[target_idx].name.clone();
            canonical_of.insert(ent.name.clone(), target_name);
            alias_additions
                .entry(target_idx)
                .or_default()
                .push(ent.original.clone());
        } else {
            canonical_of.insert(ent.name.clone(), ent.name.clone());
            kept_indices.push(idx);
        }
    }

    if kept_indices.len() == data.entities.len() {
        return graph;
    }

    let mut rebuilt = KnowledgeGraph::new(GraphConfig::default());
    rebuilt.set_build_engine(data.build_engine);

    // Insert canonical entities first with collected aliases.
    for &idx in &kept_indices {
        let mut e = data.entities[idx].clone();
        if let Some(extra) = alias_additions.get(&idx) {
            for al in extra {
                if !e.aliases.iter().any(|a| a.eq_ignore_ascii_case(al)) {
                    e.aliases.push(al.clone());
                }
            }
        }
        rebuilt.add_entity(e);
    }
    // Merge absorbed entity stats/descriptions/chunks into their canonical node.
    for (idx, ent) in data.entities.iter().enumerate() {
        if !kept_indices.contains(&idx)
            && let Some(target_name) = canonical_of.get(&ent.name)
        {
            let mut absorbed = ent.clone();
            absorbed.aliases.push(absorbed.original.clone());
            absorbed.name = target_name.clone();
            rebuilt.add_entity(absorbed);
        }
    }
    // Rewire relationships onto canonical endpoints.
    for mut rel in data.relationships {
        if let Some(s) = canonical_of.get(&rel.source) {
            rel.source = s.clone();
        }
        if let Some(t) = canonical_of.get(&rel.target) {
            rel.target = t.clone();
        }
        let _ = rebuilt.add_relationship(rel);
    }

    rebuilt
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::response::Json;
    use axum::routing::post;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn builds_llm_knowledge_graph_with_bilingual_aliases_embedding_merge_and_communities() {
        let app = Router::new()
            .route(
                "/v1/chat/completions",
                post(|Json(body): Json<Value>| async move {
                    let sys = body["messages"][0]["content"].as_str().unwrap_or("");
                    let user = body["messages"][1]["content"].as_str().unwrap_or("");
                    let reply = if sys.contains("community report") {
                        json!({
                            "title": "傅里叶分析与能量守恒",
                            "summary": "该知识社区围绕傅里叶变换及其在频域中的能量守恒定理（帕塞瓦尔恒等式）展开，连接时域积分与频谱分析。"
                        })
                        .to_string()
                    } else if user.contains("帕塞瓦尔") {
                        json!({
                            "entities": [
                                {
                                    "name": "傅里叶变换",
                                    "type": "formula",
                                    "description": "将时域信号映射到频域的积分变换 $\\hat{f}(\\omega)=\\int f(t)e^{-i\\omega t}dt$",
                                    "aliases": ["Fourier Transform"]
                                },
                                {
                                    "name": "帕塞瓦尔恒等式",
                                    "type": "theorem",
                                    "description": "给出时域能量与频域能量相等的守恒关系",
                                    "aliases": ["Parseval's Identity"]
                                }
                            ],
                            "relationships": [
                                {
                                    "source": "帕塞瓦尔恒等式",
                                    "target": "傅里叶变换",
                                    "type": "depends_on",
                                    "description": "帕塞瓦尔恒等式建立在傅里叶变换的酉性之上",
                                    "weight": 0.95
                                }
                            ]
                        })
                        .to_string()
                    } else {
                        json!({
                            "entities": [
                                {
                                    "name": "Fourier Transform",
                                    "type": "concept",
                                    "description": "Integral transform decomposing signals into frequencies.",
                                    "aliases": []
                                },
                                {
                                    "name": "Convolution Theorem",
                                    "type": "theorem",
                                    "description": "Time-domain convolution becomes frequency-domain multiplication.",
                                    "aliases": ["卷积定理"]
                                }
                            ],
                            "relationships": [
                                {
                                    "source": "Convolution Theorem",
                                    "target": "Fourier Transform",
                                    "type": "uses",
                                    "description": "Applies Fourier Transform to convert convolution to product.",
                                    "weight": 0.9
                                }
                            ]
                        })
                        .to_string()
                    };
                    Json(json!({
                        "choices": [{ "message": { "content": format!("```json\n{reply}\n```") } }]
                    }))
                }),
            )
            .route(
                "/v1/embeddings",
                post(|Json(body): Json<Value>| async move {
                    let inputs = body["input"].as_array().cloned().unwrap_or_default();
                    let data: Vec<Value> = inputs
                        .iter()
                        .enumerate()
                        .map(|(i, v)| {
                            let s = v.as_str().unwrap_or("");
                            let emb = if s.contains("傅里叶") || s.contains("Fourier") {
                                vec![1.0, 0.0, 0.0]
                            } else if s.contains("帕塞瓦尔") {
                                vec![0.0, 1.0, 0.0]
                            } else {
                                vec![0.0, 0.0, 1.0]
                            };
                            json!({ "index": i, "embedding": emb })
                        })
                        .collect();
                    Json(json!({ "data": data }))
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let llm = GraphLlmProfile {
            binding: "openai".to_string(),
            endpoint_url: format!("http://{addr}/v1/chat/completions"),
            api_key: "sk-test".to_string(),
            model: "qwen3-32b".to_string(),
            extra_headers: HashMap::new(),
        };
        let emb = EmbeddingProfile {
            binding: "openai".to_string(),
            endpoint_url: format!("http://{addr}/v1/embeddings"),
            api_key: "sk-test".to_string(),
            model: "bge-m3".to_string(),
            extra_headers: HashMap::new(),
        };

        let c1 = TextChunk::new(
            "帕塞瓦尔恒等式表明傅里叶变换保持信号能量守恒。".to_string(),
            0,
            "tb1",
            "数学物理方法",
            0,
            60,
        );
        let c2 = TextChunk::new(
            "The Convolution Theorem uses the Fourier Transform to turn convolution into multiplication."
                .to_string(),
            1,
            "tb1",
            "Signals",
            60,
            150,
        );

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let graph = build_knowledge_graph_with_profile(
            &[c1, c2],
            Some(&llm),
            &client,
            Some(&emb),
            &LlmGraphBuildOptions::default(),
        )
        .await;

        assert_eq!(graph.build_engine(), "llm_petgraph");
        // "傅里叶变换" and "Fourier Transform" must merge into ONE canonical node!
        assert_eq!(graph.entity_count(), 3);
        let ft = graph
            .get_entity("Fourier Transform")
            .expect("cross-lingual alias lookup must resolve");
        assert!(ft.frequency >= 2);
        assert!(
            graph.shortest_path("帕塞瓦尔恒等式", "卷积定理").is_some(),
            "cross-lingual path should connect Parseval <-> Convolution via Fourier Transform"
        );
        assert!(!graph.communities().is_empty());
        assert!(graph.communities()[0].summary.contains("帕塞瓦尔"));

        // Verify JSON save & reload preserves aliases, descriptions, and communities.
        let dir = tempfile::tempdir().unwrap();
        graph.save_to_kb(dir.path()).unwrap();
        let reloaded = KnowledgeGraph::load_from_kb(dir.path()).unwrap();
        assert_eq!(reloaded.entity_count(), 3);
        assert_eq!(reloaded.communities().len(), graph.communities().len());
        assert!(reloaded.get_entity("卷积定理").is_some());
    }
}
