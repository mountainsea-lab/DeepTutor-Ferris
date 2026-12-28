//! Persistent SQLite Hybrid RAG index (Okapi BM25 + Dense Cosine Similarity + RRF)
//! for DeepTutor knowledge bases (`M-01`).

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use deeptutor_docs::pipeline::load_valid_parsed_markdown;
use deeptutor_docs::{DEFAULT_MAX_EXTRACTED_CHARS, extract_document_bytes};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::RagError;
use crate::chunk::chunk_text_formula_aware;
use crate::embedder::{EmbeddingProfile, embed_texts};

pub const RUST_RAG_INDEX_FILENAME: &str = "rust_rag_index.db";
const DEFAULT_CHUNK_CHARS: usize = 900;
const DEFAULT_CHUNK_OVERLAP: usize = 150;
const RRF_K: f64 = 60.0;

const INDEX_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS rag_documents (
    doc_id       TEXT PRIMARY KEY,
    filename     TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    format       TEXT NOT NULL DEFAULT '',
    char_count   INTEGER NOT NULL DEFAULT 0,
    updated_at   REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS rag_chunks (
    chunk_id       TEXT PRIMARY KEY,
    doc_id         TEXT NOT NULL REFERENCES rag_documents(doc_id) ON DELETE CASCADE,
    chunk_index    INTEGER NOT NULL,
    text           TEXT NOT NULL,
    tokens_json    TEXT NOT NULL DEFAULT '[]',
    embedding_blob BLOB
);

CREATE INDEX IF NOT EXISTS idx_rag_chunks_doc ON rag_chunks(doc_id, chunk_index);
"#;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RagHit {
    pub chunk_id: String,
    pub doc_id: String,
    pub filename: String,
    pub chunk_index: i64,
    pub score: f64,
    pub bm25_rank: Option<usize>,
    pub vector_rank: Option<usize>,
    pub snippet: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RagSearchResult {
    pub query: String,
    pub kb_name: String,
    pub provider: String,
    pub mode: String,
    pub used_vectors: bool,
    pub hits: Vec<RagHit>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncStats {
    pub scanned_files: usize,
    pub indexed_docs: usize,
    pub skipped_unchanged: usize,
    pub total_chunks: usize,
    pub embedded_chunks: usize,
}

/// Strip namespace prefixes (`admin:kb:`, `user:kb:`, `account:kb:`, `workspace:<id>:kb:`)
/// from a frontend knowledge-base reference so callers can safely resolve local KB directories.
pub fn normalize_kb_ref_name(raw: &str) -> String {
    let trimmed = raw.trim();
    for prefix in ["admin:kb:", "user:kb:", "account:kb:"] {
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            return rest.trim().to_string();
        }
    }
    if let Some(rest) = trimmed.strip_prefix("workspace:")
        && let Some((_, kb)) = rest.split_once(":kb:")
    {
        return kb.trim().to_string();
    }
    trimmed.to_string()
}

/// Summary of an indexed document inside `<kb_dir>/rust_rag_index.db`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexedDocumentSummary {
    pub doc_id: String,
    pub filename: String,
    pub format: String,
    pub char_count: i64,
    pub chunk_count: usize,
}

/// Metadata-only listing of files under `<kb_dir>/raw/` (POSIX relative paths, no file reads).
pub fn list_kb_raw_filenames(kb_dir: &Path) -> Vec<String> {
    let raw_dir = kb_dir.join("raw");
    if !raw_dir.is_dir() {
        return Vec::new();
    }
    let mut paths = Vec::new();
    collect_files_recursive(&raw_dir, &mut paths);
    paths.sort();
    paths
        .into_iter()
        .filter_map(|p| {
            p.strip_prefix(&raw_dir)
                .ok()
                .map(|r| r.to_string_lossy().replace('\\', "/"))
        })
        .collect()
}

/// Returns `true` if `kb_dir` is a local standard DeepTutor KB directory that Rust can
/// index and search directly (not an external pointer KB like Obsidian, IMA, Subagent, Kiwix, WeKnora).
pub fn is_native_searchable_kb(kb_dir: &Path) -> bool {
    if !kb_dir.is_dir() {
        return false;
    }
    let meta_path = kb_dir.join("metadata.json");
    if meta_path.is_file()
        && let Ok(raw) = fs::read_to_string(&meta_path)
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
        && let Some(kb_type) = val.get("type").and_then(|v| v.as_str())
    {
        let t = kb_type.trim().to_ascii_lowercase();
        if !t.is_empty() && !matches!(t.as_str(), "standard" | "local" | "folder" | "files") {
            return false;
        }
    }
    kb_dir.join(RUST_RAG_INDEX_FILENAME).is_file()
        || kb_dir.join("raw").is_dir()
        || kb_dir.join("content_list").is_dir()
}

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

fn encode_f32_vec(vec: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(vec.len() * 4);
    for &f in vec {
        out.extend_from_slice(&f.to_le_bytes());
    }
    out
}

fn decode_f32_vec(blob: &[u8]) -> Vec<f32> {
    blob.as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect()
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut norm_a = 0.0f64;
    let mut norm_b = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let xf = f64::from(x);
        let yf = f64::from(y);
        dot += xf * yf;
        norm_a += xf * xf;
        norm_b += yf * yf;
    }
    let denom = norm_a.sqrt() * norm_b.sqrt();
    if denom <= 1e-12 { 0.0 } else { dot / denom }
}

fn is_cjk_ideograph(ch: char) -> bool {
    matches!(
        ch,
        '\u{3400}'..='\u{4dbf}'
            | '\u{4e00}'..='\u{9fff}'
            | '\u{f900}'..='\u{faff}'
            | '\u{3040}'..='\u{309f}'
            | '\u{30a0}'..='\u{30ff}'
            | '\u{ac00}'..='\u{d7af}'
    )
}

/// Multilingual + CJK bigram + LaTeX math command tokenizer for BM25 scoring.
///
/// Emits:
/// - Lowercased Unicode words (English, European, Cyrillic, Greek, etc., len >= 2)
/// - LaTeX control sequence stems (`\frac`, `\int`, `\nabla`, `\alpha` -> `frac`, `int`, `nabla`, `alpha`)
/// - CJK unigrams AND adjacent CJK bigrams (`傅里叶变换` -> `傅`, `里`, `叶`, `变`, `换`, `傅里`, `里叶`, `叶变`, `变换`)
pub fn tokenize_bilingual(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut word_buf = String::new();
    let mut cjk_run: Vec<char> = Vec::new();
    let mut chars = text.chars().peekable();

    let flush_word = |buf: &mut String, out: &mut Vec<String>| {
        if buf.chars().count() >= 2 {
            out.push(std::mem::take(buf));
        } else {
            buf.clear();
        }
    };
    let flush_cjk = |run: &mut Vec<char>, out: &mut Vec<String>| {
        if run.is_empty() {
            return;
        }
        for &c in run.iter() {
            out.push(c.to_string());
        }
        for pair in run.windows(2) {
            let mut bigram = String::with_capacity(6);
            bigram.push(pair[0]);
            bigram.push(pair[1]);
            out.push(bigram);
        }
        run.clear();
    };

    while let Some(ch) = chars.next() {
        if ch == '\\' {
            flush_word(&mut word_buf, &mut out);
            flush_cjk(&mut cjk_run, &mut out);
            let mut cmd = String::new();
            while let Some(&next) = chars.peek() {
                if next.is_ascii_alphabetic() {
                    cmd.push(next.to_ascii_lowercase());
                    chars.next();
                } else {
                    break;
                }
            }
            if cmd.len() >= 2 {
                out.push(cmd);
            }
            continue;
        }

        if is_cjk_ideograph(ch) {
            flush_word(&mut word_buf, &mut out);
            cjk_run.push(ch);
        } else if ch.is_alphanumeric() {
            flush_cjk(&mut cjk_run, &mut out);
            for lc in ch.to_lowercase() {
                word_buf.push(lc);
            }
        } else {
            flush_word(&mut word_buf, &mut out);
            flush_cjk(&mut cjk_run, &mut out);
        }
    }
    flush_word(&mut word_buf, &mut out);
    flush_cjk(&mut cjk_run, &mut out);
    out
}

fn split_chunks(
    doc_id: &str,
    filename: &str,
    text: &str,
    chunk_chars: usize,
    overlap: usize,
) -> Vec<String> {
    if let Ok(chunks) = chunk_text_formula_aware(doc_id, filename, text, chunk_chars, overlap)
        && !chunks.is_empty()
    {
        return chunks.into_iter().map(|c| c.content).collect();
    }
    let trimmed = text.trim();
    if trimmed.is_empty() {
        Vec::new()
    } else {
        vec![trimmed.to_string()]
    }
}

#[derive(Debug, Clone)]
pub struct HybridRagIndex {
    db_path: PathBuf,
}

impl HybridRagIndex {
    pub fn open_for_kb(kb_dir: &Path) -> Result<Self, RagError> {
        fs::create_dir_all(kb_dir)?;
        let db_path = kb_dir.join(RUST_RAG_INDEX_FILENAME);
        let idx = Self { db_path };
        let conn = idx.connect()?;
        conn.execute_batch(INDEX_SCHEMA)?;
        Ok(idx)
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    fn connect(&self) -> Result<Connection, RagError> {
        let conn = Connection::open(&self.db_path)?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 15000;",
        )?;
        Ok(conn)
    }

    pub fn chunk_count(&self) -> Result<usize, RagError> {
        let conn = self.connect()?;
        let cnt: i64 = conn.query_row("SELECT COUNT(*) FROM rag_chunks", [], |r| r.get(0))?;
        Ok(cnt.max(0) as usize)
    }

    /// List all indexed documents with their chunk counts from SQLite (metadata-only, <1 ms).
    pub fn list_indexed_documents(&self) -> Result<Vec<IndexedDocumentSummary>, RagError> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT d.doc_id, d.filename, d.format, d.char_count, COUNT(c.chunk_id)
             FROM rag_documents d
             LEFT JOIN rag_chunks c ON c.doc_id = d.doc_id
             GROUP BY d.doc_id, d.filename, d.format, d.char_count
             ORDER BY d.filename ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let chunk_cnt: i64 = r.get(4)?;
            Ok(IndexedDocumentSummary {
                doc_id: r.get(0)?,
                filename: r.get(1)?,
                format: r.get(2)?,
                char_count: r.get(3)?,
                chunk_count: chunk_cnt.max(0) as usize,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Load the opening chunks (title/preface/TOC) across indexed documents as fallback overview
    /// context when a meta-question has no lexical overlap with body passages.
    pub fn load_opening_chunks(&self, limit: usize) -> Result<Vec<RagHit>, RagError> {
        let k = limit.clamp(1, 10) as i64;
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT c.chunk_id, c.doc_id, d.filename, c.chunk_index, c.text
             FROM rag_chunks c
             INNER JOIN rag_documents d ON d.doc_id = c.doc_id
             ORDER BY c.chunk_index ASC, d.filename ASC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map([k], |r| {
            let text: String = r.get(4)?;
            Ok(RagHit {
                chunk_id: r.get(0)?,
                doc_id: r.get(1)?,
                filename: r.get(2)?,
                chunk_index: r.get(3)?,
                score: 0.0,
                bm25_rank: None,
                vector_rank: None,
                snippet: text.chars().take(600).collect(),
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn document_count(&self) -> Result<usize, RagError> {
        let conn = self.connect()?;
        let cnt: i64 = conn.query_row("SELECT COUNT(*) FROM rag_documents", [], |r| r.get(0))?;
        Ok(cnt.max(0) as usize)
    }

    /// Remove a document and its cascading chunks by relative `filename` or `doc_id`.
    /// Returns `true` if a matching indexed record was removed.
    pub fn remove_document(&self, rel_path: &str) -> Result<bool, RagError> {
        let conn = self.connect()?;
        let norm = rel_path.replace('\\', "/");
        let affected = conn.execute(
            "DELETE FROM rag_documents WHERE filename = ?1 OR doc_id = ?1 OR doc_id = ?2",
            params![norm, format!("raw/{norm}")],
        )?;
        Ok(affected > 0)
    }

    /// Load all indexed chunks `(chunk_id, doc_id, filename, chunk_index, text)` for graph/rerank pipelines.
    #[allow(clippy::type_complexity)]
    pub fn load_all_chunks(&self) -> Result<Vec<(String, String, String, i64, String)>, RagError> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT c.chunk_id, c.doc_id, d.filename, c.chunk_index, c.text
             FROM rag_chunks c
             JOIN rag_documents d ON d.doc_id = c.doc_id
             ORDER BY d.filename ASC, c.chunk_index ASC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Ingest pre-extracted or high-fidelity parsed Markdown text directly with formula-aware
    /// chunking and incremental `content_hash` deduplication.
    #[allow(clippy::too_many_arguments)]
    pub async fn ingest_text(
        &self,
        doc_id: &str,
        filename: &str,
        content_hash: &str,
        format: &str,
        text: &str,
        client: &reqwest::Client,
        embedder: Option<&EmbeddingProfile>,
    ) -> Result<(bool, usize, usize), RagError> {
        {
            let conn = self.connect()?;
            let existing: Option<String> = conn
                .query_row(
                    "SELECT content_hash FROM rag_documents WHERE doc_id = ?1",
                    [doc_id],
                    |r| r.get(0),
                )
                .optional()?;
            if existing.as_deref() == Some(content_hash) {
                return Ok((false, 0, 0));
            }
        }

        let chunks = split_chunks(
            doc_id,
            filename,
            text,
            DEFAULT_CHUNK_CHARS,
            DEFAULT_CHUNK_OVERLAP,
        );
        if chunks.is_empty() {
            return Ok((false, 0, 0));
        }

        let vectors: Option<Vec<Vec<f32>>> = if let Some(prof) = embedder {
            embed_texts(client, prof, &chunks).await.ok()
        } else {
            None
        };

        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM rag_documents WHERE doc_id = ?1", [doc_id])?;
        tx.execute(
            "INSERT INTO rag_documents (doc_id, filename, content_hash, format, char_count, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                doc_id,
                filename,
                content_hash,
                format,
                text.chars().count() as i64,
                now_unix_secs(),
            ],
        )?;

        let mut embedded_count = 0usize;
        for (i, chunk_text) in chunks.iter().enumerate() {
            let chunk_id = format!("{doc_id}#c{i}");
            let tokens = tokenize_bilingual(chunk_text);
            let tokens_json = serde_json::to_string(&tokens).unwrap_or_else(|_| "[]".to_string());
            let blob = vectors
                .as_ref()
                .and_then(|vs| vs.get(i))
                .filter(|v| !v.is_empty())
                .map(|v| {
                    embedded_count += 1;
                    encode_f32_vec(v)
                });
            tx.execute(
                "INSERT INTO rag_chunks (chunk_id, doc_id, chunk_index, text, tokens_json, embedding_blob)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![chunk_id, doc_id, i as i64, chunk_text, tokens_json, blob],
            )?;
        }
        tx.commit()?;
        Ok((true, chunks.len(), embedded_count))
    }

    /// Ingest a single document buffer incrementally (skips re-indexing if SHA-256 unchanged).
    pub async fn ingest_bytes(
        &self,
        doc_id: &str,
        filename: &str,
        bytes: &[u8],
        client: &reqwest::Client,
        embedder: Option<&EmbeddingProfile>,
    ) -> Result<(bool, usize, usize), RagError> {
        let hash = sha256_hex(bytes);
        {
            let conn = self.connect()?;
            let existing: Option<String> = conn
                .query_row(
                    "SELECT content_hash FROM rag_documents WHERE doc_id = ?1",
                    [doc_id],
                    |r| r.get(0),
                )
                .optional()?;
            if existing.as_deref() == Some(hash.as_str()) {
                return Ok((false, 0, 0));
            }
        }

        let extracted = extract_document_bytes(filename, bytes, DEFAULT_MAX_EXTRACTED_CHARS)?;
        self.ingest_text(
            doc_id,
            filename,
            &hash,
            &extracted.format,
            &extracted.text,
            client,
            embedder,
        )
        .await
    }

    /// Incrementally synchronize `<kb_dir>/raw/` (preferring high-fidelity `<kb_dir>/parsed/`
    /// Markdown caches from MinerU/Docling/VLM/Xberg when available, and falling back to
    /// `<kb_dir>/content_list/` JSON files) into `<kb_dir>/rust_rag_index.db`.
    pub async fn sync_kb_directory(
        &self,
        kb_dir: &Path,
        client: &reqwest::Client,
        embedder: Option<&EmbeddingProfile>,
    ) -> Result<SyncStats, RagError> {
        let mut stats = SyncStats::default();
        let mut files = Vec::new();
        let raw_dir = kb_dir.join("raw");
        if raw_dir.is_dir() {
            collect_files_recursive(&raw_dir, &mut files);
        }
        if files.is_empty() {
            let cl_dir = kb_dir.join("content_list");
            if cl_dir.is_dir() {
                collect_files_recursive(&cl_dir, &mut files);
            }
        }
        files.sort();
        stats.scanned_files = files.len();

        for path in files {
            let rel = path
                .strip_prefix(kb_dir)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let rel_from_raw = rel.strip_prefix("raw/").unwrap_or(&rel);
            let filename = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("document.txt");
            let Ok(bytes) = fs::read(&path) else {
                continue;
            };
            if bytes.is_empty() {
                continue;
            }

            let ingest_res = if let Some((parsed_md, meta)) =
                load_valid_parsed_markdown(kb_dir, rel_from_raw, &bytes)
            {
                let mut hasher = Sha256::new();
                hasher.update(&bytes);
                hasher.update(b"\n--parsed--\n");
                hasher.update(parsed_md.as_bytes());
                let combined_hash = format!("{:x}", hasher.finalize());
                let fmt = format!("parsed:{}", meta.engine);
                self.ingest_text(
                    &rel,
                    filename,
                    &combined_hash,
                    &fmt,
                    &parsed_md,
                    client,
                    embedder,
                )
                .await
            } else {
                self.ingest_bytes(&rel, filename, &bytes, client, embedder)
                    .await
            };

            match ingest_res {
                Ok((true, chunks, emb)) => {
                    stats.indexed_docs += 1;
                    stats.total_chunks += chunks;
                    stats.embedded_chunks += emb;
                }
                Ok((false, _, _)) => {
                    stats.skipped_unchanged += 1;
                }
                Err(_) => {
                    // Best-effort per-file skip for unsupported binary assets (e.g. raw PNGs).
                }
            }
        }

        stats.total_chunks = self.chunk_count()?;
        Ok(stats)
    }

    /// Execute hybrid BM25 + Cosine Vector search fused with Reciprocal Rank Fusion (RRF).
    pub async fn search(
        &self,
        kb_name: &str,
        query: &str,
        mode: &str,
        top_k: usize,
        client: &reqwest::Client,
        embedder: Option<&EmbeddingProfile>,
    ) -> Result<RagSearchResult, RagError> {
        let q = query.trim();
        if q.is_empty() {
            return Err(RagError::InvalidInput("Query cannot be empty.".to_string()));
        }
        let k = top_k.clamp(1, 50);
        let norm_mode = match mode.trim().to_ascii_lowercase().as_str() {
            "bm25" | "keyword" => "bm25",
            "vector" | "dense" => "vector",
            _ => "hybrid",
        };

        let query_vec: Option<Vec<f32>> = if norm_mode != "bm25"
            && let Some(prof) = embedder
        {
            embed_texts(client, prof, &[q.to_string()])
                .await
                .ok()
                .and_then(|mut vs| vs.pop())
        } else {
            None
        };

        struct LoadedChunk {
            chunk_id: String,
            doc_id: String,
            filename: String,
            chunk_index: i64,
            text: String,
            tokens: Vec<String>,
            vec: Option<Vec<f32>>,
        }

        let chunks: Vec<LoadedChunk> = {
            let conn = self.connect()?;
            let mut stmt = conn.prepare(
                "SELECT c.chunk_id, c.doc_id, d.filename, c.chunk_index, c.text, c.tokens_json, c.embedding_blob
                 FROM rag_chunks c
                 INNER JOIN rag_documents d ON d.doc_id = c.doc_id",
            )?;
            let rows = stmt.query_map([], |r| {
                let tokens_raw: String = r.get(5)?;
                let tokens: Vec<String> = serde_json::from_str(&tokens_raw).unwrap_or_default();
                let blob: Option<Vec<u8>> = r.get(6)?;
                let vec = blob
                    .as_deref()
                    .map(decode_f32_vec)
                    .filter(|v| !v.is_empty());
                Ok(LoadedChunk {
                    chunk_id: r.get(0)?,
                    doc_id: r.get(1)?,
                    filename: r.get(2)?,
                    chunk_index: r.get(3)?,
                    text: r.get(4)?,
                    tokens,
                    vec,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        if chunks.is_empty() {
            return Ok(RagSearchResult {
                query: q.to_string(),
                kb_name: kb_name.to_string(),
                provider: "rust_hybrid".to_string(),
                mode: norm_mode.to_string(),
                used_vectors: false,
                hits: Vec::new(),
            });
        }

        // 1. Okapi BM25 ranking
        let q_terms = tokenize_bilingual(q);
        let mut bm25_ranks: HashMap<usize, usize> = HashMap::new();
        if norm_mode != "vector" && !q_terms.is_empty() {
            let n = chunks.len() as f64;
            let avg_dl = (chunks.iter().map(|c| c.tokens.len()).sum::<usize>() as f64 / n).max(1.0);
            let mut df: HashMap<&str, usize> = HashMap::new();
            for term in &q_terms {
                let count = chunks
                    .iter()
                    .filter(|c| c.tokens.iter().any(|t| t == term))
                    .count();
                df.insert(term.as_str(), count);
            }
            let k1 = 1.5f64;
            let b_param = 0.75f64;
            let mut scored = Vec::new();
            for (idx, c) in chunks.iter().enumerate() {
                let dl = c.tokens.len() as f64;
                let mut tf_map: HashMap<&str, usize> = HashMap::new();
                for t in &c.tokens {
                    *tf_map.entry(t.as_str()).or_insert(0) += 1;
                }
                let mut score = 0.0f64;
                for term in &q_terms {
                    let tf = *tf_map.get(term.as_str()).unwrap_or(&0) as f64;
                    if tf == 0.0 {
                        continue;
                    }
                    let doc_freq = *df.get(term.as_str()).unwrap_or(&0) as f64;
                    let idf = ((n - doc_freq + 0.5) / (doc_freq + 0.5) + 1.0).ln();
                    score += idf
                        * ((tf * (k1 + 1.0)) / (tf + k1 * (1.0 - b_param + b_param * dl / avg_dl)));
                }
                if score > 0.0 {
                    scored.push((idx, score));
                }
            }
            scored.sort_by(|a, b| b.1.total_cmp(&a.1));
            for (rank, (idx, _)) in scored.into_iter().enumerate() {
                bm25_ranks.insert(idx, rank + 1);
            }
        }

        // 2. Dense Cosine Vector ranking
        let mut vec_ranks: HashMap<usize, usize> = HashMap::new();
        let mut used_vectors = false;
        if let Some(ref qv) = query_vec {
            let mut scored = Vec::new();
            for (idx, c) in chunks.iter().enumerate() {
                if let Some(ref cv) = c.vec
                    && cv.len() == qv.len()
                {
                    used_vectors = true;
                    let sim = cosine_similarity(qv, cv);
                    if sim > 0.0 {
                        scored.push((idx, sim));
                    }
                }
            }
            scored.sort_by(|a, b| b.1.total_cmp(&a.1));
            for (rank, (idx, _)) in scored.into_iter().enumerate() {
                vec_ranks.insert(idx, rank + 1);
            }
        }

        // 3. Reciprocal Rank Fusion (RRF)
        let mut fused: Vec<(usize, f64)> = Vec::new();
        for idx in 0..chunks.len() {
            let br = bm25_ranks.get(&idx).copied();
            let vr = vec_ranks.get(&idx).copied();
            if br.is_none() && vr.is_none() {
                continue;
            }
            let mut rrf = 0.0f64;
            if let Some(r) = br {
                rrf += 1.0 / (RRF_K + r as f64);
            }
            if let Some(r) = vr {
                rrf += 1.0 / (RRF_K + r as f64);
            }
            fused.push((idx, rrf));
        }
        fused.sort_by(|a, b| b.1.total_cmp(&a.1));
        fused.truncate(k);

        let hits = fused
            .into_iter()
            .map(|(idx, score)| {
                let c = &chunks[idx];
                RagHit {
                    chunk_id: c.chunk_id.clone(),
                    doc_id: c.doc_id.clone(),
                    filename: c.filename.clone(),
                    chunk_index: c.chunk_index,
                    score: (score * 100_000.0).round() / 100_000.0,
                    bm25_rank: bm25_ranks.get(&idx).copied(),
                    vector_rank: vec_ranks.get(&idx).copied(),
                    snippet: c.text.chars().take(600).collect(),
                }
            })
            .collect();

        Ok(RagSearchResult {
            query: q.to_string(),
            kb_name: kb_name.to_string(),
            provider: "rust_hybrid".to_string(),
            mode: norm_mode.to_string(),
            used_vectors,
            hits,
        })
    }
}

fn collect_files_recursive(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n.starts_with('.'))
        {
            continue;
        }
        if p.is_dir() {
            collect_files_recursive(&p, out);
        } else if p.is_file() {
            out.push(p);
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::response::Json;
    use axum::routing::post;
    use serde_json::{Value, json};
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn syncs_kb_directory_and_executes_hybrid_bm25_plus_vector_rrf_search() {
        // Mock OpenAI /embeddings endpoint returning deterministic 3-D semantic vectors
        let app = Router::new().route(
            "/v1/embeddings",
            post(|Json(body): Json<Value>| async move {
                let inputs = body["input"].as_array().cloned().unwrap_or_default();
                let data: Vec<Value> = inputs
                    .iter()
                    .enumerate()
                    .map(|(i, v)| {
                        let text = v.as_str().unwrap_or("").to_ascii_lowercase();
                        let emb = if text.contains("fourier")
                            || text.contains("frequency")
                            || text.contains("spectrum")
                        {
                            vec![0.95, 0.05, 0.0]
                        } else if text.contains("rust") || text.contains("borrow") {
                            vec![0.0, 0.95, 0.05]
                        } else {
                            vec![0.05, 0.0, 0.95]
                        };
                        json!({"object": "embedding", "index": i, "embedding": emb})
                    })
                    .collect();
                Json(json!({"data": data}))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempdir().unwrap();
        let kb_dir = dir.path().join("signals");
        fs::create_dir_all(kb_dir.join("raw")).unwrap();
        fs::write(
            kb_dir.join("raw").join("fourier.md"),
            "# Fourier Analysis\nThe Fourier transform maps a time-domain signal to its frequency spectrum.",
        )
        .unwrap();
        fs::write(
            kb_dir.join("raw").join("rust.md"),
            "# Rust Memory\nThe borrow checker enforces aliasing XOR mutability at compile time.",
        )
        .unwrap();

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let profile = EmbeddingProfile {
            binding: "openai".to_string(),
            endpoint_url: format!("http://{addr}/v1/embeddings"),
            api_key: "sk-mock".to_string(),
            model: "mock-embed-3d".to_string(),
            extra_headers: HashMap::new(),
        };

        let index = HybridRagIndex::open_for_kb(&kb_dir).unwrap();
        let st1 = index
            .sync_kb_directory(&kb_dir, &client, Some(&profile))
            .await
            .unwrap();
        assert_eq!(st1.indexed_docs, 2);
        assert_eq!(st1.embedded_chunks, 2);

        // Second sync is idempotent (SHA-256 unchanged -> 0 re-indexed)
        let st2 = index
            .sync_kb_directory(&kb_dir, &client, Some(&profile))
            .await
            .unwrap();
        assert_eq!(st2.indexed_docs, 0);
        assert_eq!(st2.skipped_unchanged, 2);

        // Hybrid RRF query hits both BM25 + Vector ranks
        let res = index
            .search(
                "signals",
                "frequency spectrum signal",
                "hybrid",
                3,
                &client,
                Some(&profile),
            )
            .await
            .unwrap();
        assert!(res.used_vectors);
        assert_eq!(res.hits[0].filename, "fourier.md");
        assert_eq!(res.hits[0].bm25_rank, Some(1));
        assert_eq!(res.hits[0].vector_rank, Some(1));
    }

    #[tokio::test]
    async fn tokenizer_handles_cjk_bigrams_multilingual_and_latex_commands_and_prefers_parsed_cache()
     {
        let toks = tokenize_bilingual("傅里叶变换 \\int_{-\\infty}^{\\infty} \\nabla f(x) Über");
        assert!(toks.contains(&"傅里".to_string()));
        assert!(toks.contains(&"变换".to_string()));
        assert!(toks.contains(&"int".to_string()));
        assert!(toks.contains(&"nabla".to_string()));
        assert!(toks.contains(&"über".to_string()));

        // Verify sync_kb_directory indexes the cached parsed Markdown (e.g., from MinerU/VLM)
        // instead of raw unparsed binary bytes.
        let dir = tempdir().unwrap();
        let kb_dir = dir.path().join("textbook");
        fs::create_dir_all(kb_dir.join("raw")).unwrap();
        let raw_bytes = b"raw-binary-scan-placeholder";
        fs::write(kb_dir.join("raw").join("scan.bin"), raw_bytes).unwrap();
        let parsed_doc = deeptutor_docs::ExtractedDocument {
            title: "scan.bin".to_string(),
            format: "markdown".to_string(),
            text: "# 高等数学\n\n拉格朗日中值定理：$$f(b)-f(a) = f'(\\xi)(b-a)$$".to_string(),
            pages: vec![
                "# 高等数学\n\n拉格朗日中值定理：$$f(b)-f(a) = f'(\\xi)(b-a)$$".to_string(),
            ],
            outline: Vec::new(),
            truncated: false,
            engine: "mineru_cloud".to_string(),
        };
        let parsed_out = deeptutor_docs::pipeline::ParsedDocumentOutput {
            document: parsed_doc,
            content_list: None,
            pdf_inspection: None,
            fallback_warning: None,
        };
        deeptutor_docs::pipeline::save_parsed_cache(&kb_dir, "scan.bin", raw_bytes, &parsed_out)
            .unwrap();

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let index = HybridRagIndex::open_for_kb(&kb_dir).unwrap();
        let st = index
            .sync_kb_directory(&kb_dir, &client, None)
            .await
            .unwrap();
        assert_eq!(st.indexed_docs, 1);

        let res = index
            .search("textbook", "拉格朗日中值定理", "bm25", 3, &client, None)
            .await
            .unwrap();
        assert_eq!(res.hits.len(), 1);
        assert!(res.hits[0].snippet.contains("f'(\\xi)"));
    }
}
