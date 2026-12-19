//! Native Rust `M-01`, `M-02` (dual-mode LightRAG), and `M-04` (PageIndex + Rerank) RAG engines for DeepTutor.
//!
//! Combines:
//! - Persistent per-KB SQLite hybrid index (`<kb_dir>/rust_rag_index.db`, WAL mode)
//! - Incremental SHA-256 directory synchronization over `<kb_dir>/raw/` & `content_list/`
//!   via `deeptutor-docs` (`M-05`/`M-06`/`M-08` or external `M-07` HTTP parser)
//! - OpenAI-compatible / Ollama / SiliconFlow HTTP embedding client (`embedder`)
//! - Okapi BM25 + Cosine Vector Similarity fused via Reciprocal Rank Fusion (`index`)
//! - Dual-mode `M-02` LightRAG entity/relation dual-level graph + external `lightrag-server` HTTP (`lightrag`)
//! - Pure-Rust `M-04` hierarchical PageIndex tree search (`pageindex`) + dual-mode Reranker (`rerank`).

pub mod chunk;
pub mod embedder;
pub mod graph;
pub mod index;
pub mod lightrag;
pub mod llm_graph;
pub mod pageindex;
pub mod rerank;
pub mod retrieval;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum RagError {
    #[error("Invalid input: {0}")]
    InvalidInput(String),
    #[error("Knowledge base not found: {0}")]
    KbNotFound(String),
    #[error("Document parse error: {0}")]
    Docs(#[from] deeptutor_docs::DocsError),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("HTTP embedding error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Provider error: {0}")]
    Provider(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
