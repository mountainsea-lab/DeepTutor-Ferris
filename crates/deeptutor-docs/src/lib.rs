//! Native Rust document extraction, Office/DOCX export, MarginNote 4 bridge & archive
//! engine, and dual-mode (`BuiltIn` / `ExternalHttp`) `M-03`/`M-07` pipelines for DeepTutor.
//!
//! Covers:
//! - **M-05** (`pdf`): Pure-Rust PDF text, metadata & outline extraction via `lopdf`.
//! - **M-06** (`office`): Pure-Rust DOCX, PPTX, XLSX/XLS/ODS (`calamine`), EPUB OPF-spine
//!   extraction + Markdown-to-DOCX OOXML writer.
//! - **M-08** (`marginnote4`): Pure-Rust MarginNote 4 SQLite sync store (`mn4_objects`,
//!   `mn4_devices`, `mn4_cursors`, `mn4_tombstones`) + `.marginpkg` archive reader.
//! - **M-03 / M-07** (`dual_mode`): Executable dual-mode engines supporting both built-in
//!   Rust execution (chunking + Okapi BM25 + entity graph / native parser) and external
//!   third-party HTTP parsing/GraphRAG services.

pub mod dual_mode;
pub mod marginnote4;
pub mod office;
pub mod pdf;
pub mod pipeline;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_MAX_EXTRACTED_CHARS: usize = 200_000;
/// Higher extraction budget used when caching full textbooks/manuals into a Knowledge Base.
pub const KB_MAX_EXTRACTED_CHARS: usize = 2_000_000;

#[derive(Debug, Error)]
pub enum DocsError {
    #[error("Invalid input: {0}")]
    InvalidInput(String),
    #[error("Unsupported format: {0}")]
    UnsupportedFormat(String),
    #[error("Parse error: {0}")]
    Parse(String),
    #[error("Archive safety limit exceeded: {0}")]
    ArchiveLimit(String),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutlineItem {
    pub title: String,
    pub level: usize,
    pub page: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedDocument {
    pub format: String,
    pub title: String,
    pub text: String,
    pub pages: Vec<String>,
    pub outline: Vec<OutlineItem>,
    pub truncated: bool,
    pub engine: String,
}

fn truncate_chars(text: &str, max_chars: usize) -> (String, bool) {
    let limit = max_chars.max(64);
    if text.chars().count() <= limit {
        return (text.to_string(), false);
    }
    let cut: String = text.chars().take(limit).collect();
    (format!("{cut}\n…[truncated]"), true)
}

/// Extract text/structure from any supported DeepTutor document byte buffer.
///
/// Format detection inspects both file extension and magic bytes (`%PDF-`, `PK\x03\x04`).
pub fn extract_document_bytes(
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ExtractedDocument, DocsError> {
    if bytes.is_empty() {
        return Err(DocsError::InvalidInput(
            "Empty document payload.".to_string(),
        ));
    }
    let ext = filename
        .rsplit('.')
        .next()
        .filter(|_| filename.contains('.'))
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();

    let mut doc = if ext == "pdf" || bytes.starts_with(b"%PDF-") {
        pdf::extract_pdf_bytes(bytes)?
    } else if ext == "docx" {
        office::extract_docx_bytes(bytes)?
    } else if ext == "pptx" {
        office::extract_pptx_bytes(bytes)?
    } else if matches!(ext.as_str(), "xlsx" | "xls" | "ods" | "xlsb") {
        office::extract_spreadsheet_bytes(filename, bytes)?
    } else if ext == "epub" {
        office::extract_epub_bytes(bytes)?
    } else if ext == "marginpkg" {
        marginnote4::extract_marginpkg_bytes(bytes)?
    } else {
        office::extract_text_bytes(&ext, bytes)?
    };

    let (clamped, truncated) = truncate_chars(&doc.text, max_chars);
    doc.text = clamped;
    doc.truncated = truncated;
    Ok(doc)
}
