//! Multi-engine high-accuracy document parsing pipeline (`M-07` Dual-Mode + VLM + Local Rust).
//!
//! Supports both **offline local** and **online third-party** parsing engines optimized for
//! Chinese/multilingual textbooks with LaTeX math formulas, tables, and scanned pages:
//! - `mineru` (Cloud API v4 batch upload + ZIP Markdown/content_list extraction, OR Local CLI)
//! - `docling` (Docling Serve remote HTTP `POST /v1/convert/file`)
//! - `tika` (Apache Tika remote HTTP `PUT /tika`)
//! - `vlm` (Multimodal Vision LLM page-to-Markdown transcription — works online with GPT/Gemini/Qwen-VL
//!   and offline with Ollama vision models like `qwen2.5-vl` / `qwen3-vl`)
//! - `xberg` / `external_http` (Xberg/Kreuzberg `POST /extract` or generic `POST /parse` HTTP bridge)
//! - `rust_builtin` (Always-available zero-dependency offline fallback via `deeptutor-docs`).
//!
//! Parsed outputs are cached under `<kb_dir>/parsed/<rel>.md` (with SHA-256 metadata sidecars)
//! and optional `<kb_dir>/content_list/` JSON so downstream chunkers, RAG indices, and Knowledge
//! Graphs automatically index high-fidelity Markdown preserving `$...$`/`$$...$$` formulas and tables.

use std::fs;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::process::Command;
use uuid::Uuid;
use zip::ZipArchive;

use crate::pdf::{PdfInspectionReport, extract_and_inspect_pdf_bytes};
use crate::{DocsError, ExtractedDocument, KB_MAX_EXTRACTED_CHARS, extract_document_bytes};

const VLM_TRANSCRIPTION_PROMPT: &str = "\
Transcribe this document page into clean, faithful Markdown.\n\
Requirements:\n\
1. Preserve the exact original language (Chinese, English, or mixed) without translating or summarizing.\n\
2. Convert every inline mathematical expression to LaTeX `$...$` and every display/numbered equation to `$$...$$`.\n\
3. Convert all tables to clean GitHub-Flavored Markdown tables preserving all rows, columns, and numbers.\n\
4. Preserve heading hierarchy (`#`, `##`, `###`) and natural multi-column reading order.\n\
5. Output ONLY the transcribed Markdown content with no preamble or commentary.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MinerUConfig {
    pub mode: String,
    pub api_base_url: String,
    pub api_token: String,
    pub local_cli_path: String,
    pub model_version: String,
    pub language: String,
    pub enable_formula: bool,
    pub enable_table: bool,
    pub is_ocr: bool,
    pub poll_interval_ms: u64,
    pub max_poll_attempts: usize,
}

impl Default for MinerUConfig {
    fn default() -> Self {
        Self {
            mode: "cloud".to_string(),
            api_base_url: "https://mineru.net".to_string(),
            api_token: String::new(),
            local_cli_path: String::new(),
            model_version: "vlm".to_string(),
            language: "auto".to_string(),
            enable_formula: true,
            enable_table: true,
            is_ocr: false,
            poll_interval_ms: 2_000,
            max_poll_attempts: 90,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoclingConfig {
    pub api_base_url: String,
    pub api_token: String,
    pub do_ocr: bool,
    pub do_table_structure: bool,
}

impl Default for DoclingConfig {
    fn default() -> Self {
        Self {
            api_base_url: "http://localhost:5001".to_string(),
            api_token: String::new(),
            do_ocr: true,
            do_table_structure: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TikaConfig {
    pub server_url: String,
}

impl Default for TikaConfig {
    fn default() -> Self {
        Self {
            server_url: "http://localhost:9998".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VlmParserConfig {
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    pub max_pages: usize,
    pub dpi: u32,
}

impl Default for VlmParserConfig {
    fn default() -> Self {
        Self {
            base_url: String::new(),
            api_key: String::new(),
            model: String::new(),
            max_pages: 40,
            dpi: 150,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ExternalHttpParserConfig {
    pub base_url: String,
    pub api_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocumentParsingConfig {
    pub engine: String,
    pub auto_vlm_on_scanned_pdf: bool,
    pub mineru: MinerUConfig,
    pub docling: DoclingConfig,
    pub tika: TikaConfig,
    pub vlm: Option<VlmParserConfig>,
    pub external_http: Option<ExternalHttpParserConfig>,
}

impl Default for DocumentParsingConfig {
    fn default() -> Self {
        Self {
            engine: "rust_builtin".to_string(),
            auto_vlm_on_scanned_pdf: false,
            mineru: MinerUConfig::default(),
            docling: DoclingConfig::default(),
            tika: TikaConfig::default(),
            vlm: None,
            external_http: None,
        }
    }
}

impl DocumentParsingConfig {
    /// Load parsing configuration from `<settings_dir>/{document_parsing.json, mineru.json, model_catalog.json}`
    /// with optional environment variable overrides (`DEEPTUTOR_PARSER_ENGINE`, `DEEPTUTOR_MINERU_API_TOKEN`,
    /// `DEEPTUTOR_DOCLING_URL`, `DEEPTUTOR_TIKA_URL`, `DEEPTUTOR_PARSER_HTTP_URL`, `DEEPTUTOR_VLM_*`).
    pub fn load_from_settings_dir(settings_dir: &Path) -> Self {
        let mut cfg = Self::default();

        let read_json = |name: &str| -> Option<Value> {
            fs::read_to_string(settings_dir.join(name))
                .ok()
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        };

        let doc_json = read_json("document_parsing.json").unwrap_or_else(|| json!({}));
        let mineru_json = read_json("mineru.json");

        if let Some(eng) = doc_json.get("engine").and_then(Value::as_str)
            && !eng.trim().is_empty()
        {
            cfg.engine = eng.trim().to_ascii_lowercase();
        }
        if let Some(auto_vlm) = doc_json
            .get("auto_vlm_on_scanned_pdf")
            .or_else(|| doc_json.get("image_caption"))
            .and_then(Value::as_bool)
        {
            cfg.auto_vlm_on_scanned_pdf = auto_vlm;
        }

        // MinerU settings (`document_parsing.json -> engines.mineru` overlaid with `mineru.json`)
        let mineru_src = doc_json.pointer("/engines/mineru").or(mineru_json.as_ref());
        if let Some(m) = mineru_src {
            if let Some(s) = m.get("mode").and_then(Value::as_str)
                && !s.trim().is_empty()
            {
                cfg.mineru.mode = s.trim().to_ascii_lowercase();
            }
            if let Some(s) = m.get("api_base_url").and_then(Value::as_str)
                && !s.trim().is_empty()
            {
                cfg.mineru.api_base_url = s.trim().trim_end_matches('/').to_string();
            }
            if let Some(tok) = extract_token(m.get("api_token")) {
                cfg.mineru.api_token = tok;
            }
            if let Some(s) = m.get("local_cli_path").and_then(Value::as_str) {
                cfg.mineru.local_cli_path = s.trim().to_string();
            }
            if let Some(s) = m.get("model_version").and_then(Value::as_str)
                && !s.trim().is_empty()
            {
                cfg.mineru.model_version = s.trim().to_string();
            }
            if let Some(s) = m.get("language").and_then(Value::as_str)
                && !s.trim().is_empty()
            {
                cfg.mineru.language = s.trim().to_string();
            }
            if let Some(b) = m.get("enable_formula").and_then(Value::as_bool) {
                cfg.mineru.enable_formula = b;
            }
            if let Some(b) = m.get("enable_table").and_then(Value::as_bool) {
                cfg.mineru.enable_table = b;
            }
            if let Some(b) = m.get("is_ocr").and_then(Value::as_bool) {
                cfg.mineru.is_ocr = b;
            }
        }
        // If `engines.mineru.api_token` was empty, also check standalone `mineru.json`.
        if cfg.mineru.api_token.is_empty()
            && let Some(m) = mineru_json.as_ref()
            && let Some(tok) = extract_token(m.get("api_token"))
        {
            cfg.mineru.api_token = tok;
        }

        // Docling Serve settings
        if let Some(d) = doc_json.pointer("/engines/docling") {
            if let Some(s) = d
                .get("api_base_url")
                .or_else(|| d.get("server_url"))
                .and_then(Value::as_str)
                && !s.trim().is_empty()
            {
                cfg.docling.api_base_url = s.trim().trim_end_matches('/').to_string();
            }
            if let Some(tok) = extract_token(d.get("api_token")) {
                cfg.docling.api_token = tok;
            }
            if let Some(b) = d.get("do_ocr").and_then(Value::as_bool) {
                cfg.docling.do_ocr = b;
            }
            if let Some(b) = d.get("do_table_structure").and_then(Value::as_bool) {
                cfg.docling.do_table_structure = b;
            }
        }

        // Apache Tika settings
        if let Some(t) = doc_json.pointer("/engines/tika")
            && let Some(s) = t.get("server_url").and_then(Value::as_str)
            && !s.trim().is_empty()
        {
            cfg.tika.server_url = s.trim().trim_end_matches('/').to_string();
        }

        // External HTTP / Xberg settings
        if let Some(x) = doc_json
            .pointer("/engines/xberg")
            .or_else(|| doc_json.pointer("/engines/external_http"))
            && let Some(url) = x
                .get("api_base_url")
                .or_else(|| x.get("server_url"))
                .or_else(|| x.get("base_url"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            cfg.external_http = Some(ExternalHttpParserConfig {
                base_url: url.trim_end_matches('/').to_string(),
                api_key: extract_token(x.get("api_token").or_else(|| x.get("api_key")))
                    .unwrap_or_default(),
            });
        }

        // VLM config from `image_description_model` or `model_catalog.json`
        if let Some(catalog) = read_json("model_catalog.json") {
            let selection = doc_json
                .get("image_description_model")
                .filter(|v| v.is_object());
            if let Some(vlm) = resolve_vlm_from_catalog(&catalog, selection) {
                cfg.vlm = Some(vlm);
            }
        }

        // Environment variable overrides (take precedence for Docker/CLI/testing)
        if let Ok(eng) = std::env::var("DEEPTUTOR_PARSER_ENGINE")
            && !eng.trim().is_empty()
        {
            cfg.engine = eng.trim().to_ascii_lowercase();
        }
        if let Ok(tok) = std::env::var("DEEPTUTOR_MINERU_API_TOKEN")
            && !tok.trim().is_empty()
        {
            cfg.mineru.api_token = tok.trim().to_string();
        }
        if let Ok(base) = std::env::var("DEEPTUTOR_MINERU_API_BASE_URL")
            && !base.trim().is_empty()
        {
            cfg.mineru.api_base_url = base.trim().trim_end_matches('/').to_string();
        }
        if let Ok(url) = std::env::var("DEEPTUTOR_DOCLING_URL")
            && !url.trim().is_empty()
        {
            cfg.docling.api_base_url = url.trim().trim_end_matches('/').to_string();
        }
        if let Ok(url) = std::env::var("DEEPTUTOR_TIKA_URL")
            && !url.trim().is_empty()
        {
            cfg.tika.server_url = url.trim().trim_end_matches('/').to_string();
        }
        if let Ok(url) = std::env::var("DEEPTUTOR_PARSER_HTTP_URL")
            && !url.trim().is_empty()
        {
            cfg.external_http = Some(ExternalHttpParserConfig {
                base_url: url.trim().trim_end_matches('/').to_string(),
                api_key: std::env::var("DEEPTUTOR_PARSER_HTTP_API_KEY")
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
            });
            if cfg.engine == "rust_builtin" {
                cfg.engine = "external_http".to_string();
            }
        }
        if let (Ok(base), Ok(model)) = (
            std::env::var("DEEPTUTOR_VLM_BASE_URL"),
            std::env::var("DEEPTUTOR_VLM_MODEL"),
        ) && !base.trim().is_empty()
            && !model.trim().is_empty()
        {
            cfg.vlm = Some(VlmParserConfig {
                base_url: base.trim().trim_end_matches('/').to_string(),
                api_key: std::env::var("DEEPTUTOR_VLM_API_KEY")
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                model: model.trim().to_string(),
                ..VlmParserConfig::default()
            });
        }

        cfg
    }
}

fn extract_token(val: Option<&Value>) -> Option<String> {
    match val {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .find(|s| !s.is_empty())
            .map(str::to_string),
        _ => None,
    }
}

fn resolve_vlm_from_catalog(catalog: &Value, selection: Option<&Value>) -> Option<VlmParserConfig> {
    let llm_svc = catalog.pointer("/services/llm")?;
    let profiles = llm_svc.get("profiles")?.as_array()?;
    let sel_pid = selection
        .and_then(|s| s.get("profile_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            llm_svc
                .get("active_profile_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        });
    let profile = match sel_pid {
        Some(pid) => profiles
            .iter()
            .find(|p| p.get("id").and_then(Value::as_str) == Some(pid))
            .or_else(|| profiles.first())?,
        None => profiles.first()?,
    };
    let sel_mid = selection
        .and_then(|s| s.get("model_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            llm_svc
                .get("active_model_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        });
    let model_obj = profile
        .get("models")
        .and_then(Value::as_array)
        .and_then(|arr| match sel_mid {
            Some(mid) => arr
                .iter()
                .find(|m| {
                    m.get("id").and_then(Value::as_str) == Some(mid)
                        || m.get("model").and_then(Value::as_str) == Some(mid)
                })
                .or_else(|| arr.first()),
            None => arr.first(),
        });
    let conn_id = model_obj
        .and_then(|m| m.pointer("/provider_ref/connection_id"))
        .or_else(|| profile.pointer("/provider_ref/connection_id"))
        .or_else(|| profile.get("connection_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty());
    let conn = conn_id.and_then(|cid| {
        catalog
            .get("connections")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
            })
    });
    let base_url = profile
        .get("base_url")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            conn.and_then(|c| c.get("base_url"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })?
        .trim()
        .trim_end_matches('/')
        .to_string();
    let api_key = extract_token(profile.get("api_key"))
        .or_else(|| extract_token(conn.and_then(|c| c.get("api_key"))))
        .unwrap_or_default();
    let model = model_obj
        .and_then(|m| {
            m.get("model")
                .or_else(|| m.get("id"))
                .and_then(Value::as_str)
        })
        .or_else(|| profile.get("model").and_then(Value::as_str))?
        .trim()
        .to_string();
    if base_url.is_empty() || model.is_empty() {
        return None;
    }
    Some(VlmParserConfig {
        base_url,
        api_key,
        model,
        ..VlmParserConfig::default()
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParsedDocumentOutput {
    pub document: ExtractedDocument,
    pub content_list: Option<Value>,
    pub pdf_inspection: Option<PdfInspectionReport>,
    pub fallback_warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParsedCacheMeta {
    pub source_rel: String,
    pub source_sha256: String,
    pub engine: String,
    pub format: String,
    pub char_count: usize,
    pub formula_blocks: usize,
    pub table_lines: usize,
    pub parsed_at: f64,
    pub fallback_warning: Option<String>,
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

fn now_unix_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn file_ext_lower(filename: &str) -> String {
    Path::new(filename)
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default()
}

fn is_image_ext(ext: &str) -> bool {
    matches!(ext, "png" | "jpg" | "jpeg" | "webp" | "bmp" | "gif")
}

fn is_plain_text_ext(ext: &str) -> bool {
    matches!(
        ext,
        "md" | "markdown" | "txt" | "csv" | "tsv" | "json" | "yaml" | "yml" | "toml" | "tex"
    )
}

fn count_markdown_structures(text: &str) -> (usize, usize) {
    let display_math = text.matches("$$").count() / 2 + text.matches("\\begin{equation").count();
    let table_lines = text
        .lines()
        .filter(|l| {
            let t = l.trim();
            t.starts_with('|') && t.ends_with('|') && t.len() >= 3
        })
        .count();
    (display_math, table_lines)
}

/// Compute `<kb_dir>/parsed/<rel_path>.md` and `.meta.json` sidecar paths for a raw KB file.
pub fn parsed_cache_paths(kb_dir: &Path, raw_rel_path: &str) -> (PathBuf, PathBuf) {
    let norm = raw_rel_path
        .trim()
        .replace('\\', "/")
        .trim_start_matches("raw/")
        .trim_start_matches('/')
        .to_string();
    let base = kb_dir.join("parsed");
    let md_path = base.join(format!("{norm}.md"));
    let meta_path = base.join(format!("{norm}.meta.json"));
    (md_path, meta_path)
}

/// Persist high-fidelity parsed Markdown (and optional MinerU/Docling `content_list.json`) into `<kb_dir>/parsed/`.
pub fn save_parsed_cache(
    kb_dir: &Path,
    raw_rel_path: &str,
    raw_bytes: &[u8],
    parsed: &ParsedDocumentOutput,
) -> Result<ParsedCacheMeta, DocsError> {
    let (md_path, meta_path) = parsed_cache_paths(kb_dir, raw_rel_path);
    if let Some(parent) = md_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&md_path, &parsed.document.text)?;

    let (formula_blocks, table_lines) = count_markdown_structures(&parsed.document.text);
    let meta = ParsedCacheMeta {
        source_rel: raw_rel_path.replace('\\', "/"),
        source_sha256: sha256_hex(raw_bytes),
        engine: parsed.document.engine.clone(),
        format: parsed.document.format.clone(),
        char_count: parsed.document.text.chars().count(),
        formula_blocks,
        table_lines,
        parsed_at: now_unix_f64(),
        fallback_warning: parsed.fallback_warning.clone(),
    };
    let meta_str = serde_json::to_string_pretty(&meta)
        .map_err(|e| DocsError::Parse(format!("serialize parsed meta failed: {e}")))?;
    fs::write(&meta_path, meta_str)?;

    if let Some(ref cl) = parsed.content_list {
        let cl_dir = kb_dir.join("content_list");
        fs::create_dir_all(&cl_dir)?;
        let stem = Path::new(raw_rel_path)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("document");
        let cl_file = cl_dir.join(format!("{stem}_content_list.json"));
        if let Ok(text) = serde_json::to_string_pretty(cl) {
            let _ = fs::write(cl_file, text);
        }
    }

    Ok(meta)
}

/// Load cached parsed Markdown for a raw file if its SHA-256 matches the current raw bytes.
pub fn load_valid_parsed_markdown(
    kb_dir: &Path,
    raw_rel_path: &str,
    raw_bytes: &[u8],
) -> Option<(String, ParsedCacheMeta)> {
    let (md_path, meta_path) = parsed_cache_paths(kb_dir, raw_rel_path);
    if !md_path.is_file() || !meta_path.is_file() {
        return None;
    }
    let meta_raw = fs::read_to_string(&meta_path).ok()?;
    let meta: ParsedCacheMeta = serde_json::from_str(&meta_raw).ok()?;
    if meta.source_sha256 != sha256_hex(raw_bytes) {
        return None;
    }
    let md = fs::read_to_string(&md_path).ok()?;
    if md.trim().is_empty() {
        return None;
    }
    Some((md, meta))
}

/// Remove cached parsed artifacts when a raw KB file is deleted.
pub fn remove_parsed_cache(kb_dir: &Path, raw_rel_path: &str) {
    let (md_path, meta_path) = parsed_cache_paths(kb_dir, raw_rel_path);
    let _ = fs::remove_file(md_path);
    let _ = fs::remove_file(meta_path);
}

/// Parse a document using the configured multi-engine pipeline with graceful fallback to `rust_builtin`.
pub async fn parse_document_with_config(
    client: &reqwest::Client,
    cfg: &DocumentParsingConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, DocsError> {
    let ext = file_ext_lower(filename);

    // Plain Markdown/text/TeX files need no heavy remote OCR/layout conversion.
    if is_plain_text_ext(&ext) {
        let doc = extract_document_bytes(filename, bytes, max_chars)?;
        return Ok(ParsedDocumentOutput {
            document: doc,
            content_list: None,
            pdf_inspection: None,
            fallback_warning: None,
        });
    }

    let engine = cfg.engine.trim().to_ascii_lowercase();
    let is_pdf = ext == "pdf" || bytes.starts_with(b"%PDF-");

    // For built-in PDF parsing, perform extraction + OCR inspection in a single blocking pass so
    // large textbooks are never parsed twice and never block the async runtime.
    let mut pre_extracted_pdf: Option<(ExtractedDocument, PdfInspectionReport)> = None;
    let is_external_engine = matches!(
        engine.as_str(),
        "mineru" | "docling" | "tika" | "xberg" | "kreuzberg" | "external_http" | "vlm"
    );
    if !is_external_engine && is_pdf {
        let bytes_owned = bytes.to_vec();
        let (mut doc, report) =
            tokio::task::spawn_blocking(move || extract_and_inspect_pdf_bytes(&bytes_owned))
                .await
                .map_err(|e| DocsError::Parse(format!("PDF extraction task failed: {e}")))??;
        let (clamped, truncated) = truncate_to_chars(&doc.text, max_chars.max(64));
        doc.text = clamped;
        doc.truncated = truncated;
        pre_extracted_pdf = Some((doc, report));
    }

    let attempt: Option<Result<ParsedDocumentOutput, String>> = match engine.as_str() {
        "mineru" => {
            if cfg.mineru.mode == "local" {
                Some(parse_with_mineru_local_cli(&cfg.mineru, filename, bytes, max_chars).await)
            } else if !cfg.mineru.api_token.trim().is_empty() {
                Some(parse_with_mineru_cloud(client, &cfg.mineru, filename, bytes, max_chars).await)
            } else {
                Some(Err(
                    "MinerU cloud api_token is not configured; falling back to built-in parser."
                        .to_string(),
                ))
            }
        }
        "docling" => {
            Some(parse_with_docling_serve(client, &cfg.docling, filename, bytes, max_chars).await)
        }
        "tika" => Some(parse_with_tika(client, &cfg.tika, filename, bytes, max_chars).await),
        "xberg" | "kreuzberg" | "external_http" => {
            if let Some(ref ext_cfg) = cfg.external_http {
                Some(parse_with_xberg_or_http(client, ext_cfg, filename, bytes, max_chars).await)
            } else {
                Some(Err(
                    "External HTTP/Xberg parser URL is not configured; falling back to built-in parser."
                        .to_string(),
                ))
            }
        }
        "vlm" => {
            if let Some(ref vlm) = cfg.vlm {
                Some(parse_with_vlm_vision(client, vlm, filename, bytes, max_chars).await)
            } else {
                Some(Err(
                    "VLM parser model is not configured; falling back to built-in parser."
                        .to_string(),
                ))
            }
        }
        _ => {
            // Built-in mode: optionally auto-escalate scanned PDFs or direct images to VLM if enabled.
            let should_auto_vlm = cfg.auto_vlm_on_scanned_pdf
                && (is_image_ext(&ext)
                    || pre_extracted_pdf
                        .as_ref()
                        .is_some_and(|(_, rep)| rep.needs_ocr_or_vlm));
            if should_auto_vlm && let Some(ref vlm) = cfg.vlm {
                Some(parse_with_vlm_vision(client, vlm, filename, bytes, max_chars).await)
            } else {
                None
            }
        }
    };

    let mut fallback_warning = None;
    if let Some(res) = attempt {
        match res {
            Ok(mut out) => {
                if out.pdf_inspection.is_none() {
                    out.pdf_inspection = pre_extracted_pdf.map(|(_, rep)| rep);
                }
                return Ok(out);
            }
            Err(err) => {
                fallback_warning = Some(err);
            }
        }
    }

    // If an image file failed VLM/external OCR, return clean error instead of crashing `extract_document_bytes`.
    if is_image_ext(&ext) {
        return Err(DocsError::Parse(fallback_warning.unwrap_or_else(|| {
            "Image files require an OCR/VLM engine (mineru, docling, xberg, or vlm).".to_string()
        })));
    }

    if let Some((doc, report)) = pre_extracted_pdf {
        return Ok(ParsedDocumentOutput {
            document: doc,
            content_list: None,
            pdf_inspection: Some(report),
            fallback_warning,
        });
    }

    if is_pdf {
        let bytes_owned = bytes.to_vec();
        let (mut doc, report) =
            tokio::task::spawn_blocking(move || extract_and_inspect_pdf_bytes(&bytes_owned))
                .await
                .map_err(|e| DocsError::Parse(format!("PDF extraction task failed: {e}")))??;
        let (clamped, truncated) = truncate_to_chars(&doc.text, max_chars.max(64));
        doc.text = clamped;
        doc.truncated = truncated;
        return Ok(ParsedDocumentOutput {
            document: doc,
            content_list: None,
            pdf_inspection: Some(report),
            fallback_warning,
        });
    }

    let fname_owned = filename.to_string();
    let bytes_owned = bytes.to_vec();
    let doc = tokio::task::spawn_blocking(move || {
        extract_document_bytes(&fname_owned, &bytes_owned, max_chars)
    })
    .await
    .map_err(|e| DocsError::Parse(format!("Document extraction task failed: {e}")))??;
    Ok(ParsedDocumentOutput {
        document: doc,
        content_list: None,
        pdf_inspection: None,
        fallback_warning,
    })
}

fn truncate_to_chars(s: &str, max_chars: usize) -> (String, bool) {
    for (count, (idx, _)) in s.char_indices().enumerate() {
        if count == max_chars {
            return (s[..idx].to_string(), true);
        }
    }
    (s.to_string(), false)
}

/// 1. MinerU Cloud API v4 batch upload + poll + ZIP Markdown/content_list extraction.
pub async fn parse_with_mineru_cloud(
    client: &reqwest::Client,
    cfg: &MinerUConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, String> {
    let base = cfg.api_base_url.trim().trim_end_matches('/');
    if base.is_empty() || cfg.api_token.trim().is_empty() {
        return Err("MinerU cloud base URL or API token is missing.".to_string());
    }
    let data_id = format!("dt_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let batch_url = format!("{base}/api/v4/file-urls/batch");
    let mut req_body = json!({
        "enable_formula": cfg.enable_formula,
        "enable_table": cfg.enable_table,
        "model_version": cfg.model_version,
        "files": [{
            "name": filename,
            "is_ocr": cfg.is_ocr,
            "data_id": data_id,
        }]
    });
    if !cfg.language.trim().is_empty() && cfg.language != "auto" {
        req_body["language"] = json!(cfg.language);
    }

    let init_resp = client
        .post(&batch_url)
        .bearer_auth(cfg.api_token.trim())
        .timeout(Duration::from_secs(30))
        .json(&req_body)
        .send()
        .await
        .map_err(|e| format!("MinerU batch init request failed: {e}"))?;
    if !init_resp.status().is_success() {
        let st = init_resp.status();
        let body = init_resp.text().await.unwrap_or_default();
        return Err(format!(
            "MinerU batch init HTTP {st}: {}",
            body.chars().take(300).collect::<String>()
        ));
    }
    let init_json: Value = init_resp
        .json()
        .await
        .map_err(|e| format!("MinerU batch init JSON parse error: {e}"))?;
    let batch_id = init_json
        .pointer("/data/batch_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("MinerU response missing data.batch_id: {init_json}"))?
        .to_string();
    let upload_url = init_json
        .pointer("/data/file_urls/0")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("MinerU response missing data.file_urls[0]: {init_json}"))?
        .to_string();

    // Upload raw file bytes to pre-signed URL
    let put_resp = client
        .put(&upload_url)
        .timeout(Duration::from_secs(120))
        .body(bytes.to_vec())
        .send()
        .await
        .map_err(|e| format!("MinerU file PUT failed: {e}"))?;
    if !put_resp.status().is_success() {
        return Err(format!(
            "MinerU file PUT returned HTTP {}",
            put_resp.status()
        ));
    }

    // Poll extract-results until done/failed
    let poll_url = format!("{base}/api/v4/extract-results/batch/{batch_id}");
    let mut full_zip_url: Option<String> = None;
    let max_polls = cfg.max_poll_attempts.max(1);
    let interval = Duration::from_millis(cfg.poll_interval_ms.max(10));

    for attempt in 0..max_polls {
        let poll_resp = client
            .get(&poll_url)
            .bearer_auth(cfg.api_token.trim())
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .map_err(|e| format!("MinerU poll failed: {e}"))?;
        if !poll_resp.status().is_success() {
            return Err(format!("MinerU poll HTTP {}", poll_resp.status()));
        }
        let poll_json: Value = poll_resp
            .json()
            .await
            .map_err(|e| format!("MinerU poll JSON error: {e}"))?;
        if let Some(item) = poll_json
            .pointer("/data/extract_result/0")
            .or_else(|| poll_json.pointer("/data/extract_results/0"))
        {
            let state = item
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            if state == "done" || state == "completed" {
                full_zip_url = item
                    .get("full_zip_url")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                break;
            }
            if state == "failed" || state == "error" {
                let err_msg = item
                    .get("err_msg")
                    .and_then(Value::as_str)
                    .unwrap_or("MinerU task failed");
                return Err(format!("MinerU extraction failed: {err_msg}"));
            }
        }
        if attempt + 1 < max_polls {
            tokio::time::sleep(interval).await;
        }
    }

    let zip_url = full_zip_url
        .ok_or_else(|| "MinerU extraction timed out waiting for full_zip_url.".to_string())?;
    let zip_resp = client
        .get(&zip_url)
        .timeout(Duration::from_secs(120))
        .send()
        .await
        .map_err(|e| format!("MinerU result ZIP download failed: {e}"))?;
    if !zip_resp.status().is_success() {
        return Err(format!("MinerU ZIP download HTTP {}", zip_resp.status()));
    }
    let zip_bytes = zip_resp
        .bytes()
        .await
        .map_err(|e| format!("MinerU ZIP read failed: {e}"))?;

    let (md_text, content_list) = extract_mineru_zip(&zip_bytes)?;
    let (text, truncated) = truncate_to_chars(&md_text, max_chars);
    Ok(ParsedDocumentOutput {
        document: ExtractedDocument {
            format: file_ext_lower(filename),
            title: Path::new(filename)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(filename)
                .to_string(),
            text: text.clone(),
            pages: vec![text],
            outline: Vec::new(),
            truncated,
            engine: "mineru-cloud-v4".to_string(),
        },
        content_list,
        pdf_inspection: None,
        fallback_warning: None,
    })
}

fn extract_mineru_zip(zip_bytes: &[u8]) -> Result<(String, Option<Value>), String> {
    let mut archive = ZipArchive::new(Cursor::new(zip_bytes))
        .map_err(|e| format!("Invalid MinerU ZIP archive: {e}"))?;
    let mut best_md = String::new();
    let mut content_list: Option<Value> = None;

    for i in 0..archive.len() {
        let Ok(mut file) = archive.by_index(i) else {
            continue;
        };
        if file.is_dir() {
            continue;
        }
        let name_lower = file.name().to_ascii_lowercase();
        if name_lower.ends_with(".md") {
            let mut buf = String::new();
            if file.read_to_string(&mut buf).is_ok() && buf.len() > best_md.len() {
                best_md = buf;
            }
        } else if name_lower.ends_with("content_list.json") {
            let mut buf = String::new();
            if file.read_to_string(&mut buf).is_ok()
                && let Ok(parsed) = serde_json::from_str::<Value>(&buf)
            {
                content_list = Some(parsed);
            }
        }
    }
    if best_md.trim().is_empty() {
        return Err("MinerU result ZIP did not contain a non-empty .md file.".to_string());
    }
    Ok((best_md, content_list))
}

/// 1b. MinerU Local CLI execution (`mineru -p <in> -o <out>`).
pub async fn parse_with_mineru_local_cli(
    cfg: &MinerUConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, String> {
    let bin = if !cfg.local_cli_path.trim().is_empty() {
        cfg.local_cli_path.trim().to_string()
    } else {
        "mineru".to_string()
    };
    let tmp_root =
        std::env::temp_dir().join(format!("deeptutor_mineru_{}", Uuid::new_v4().simple()));
    let in_dir = tmp_root.join("in");
    let out_dir = tmp_root.join("out");
    fs::create_dir_all(&in_dir).map_err(|e| e.to_string())?;
    fs::create_dir_all(&out_dir).map_err(|e| e.to_string())?;

    let safe_name = Path::new(filename)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("document.pdf");
    let in_file = in_dir.join(safe_name);
    fs::write(&in_file, bytes).map_err(|e| e.to_string())?;

    let output = Command::new(&bin)
        .arg("-p")
        .arg(&in_file)
        .arg("-o")
        .arg(&out_dir)
        .output()
        .await
        .map_err(|e| format!("Failed to spawn MinerU CLI '{bin}': {e}"))?;

    if !output.status.success() {
        let _ = fs::remove_dir_all(&tmp_root);
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "MinerU CLI exited with {}: {}",
            output.status,
            stderr.chars().take(300).collect::<String>()
        ));
    }

    let mut best_md = String::new();
    let mut content_list: Option<Value> = None;
    let mut stack = vec![out_dir.clone()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for ent in entries.flatten() {
            let p = ent.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let lower = p
                .file_name()
                .map(|s| s.to_string_lossy().to_ascii_lowercase())
                .unwrap_or_default();
            if lower.ends_with(".md")
                && let Ok(txt) = fs::read_to_string(&p)
                && txt.len() > best_md.len()
            {
                best_md = txt;
            } else if lower.ends_with("content_list.json")
                && let Ok(txt) = fs::read_to_string(&p)
                && let Ok(val) = serde_json::from_str::<Value>(&txt)
            {
                content_list = Some(val);
            }
        }
    }
    let _ = fs::remove_dir_all(&tmp_root);

    if best_md.trim().is_empty() {
        return Err("MinerU CLI finished but produced no Markdown output.".to_string());
    }
    let (text, truncated) = truncate_to_chars(&best_md, max_chars);
    Ok(ParsedDocumentOutput {
        document: ExtractedDocument {
            format: file_ext_lower(filename),
            title: Path::new(filename)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(filename)
                .to_string(),
            text: text.clone(),
            pages: vec![text],
            outline: Vec::new(),
            truncated,
            engine: "mineru-local-cli".to_string(),
        },
        content_list,
        pdf_inspection: None,
        fallback_warning: None,
    })
}

/// 2. Docling Serve HTTP conversion (`POST {base}/v1/convert/file`).
pub async fn parse_with_docling_serve(
    client: &reqwest::Client,
    cfg: &DoclingConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, String> {
    let base = cfg.api_base_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("Docling Serve api_base_url is empty.".to_string());
    }
    let url = format!("{base}/v1/convert/file");
    let part = Part::bytes(bytes.to_vec())
        .file_name(filename.to_string())
        .mime_str("application/octet-stream")
        .map_err(|e| e.to_string())?;
    let form = Form::new()
        .part("files", part)
        .text("to_formats", "md")
        .text("do_ocr", if cfg.do_ocr { "true" } else { "false" })
        .text(
            "do_table_structure",
            if cfg.do_table_structure {
                "true"
            } else {
                "false"
            },
        );
    let mut req = client
        .post(&url)
        .timeout(Duration::from_secs(120))
        .multipart(form);
    if !cfg.api_token.trim().is_empty() {
        req = req.header("X-Api-Key", cfg.api_token.trim());
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("Docling Serve request failed: {e}"))?;
    if !resp.status().is_success() {
        let st = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(format!(
            "Docling Serve HTTP {st}: {}",
            body.chars().take(300).collect::<String>()
        ));
    }
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Docling Serve JSON decode error: {e}"))?;
    let md = val
        .pointer("/document/md_content")
        .or_else(|| val.pointer("/documents/0/md_content"))
        .or_else(|| val.get("md_content"))
        .or_else(|| val.get("markdown"))
        .or_else(|| val.get("text"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if md.is_empty() {
        return Err("Docling Serve returned empty Markdown content.".to_string());
    }
    let (text, truncated) = truncate_to_chars(md, max_chars);
    Ok(ParsedDocumentOutput {
        document: ExtractedDocument {
            format: file_ext_lower(filename),
            title: Path::new(filename)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(filename)
                .to_string(),
            text: text.clone(),
            pages: vec![text],
            outline: Vec::new(),
            truncated,
            engine: "docling-serve-http".to_string(),
        },
        content_list: None,
        pdf_inspection: None,
        fallback_warning: None,
    })
}

/// 3. Apache Tika HTTP extraction (`PUT {server_url}/tika`).
pub async fn parse_with_tika(
    client: &reqwest::Client,
    cfg: &TikaConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, String> {
    let base = cfg.server_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("Apache Tika server_url is empty.".to_string());
    }
    let url = format!("{base}/tika");
    let resp = client
        .put(&url)
        .header("Accept", "text/plain; charset=utf-8")
        .timeout(Duration::from_secs(60))
        .body(bytes.to_vec())
        .send()
        .await
        .map_err(|e| format!("Apache Tika request failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("Apache Tika HTTP {}", resp.status()));
    }
    let raw = resp
        .text()
        .await
        .map_err(|e| format!("Apache Tika read failed: {e}"))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Apache Tika returned empty text.".to_string());
    }
    let (text, truncated) = truncate_to_chars(trimmed, max_chars);
    Ok(ParsedDocumentOutput {
        document: ExtractedDocument {
            format: file_ext_lower(filename),
            title: Path::new(filename)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(filename)
                .to_string(),
            text: text.clone(),
            pages: vec![text],
            outline: Vec::new(),
            truncated,
            engine: "apache-tika-http".to_string(),
        },
        content_list: None,
        pdf_inspection: None,
        fallback_warning: None,
    })
}

/// 4. Xberg / Kreuzberg (`POST /extract`) or generic `POST /parse` HTTP bridge.
pub async fn parse_with_xberg_or_http(
    client: &reqwest::Client,
    cfg: &ExternalHttpParserConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, String> {
    let base = cfg.base_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("External parser base_url is empty.".to_string());
    }
    let part = Part::bytes(bytes.to_vec())
        .file_name(filename.to_string())
        .mime_str("application/octet-stream")
        .map_err(|e| e.to_string())?;
    let form = Form::new().part("files", part);
    let url = if base.ends_with("/extract") || base.ends_with("/parse") {
        base.to_string()
    } else {
        format!("{base}/extract")
    };
    let mut req = client
        .post(&url)
        .timeout(Duration::from_secs(120))
        .multipart(form);
    if !cfg.api_key.trim().is_empty() {
        req = req.bearer_auth(cfg.api_key.trim());
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("External Xberg/HTTP parser failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("External parser HTTP {}", resp.status()));
    }
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("External parser JSON error: {e}"))?;
    let content = val
        .get("content")
        .or_else(|| val.get("markdown"))
        .or_else(|| val.get("text"))
        .or_else(|| val.pointer("/0/content"))
        .or_else(|| val.pointer("/results/0/content"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if content.is_empty() {
        return Err("External parser returned empty content.".to_string());
    }
    let (text, truncated) = truncate_to_chars(content, max_chars);
    Ok(ParsedDocumentOutput {
        document: ExtractedDocument {
            format: file_ext_lower(filename),
            title: Path::new(filename)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(filename)
                .to_string(),
            text: text.clone(),
            pages: vec![text],
            outline: Vec::new(),
            truncated,
            engine: "xberg-external-http".to_string(),
        },
        content_list: None,
        pdf_inspection: None,
        fallback_warning: None,
    })
}

/// 5. VLM Multimodal Page-to-Markdown transcription (online OpenAI-compatible Vision API OR offline Ollama).
pub async fn parse_with_vlm_vision(
    client: &reqwest::Client,
    cfg: &VlmParserConfig,
    filename: &str,
    bytes: &[u8],
    max_chars: usize,
) -> Result<ParsedDocumentOutput, String> {
    if cfg.base_url.trim().is_empty() || cfg.model.trim().is_empty() {
        return Err("VLM base_url or model is not configured.".to_string());
    }
    let ext = file_ext_lower(filename);
    let page_images: Vec<(String, Vec<u8>)> = if is_image_ext(&ext) {
        let mime = match ext.as_str() {
            "jpg" | "jpeg" => "image/jpeg",
            "webp" => "image/webp",
            "gif" => "image/gif",
            "bmp" => "image/bmp",
            _ => "image/png",
        };
        vec![(mime.to_string(), bytes.to_vec())]
    } else if ext == "pdf" {
        rasterize_pdf_pages_via_cli(bytes, cfg.max_pages, cfg.dpi).await?
    } else {
        return Err(format!(
            "VLM vision parser only accepts images or PDFs (got .{ext})."
        ));
    };

    if page_images.is_empty() {
        return Err("No images rendered for VLM vision transcription.".to_string());
    }

    let endpoint = {
        let base = cfg.base_url.trim().trim_end_matches('/');
        if base.ends_with("/chat/completions") {
            base.to_string()
        } else {
            format!("{base}/chat/completions")
        }
    };
    let key = if cfg.api_key.trim().is_empty() {
        "sk-no-key-required"
    } else {
        cfg.api_key.trim()
    };

    let mut page_texts = Vec::with_capacity(page_images.len());
    for (idx, (mime, img_bytes)) in page_images.iter().enumerate() {
        let b64 = base64::engine::general_purpose::STANDARD.encode(img_bytes);
        let data_url = format!("data:{mime};base64,{b64}");
        let body = json!({
            "model": cfg.model,
            "temperature": 0.1,
            "messages": [{
                "role": "user",
                "content": [
                    { "type": "text", "text": VLM_TRANSCRIPTION_PROMPT },
                    { "type": "image_url", "image_url": { "url": data_url } }
                ]
            }]
        });
        let resp = client
            .post(&endpoint)
            .bearer_auth(key)
            .timeout(Duration::from_secs(90))
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("VLM transcription failed on page {}: {e}", idx + 1))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let err_body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "VLM returned HTTP {st} on page {}: {}",
                idx + 1,
                err_body.chars().take(240).collect::<String>()
            ));
        }
        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("VLM JSON error on page {}: {e}", idx + 1))?;
        let text = val
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if !text.is_empty() {
            page_texts.push(text);
        }
    }

    if page_texts.is_empty() {
        return Err("VLM returned empty transcription across all pages.".to_string());
    }
    let joined = page_texts.join("\n\n");
    let (text, truncated) = truncate_to_chars(&joined, max_chars);
    Ok(ParsedDocumentOutput {
        document: ExtractedDocument {
            format: ext,
            title: Path::new(filename)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or(filename)
                .to_string(),
            text,
            pages: page_texts,
            outline: Vec::new(),
            truncated,
            engine: format!("vlm-vision/{}", cfg.model),
        },
        content_list: None,
        pdf_inspection: None,
        fallback_warning: None,
    })
}

/// Best-effort local PDF rasterization via host `pdftoppm` or `mutool` for VLM page transcription.
async fn rasterize_pdf_pages_via_cli(
    pdf_bytes: &[u8],
    max_pages: usize,
    dpi: u32,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let tmp_root =
        std::env::temp_dir().join(format!("deeptutor_vlm_pdf_{}", Uuid::new_v4().simple()));
    fs::create_dir_all(&tmp_root).map_err(|e| e.to_string())?;
    let in_pdf = tmp_root.join("input.pdf");
    fs::write(&in_pdf, pdf_bytes).map_err(|e| e.to_string())?;
    let prefix = tmp_root.join("page");

    let rendered = Command::new("pdftoppm")
        .arg("-png")
        .arg("-r")
        .arg(dpi.to_string())
        .arg("-l")
        .arg(max_pages.max(1).to_string())
        .arg(&in_pdf)
        .arg(&prefix)
        .output()
        .await;

    let ok = match rendered {
        Ok(out) if out.status.success() => true,
        _ => Command::new("mutool")
            .arg("draw")
            .arg("-r")
            .arg(dpi.to_string())
            .arg("-o")
            .arg(tmp_root.join("page-%04d.png"))
            .arg(&in_pdf)
            .arg(format!("1-{}", max_pages.max(1)))
            .output()
            .await
            .is_ok_and(|out| out.status.success()),
    };

    if !ok {
        let _ = fs::remove_dir_all(&tmp_root);
        return Err(
            "PDF rasterization for VLM requires `pdftoppm` (Poppler) or `mutool` (MuPDF) on PATH, or use MinerU/Docling/Xberg."
                .to_string(),
        );
    }

    let mut png_paths: Vec<PathBuf> = fs::read_dir(&tmp_root)
        .map_err(|e| e.to_string())?
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.extension()
                .and_then(|s| s.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("png"))
        })
        .collect();
    png_paths.sort();
    png_paths.truncate(max_pages.max(1));

    let mut images = Vec::with_capacity(png_paths.len());
    for p in png_paths {
        if let Ok(buf) = fs::read(&p) {
            images.push(("image/png".to_string(), buf));
        }
    }
    let _ = fs::remove_dir_all(&tmp_root);
    Ok(images)
}

/// Convenience helper: parse raw bytes and persist parsed cache into `<kb_dir>/parsed/` when using
/// an upgraded external/VLM parser (or whenever parsed Markdown differs from built-in extraction).
pub async fn parse_and_cache_kb_file(
    client: &reqwest::Client,
    cfg: &DocumentParsingConfig,
    kb_dir: &Path,
    raw_rel_path: &str,
    raw_bytes: &[u8],
) -> Result<ParsedCacheMeta, DocsError> {
    let filename = Path::new(raw_rel_path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(raw_rel_path);
    let parsed =
        parse_document_with_config(client, cfg, filename, raw_bytes, KB_MAX_EXTRACTED_CHARS)
            .await?;
    save_parsed_cache(kb_dir, raw_rel_path, raw_bytes, &parsed)
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::Router;
    use axum::body::Bytes;
    use axum::routing::{get, post, put};
    use tokio::net::TcpListener;
    use zip::write::SimpleFileOptions;

    use super::*;

    fn build_mock_mineru_zip() -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default();
            writer.start_file("book/full.md", opts).unwrap();
            writer
                .write_all(
                    "# 傅里叶变换\n\n连续傅里叶变换定义：\n\n$$F(\\omega) = \\int_{-\\infty}^{\\infty} f(t) e^{-i\\omega t}\\,dt$$\n\n| 性质 | 公式 |\n| --- | --- |\n| 线性 | $a f + b g$ |\n"
                        .as_bytes(),
                )
                .unwrap();
            writer
                .start_file("book/full_content_list.json", opts)
                .unwrap();
            writer
                .write_all(br#"[{"type":"equation","text":"F(\\omega) = \\int f(t) e^{-i\\omega t} dt","page_idx":0}]"#)
                .unwrap();
            writer.finish().unwrap();
        }
        buf.into_inner()
    }

    #[tokio::test]
    async fn executes_mineru_cloud_v4_docling_tika_xberg_and_vlm_pipelines() {
        let uploaded = Arc::new(AtomicBool::new(false));
        let uploaded_put = uploaded.clone();
        let zip_bytes = Arc::new(build_mock_mineru_zip());
        let zip_dl = zip_bytes.clone();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_for_init = base.clone();
        let base_for_poll = base.clone();

        let app = Router::new()
            .route(
                "/api/v4/file-urls/batch",
                post(move || {
                    let u = format!("{base_for_init}/presigned-upload");
                    async move {
                        axum::Json(json!({
                            "code": 0,
                            "data": { "batch_id": "b_123", "file_urls": [u] }
                        }))
                    }
                }),
            )
            .route(
                "/presigned-upload",
                put(move |_body: Bytes| {
                    let flag = uploaded_put.clone();
                    async move {
                        flag.store(true, Ordering::SeqCst);
                        "ok"
                    }
                }),
            )
            .route(
                "/api/v4/extract-results/batch/b_123",
                get(move || {
                    let z = format!("{base_for_poll}/result.zip");
                    async move {
                        axum::Json(json!({
                            "code": 0,
                            "data": {
                                "extract_result": [{
                                    "state": "done",
                                    "full_zip_url": z
                                }]
                            }
                        }))
                    }
                }),
            )
            .route(
                "/result.zip",
                get(move || {
                    let data = zip_dl.clone();
                    async move { data.as_ref().clone() }
                }),
            )
            .route(
                "/v1/convert/file",
                post(|| async {
                    axum::Json(json!({
                        "document": {
                            "md_content": "# Docling Output\n\n$$E = mc^2$$"
                        }
                    }))
                }),
            )
            .route("/tika", put(|| async { "Tika extracted physics textbook" }))
            .route(
                "/extract",
                post(|| async {
                    axum::Json(json!({
                        "content": "# Xberg Output\n\n拉格朗日中值定理 $$f'(\\xi) = \\frac{f(b)-f(a)}{b-a}$$"
                    }))
                }),
            )
            .route(
                "/v1/chat/completions",
                post(|| async {
                    axum::Json(json!({
                        "choices": [{
                            "message": {
                                "content": "# VLM 扫描教材\n\n$$\\nabla \\cdot \\mathbf{E} = \\frac{\\rho}{\\varepsilon_0}$$"
                            }
                        }]
                    }))
                }),
            );

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let kb_dir = tempfile::tempdir().unwrap();

        // 1. MinerU Cloud v4 end-to-end + parsed cache
        let mut mineru_cfg = DocumentParsingConfig {
            engine: "mineru".to_string(),
            ..Default::default()
        };
        mineru_cfg.mineru.api_base_url = base.clone();
        mineru_cfg.mineru.api_token = "tok-test".to_string();
        mineru_cfg.mineru.poll_interval_ms = 10;

        let raw_pdf = b"%PDF-1.4 fake textbook bytes";
        let meta =
            parse_and_cache_kb_file(&client, &mineru_cfg, kb_dir.path(), "textbook.pdf", raw_pdf)
                .await
                .unwrap();
        assert!(uploaded.load(Ordering::SeqCst));
        assert_eq!(meta.engine, "mineru-cloud-v4");
        assert!(meta.formula_blocks >= 1);
        assert!(meta.table_lines >= 2);
        let (cached_md, _) =
            load_valid_parsed_markdown(kb_dir.path(), "textbook.pdf", raw_pdf).unwrap();
        assert!(cached_md.contains("傅里叶变换"));
        assert!(cached_md.contains("$$F(\\omega)"));
        assert!(
            kb_dir
                .path()
                .join("content_list/textbook_content_list.json")
                .is_file()
        );

        // 2. Docling Serve
        let mut docling_cfg = DocumentParsingConfig {
            engine: "docling".to_string(),
            ..Default::default()
        };
        docling_cfg.docling.api_base_url = base.clone();
        let docling_out =
            parse_document_with_config(&client, &docling_cfg, "paper.pdf", raw_pdf, 50_000)
                .await
                .unwrap();
        assert_eq!(docling_out.document.engine, "docling-serve-http");
        assert!(docling_out.document.text.contains("$$E = mc^2$$"));

        // 3. Apache Tika
        let mut tika_cfg = DocumentParsingConfig {
            engine: "tika".to_string(),
            ..Default::default()
        };
        tika_cfg.tika.server_url = base.clone();
        let tika_out = parse_document_with_config(&client, &tika_cfg, "notes.pdf", raw_pdf, 50_000)
            .await
            .unwrap();
        assert_eq!(tika_out.document.engine, "apache-tika-http");
        assert!(tika_out.document.text.contains("Tika extracted"));

        // 4. Xberg / External HTTP
        let xberg_cfg = DocumentParsingConfig {
            engine: "xberg".to_string(),
            external_http: Some(ExternalHttpParserConfig {
                base_url: base.clone(),
                api_key: String::new(),
            }),
            ..Default::default()
        };
        let xberg_out =
            parse_document_with_config(&client, &xberg_cfg, "calc.pdf", raw_pdf, 50_000)
                .await
                .unwrap();
        assert_eq!(xberg_out.document.engine, "xberg-external-http");
        assert!(xberg_out.document.text.contains("拉格朗日中值定理"));

        // 5. VLM Multimodal Image-to-Markdown (Chinese + LaTeX)
        let vlm_cfg = DocumentParsingConfig {
            engine: "vlm".to_string(),
            vlm: Some(VlmParserConfig {
                base_url: format!("{base}/v1"),
                api_key: "sk-test".to_string(),
                model: "qwen2.5-vl".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let vlm_out = parse_document_with_config(
            &client,
            &vlm_cfg,
            "page1.png",
            b"\x89PNG\r\n\x1a\n",
            50_000,
        )
        .await
        .unwrap();
        assert_eq!(vlm_out.document.engine, "vlm-vision/qwen2.5-vl");
        assert!(vlm_out.document.text.contains("\\nabla \\cdot \\mathbf{E}"));
    }
}
