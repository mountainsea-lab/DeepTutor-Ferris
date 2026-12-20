//! Real GitHub Sources discovery, resource size guardrails, selective/batched import,
//! incremental SHA deduplication, and Knowledge Base parsing/indexing integration.
//!
//! Routes backed by this module:
//! - `POST /api/knowledge-bases/{kb_name}/github-source`
//! - `GET /api/knowledge-bases/{kb_name}/github-sources`
//! - `DELETE /api/knowledge-bases/{kb_name}/github-source/{source_id}`
//! - `POST /api/knowledge-bases/{kb_name}/github-source/preview`
//! - `POST /api/knowledge-bases/{kb_name}/github-source/{source_id}/import-batch`
//! - `POST /api/knowledge-bases/{kb_name}/sync-github`

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::kb_routes::{
    LARGE_UPLOAD_BG_THRESHOLD_BYTES, run_kb_parse_and_sync, write_kb_indexing_progress,
};

pub const DEFAULT_GITHUB_API_BASE: &str = "https://api.github.com";
pub const DEFAULT_GITHUB_RAW_BASE: &str = "https://raw.githubusercontent.com";

/// Single-file warning / auto-batch skip threshold (50 MiB).
pub const DEFAULT_MAX_SINGLE_FILE_BYTES: u64 = 50 * 1024 * 1024;
/// Hard per-file safety ceiling matching KB upload policy (200 MiB).
pub const HARD_MAX_SINGLE_FILE_BYTES: u64 = 200 * 1024 * 1024;
/// Default safe total bytes per sync/import batch (150 MiB).
pub const DEFAULT_MAX_BATCH_BYTES: u64 = 150 * 1024 * 1024;
/// Default safe file count per sync/import batch.
pub const DEFAULT_MAX_BATCH_FILES: usize = 20;
/// Maximum recursive Contents API directory fetches when Git Trees is truncated.
const MAX_CONTENTS_API_DIRS: usize = 40;
/// Default maximum file entries returned in preview responses.
const DEFAULT_PREVIEW_FILE_LIMIT: usize = 500;
/// Maximum suggested batches serialized in preview responses.
const MAX_SUGGESTED_BATCHES: usize = 20;

const GITHUB_USER_AGENT: &str = "DeepTutor-Ferris/0.1";

#[derive(Debug, Clone)]
pub struct GithubEndpoints {
    pub api_base: String,
    pub raw_base: String,
    pub token: Option<String>,
}

impl GithubEndpoints {
    pub fn from_env() -> Self {
        let api_base = std::env::var("DEEPTUTOR_GITHUB_API_BASE")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_GITHUB_API_BASE.to_string());
        let raw_base = std::env::var("DEEPTUTOR_GITHUB_RAW_BASE")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_GITHUB_RAW_BASE.to_string());
        let token = std::env::var("GITHUB_TOKEN")
            .or_else(|_| std::env::var("GH_TOKEN"))
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            api_base,
            raw_base,
            token,
        }
    }

    pub fn with_bases(
        api_base: impl Into<String>,
        raw_base: impl Into<String>,
        token: Option<String>,
    ) -> Self {
        Self {
            api_base: api_base.into().trim_end_matches('/').to_string(),
            raw_base: raw_base.into().trim_end_matches('/').to_string(),
            token,
        }
    }

    fn is_loopback(&self) -> bool {
        is_loopback_url(&self.api_base) && is_loopback_url(&self.raw_base)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct GithubGuardrails {
    pub max_single_file_bytes: u64,
    pub max_batch_bytes: u64,
    pub max_batch_files: usize,
}

impl Default for GithubGuardrails {
    fn default() -> Self {
        Self {
            max_single_file_bytes: DEFAULT_MAX_SINGLE_FILE_BYTES,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
            max_batch_files: DEFAULT_MAX_BATCH_FILES,
        }
    }
}

impl GithubGuardrails {
    fn sanitized(self) -> Self {
        Self {
            max_single_file_bytes: self
                .max_single_file_bytes
                .clamp(1024, HARD_MAX_SINGLE_FILE_BYTES),
            max_batch_bytes: self
                .max_batch_bytes
                .clamp(1024, HARD_MAX_SINGLE_FILE_BYTES * 4),
            max_batch_files: self.max_batch_files.clamp(1, 500),
        }
    }

    fn from_source_with_overrides(
        source: Option<&Value>,
        max_single_file_bytes: Option<u64>,
        max_batch_bytes: Option<u64>,
        max_batch_files: Option<usize>,
    ) -> Self {
        let def = Self::default();
        let src_single = source
            .and_then(|s| s.get("max_single_file_bytes"))
            .and_then(Value::as_u64);
        let src_batch_bytes = source
            .and_then(|s| s.get("max_batch_bytes"))
            .and_then(Value::as_u64);
        let src_batch_files = source
            .and_then(|s| s.get("max_batch_files"))
            .and_then(Value::as_u64)
            .and_then(|v| usize::try_from(v).ok());
        Self {
            max_single_file_bytes: max_single_file_bytes
                .or(src_single)
                .unwrap_or(def.max_single_file_bytes),
            max_batch_bytes: max_batch_bytes
                .or(src_batch_bytes)
                .unwrap_or(def.max_batch_bytes),
            max_batch_files: max_batch_files
                .or(src_batch_files)
                .unwrap_or(def.max_batch_files),
        }
        .sanitized()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedGithubRepo {
    pub repo: String,
    pub inferred_branch: Option<String>,
    pub inferred_path: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AddGithubSourcePayload {
    #[serde(alias = "repo_url")]
    pub repo: String,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub path: String,
    #[serde(default = "default_md_glob")]
    pub glob: String,
    #[serde(default)]
    pub max_single_file_bytes: Option<u64>,
    #[serde(default)]
    pub max_batch_bytes: Option<u64>,
    #[serde(default)]
    pub max_batch_files: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
pub struct PreviewGithubSourcePayload {
    #[serde(default)]
    pub source_id: Option<String>,
    #[serde(default, alias = "repo_url")]
    pub repo: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub glob: Option<String>,
    #[serde(default)]
    pub max_single_file_bytes: Option<u64>,
    #[serde(default)]
    pub max_batch_bytes: Option<u64>,
    #[serde(default)]
    pub max_batch_files: Option<usize>,
    #[serde(default)]
    pub file_limit: Option<usize>,
    #[serde(default)]
    pub dir_depth: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
pub struct ImportGithubBatchPayload {
    #[serde(default)]
    pub selected_paths: Vec<String>,
    #[serde(default)]
    pub path_prefix: Option<String>,
    #[serde(default)]
    pub batch_offset: usize,
    #[serde(default)]
    pub batch_limit: Option<usize>,
    #[serde(default)]
    pub max_batch_bytes: Option<u64>,
    #[serde(default)]
    pub max_single_file_bytes: Option<u64>,
    #[serde(default)]
    pub allow_oversized: bool,
    #[serde(default)]
    pub force: bool,
    #[serde(default = "default_true")]
    pub reindex: bool,
}

#[derive(Debug, Deserialize, Default)]
pub struct SyncGithubSourcesPayload {
    #[serde(default)]
    pub source_id: Option<String>,
    #[serde(default)]
    pub selected_paths: Vec<String>,
    #[serde(default)]
    pub path_prefix: Option<String>,
    #[serde(default)]
    pub batch_offset: usize,
    #[serde(default)]
    pub batch_limit: Option<usize>,
    #[serde(default)]
    pub max_batch_bytes: Option<u64>,
    #[serde(default)]
    pub max_single_file_bytes: Option<u64>,
    #[serde(default)]
    pub allow_oversized: bool,
    #[serde(default)]
    pub auto_batch: bool,
    #[serde(default)]
    pub force: bool,
    #[serde(default = "default_true")]
    pub reindex: bool,
}

#[derive(Debug, Clone)]
struct DiscoveredFile {
    path: String,
    size: u64,
    sha: String,
    download_url: Option<String>,
}

#[derive(Debug, Clone)]
struct DiscoveryResult {
    branch: String,
    tree_sha: String,
    truncated: bool,
    files: Vec<DiscoveredFile>,
    warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
struct DirSummaryItem {
    path: String,
    file_count: usize,
    pending_count: usize,
    total_bytes: u64,
    total_size_human: String,
    pending_bytes: u64,
    pending_size_human: String,
}

#[derive(Debug, Clone, Serialize)]
struct BatchPlanItem {
    batch_index: usize,
    file_count: usize,
    total_bytes: u64,
    total_size_human: String,
    paths_preview: Vec<String>,
}

#[derive(Debug, Clone)]
struct GithubApiError {
    status: StatusCode,
    message: String,
}

impl GithubApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

fn default_md_glob() -> String {
    "*.md".to_string()
}

fn default_true() -> bool {
    true
}

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn safe_kb_name(raw: &str) -> Result<String, (StatusCode, String)> {
    let s = raw.trim();
    if s.is_empty()
        || s == "."
        || s == ".."
        || s.contains('/')
        || s.contains('\\')
        || s.contains('\0')
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Invalid knowledge base name".to_string(),
        ));
    }
    Ok(s.to_string())
}

fn safe_rel_path(raw: &str) -> Option<PathBuf> {
    let norm = raw.trim().replace('\\', "/");
    let trimmed = norm.trim_start_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg.to_string_lossy();
                if s.contains('\0') {
                    return None;
                }
                out.push(seg);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    (!out.as_os_str().is_empty()).then_some(out)
}

fn load_github_sources(kb_dir: &Path) -> Vec<Value> {
    fs::read_to_string(kb_dir.join("github_sources.json"))
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

fn save_github_sources(kb_dir: &Path, sources: &[Value]) -> Result<(), String> {
    let path = kb_dir.join("github_sources.json");
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let text =
        serde_json::to_string_pretty(&Value::Array(sources.to_vec())).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

pub fn format_bytes_human(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.1} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

fn is_loopback_url(url: &str) -> bool {
    let lower = url.trim().to_ascii_lowercase();
    let rest = lower
        .strip_prefix("http://")
        .or_else(|| lower.strip_prefix("https://"))
        .unwrap_or(&lower);
    let host = rest.split('/').next().unwrap_or("");
    let host_no_port = if host.starts_with('[') {
        host.split(']').next().unwrap_or("").trim_start_matches('[')
    } else {
        host.split(':').next().unwrap_or("")
    };
    matches!(host_no_port, "127.0.0.1" | "localhost" | "::1")
}

/// Percent-encode a single URL path segment (RFC 3986 unreserved characters pass through).
pub fn percent_encode_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for byte in seg.as_bytes() {
        match *byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            other => {
                out.push('%');
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push(HEX[(other >> 4) as usize] as char);
                out.push(HEX[(other & 0x0F) as usize] as char);
            }
        }
    }
    out
}

/// Percent-encode each segment of a POSIX path while preserving `/` separators.
pub fn encode_github_path_segments(path: &str) -> String {
    path.split('/')
        .filter(|seg| !seg.is_empty())
        .map(percent_encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_utf8(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn is_valid_github_ident(seg: &str) -> bool {
    !seg.is_empty()
        && seg != "."
        && seg != ".."
        && seg.len() <= 100
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Normalize user-supplied GitHub repository references into `"owner/repo"`.
///
/// Accepts:
/// - `TapXWorld/ChinaTextbook`
/// - `https://github.com/TapXWorld/ChinaTextbook.git`
/// - `https://github.com/TapXWorld/ChinaTextbook/tree/master/%E9%AB%98%E4%B8%AD/%E8%8B%B1%E8%AF%AD`
/// - `git@github.com:TapXWorld/ChinaTextbook.git`
pub fn parse_github_repo_input(raw: &str) -> Result<ParsedGithubRepo, String> {
    let mut s = raw.trim();
    if s.is_empty() {
        return Err("GitHub repo must not be empty (expected 'owner/repo')".to_string());
    }
    if let Some(rest) = s.strip_prefix("git@github.com:") {
        s = rest;
    } else if let Some(rest) = s
        .strip_prefix("https://github.com/")
        .or_else(|| s.strip_prefix("http://github.com/"))
        .or_else(|| s.strip_prefix("https://www.github.com/"))
        .or_else(|| s.strip_prefix("http://www.github.com/"))
        .or_else(|| s.strip_prefix("github.com/"))
        .or_else(|| s.strip_prefix("www.github.com/"))
    {
        s = rest;
    } else if s.contains("://") {
        return Err(format!(
            "Unsupported repository URL '{raw}'. Expected 'owner/repo' or a https://github.com/owner/repo URL."
        ));
    }

    let s = s.split(['?', '#']).next().unwrap_or("").trim_matches('/');
    let parts: Vec<&str> = s.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() < 2 {
        return Err(format!(
            "Invalid GitHub repo '{raw}'. Expected 'owner/repo' (e.g. 'TapXWorld/ChinaTextbook')."
        ));
    }
    let owner = parts[0];
    let repo_name = parts[1].strip_suffix(".git").unwrap_or(parts[1]);
    if !is_valid_github_ident(owner) || !is_valid_github_ident(repo_name) {
        return Err(format!(
            "Invalid GitHub owner/repo '{owner}/{repo_name}'. Only ASCII letters, digits, '.', '-', '_' are allowed."
        ));
    }

    let mut inferred_branch = None;
    let mut inferred_path = None;
    if parts.len() >= 4 && matches!(parts[2], "tree" | "blob") {
        let br = percent_decode_utf8(parts[3]);
        if !br.trim().is_empty() {
            inferred_branch = Some(br);
        }
        if parts.len() > 4 {
            let decoded_segs: Vec<String> = parts[4..]
                .iter()
                .map(|seg| percent_decode_utf8(seg))
                .filter(|seg| !seg.is_empty())
                .collect();
            if !decoded_segs.is_empty() {
                inferred_path = Some(decoded_segs.join("/"));
            }
        }
    }

    Ok(ParsedGithubRepo {
        repo: format!("{owner}/{repo_name}"),
        inferred_branch,
        inferred_path,
    })
}

fn normalize_path_prefix(raw: &str) -> String {
    raw.trim()
        .replace('\\', "/")
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

fn path_matches_prefix(file_path: &str, prefix: &str) -> bool {
    if prefix.is_empty() {
        return true;
    }
    file_path == prefix
        || (file_path.len() > prefix.len()
            && file_path.starts_with(prefix)
            && file_path.as_bytes()[prefix.len()] == b'/')
}

fn expand_brace_patterns(pattern: &str) -> Vec<String> {
    if let (Some(open), Some(close)) = (pattern.find('{'), pattern.find('}'))
        && open < close
    {
        let prefix = &pattern[..open];
        let body = &pattern[open + 1..close];
        let suffix = &pattern[close + 1..];
        let mut out = Vec::new();
        for opt in body.split(',') {
            let expanded = format!("{prefix}{}{suffix}", opt.trim());
            out.extend(expand_brace_patterns(&expanded));
        }
        return out;
    }
    vec![pattern.to_string()]
}

fn wildcard_match_chars(pat: &[char], text: &[char], allow_slash: bool) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < text.len() {
        if pi < pat.len() && (pat[pi] == '?' || pat[pi] == text[ti]) {
            if pat[pi] == '?' && !allow_slash && text[ti] == '/' {
                if let Some(sp) = star_pi {
                    star_ti += 1;
                    ti = star_ti;
                    pi = sp + 1;
                } else {
                    return false;
                }
            } else {
                pi += 1;
                ti += 1;
            }
        } else if pi < pat.len() && pat[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            if !allow_slash && text[star_ti] == '/' {
                return false;
            }
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == '*' {
        pi += 1;
    }
    pi == pat.len()
}

fn match_path_segments(pat_segs: &[&str], path_segs: &[&str]) -> bool {
    if pat_segs.is_empty() {
        return path_segs.is_empty();
    }
    if pat_segs[0] == "**" {
        if match_path_segments(&pat_segs[1..], path_segs) {
            return true;
        }
        return !path_segs.is_empty() && match_path_segments(pat_segs, &path_segs[1..]);
    }
    if path_segs.is_empty() {
        return false;
    }
    let p_chars: Vec<char> = pat_segs[0].chars().collect();
    let t_chars: Vec<char> = path_segs[0].chars().collect();
    if wildcard_match_chars(&p_chars, &t_chars, false) {
        match_path_segments(&pat_segs[1..], &path_segs[1..])
    } else {
        false
    }
}

/// Match a POSIX repo path against a glob specification (supports `*.pdf`, `**/*.md`,
/// `*.{md,pdf}`, comma/semicolon-separated patterns, and case-insensitive matching).
pub fn glob_matches(file_path: &str, glob_spec: &str) -> bool {
    let norm_path = file_path.trim().replace('\\', "/");
    let lower_path = norm_path.to_lowercase();
    let lower_name = lower_path.rsplit('/').next().unwrap_or(lower_path.as_str());

    let trimmed = glob_spec.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "**/*" || trimmed == "**" {
        return true;
    }

    let mut patterns = Vec::new();
    // Split on top-level commas or semicolons (ignoring commas inside `{a,b}`).
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, ch) in trimmed.char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            ',' | ';' if depth == 0 => {
                let piece = trimmed[start..idx].trim();
                if !piece.is_empty() {
                    patterns.extend(expand_brace_patterns(piece));
                }
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }
    let tail = trimmed[start..].trim();
    if !tail.is_empty() {
        patterns.extend(expand_brace_patterns(tail));
    }

    let path_segs: Vec<&str> = lower_path.split('/').filter(|s| !s.is_empty()).collect();
    for raw_pat in patterns {
        let pat = raw_pat
            .trim()
            .replace('\\', "/")
            .trim_start_matches("./")
            .to_lowercase();
        if pat.is_empty() {
            continue;
        }
        if !pat.contains('/') {
            let p_chars: Vec<char> = pat.chars().collect();
            let n_chars: Vec<char> = lower_name.chars().collect();
            if wildcard_match_chars(&p_chars, &n_chars, false) {
                return true;
            }
        } else {
            let pat_segs: Vec<&str> = pat.split('/').filter(|s| !s.is_empty()).collect();
            if match_path_segments(&pat_segs, &path_segs) {
                return true;
            }
        }
    }
    false
}

fn build_github_client(
    endpoints: &GithubEndpoints,
    timeout_secs: u64,
) -> Result<reqwest::Client, GithubApiError> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(timeout_secs))
        .user_agent(GITHUB_USER_AGENT);
    if endpoints.is_loopback() {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|e| GithubApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

fn apply_github_headers(
    mut req: reqwest::RequestBuilder,
    endpoints: &GithubEndpoints,
    accept_json: bool,
) -> reqwest::RequestBuilder {
    req = req.header("User-Agent", GITHUB_USER_AGENT);
    if accept_json {
        req = req
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28");
    }
    if let Some(tok) = &endpoints.token {
        req = req.header("Authorization", format!("Bearer {tok}"));
    }
    req
}

async fn fetch_default_branch(
    client: &reqwest::Client,
    endpoints: &GithubEndpoints,
    repo: &str,
) -> Option<String> {
    let url = format!("{}/repos/{repo}", endpoints.api_base);
    let resp = apply_github_headers(client.get(&url), endpoints, true)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let val: Value = resp.json().await.ok()?;
    val.get("default_branch")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn map_github_http_error(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    repo: &str,
    branch: &str,
    default_branch_hint: Option<&str>,
    body_snippet: &str,
) -> GithubApiError {
    let remaining = headers
        .get("x-ratelimit-remaining")
        .and_then(|v| v.to_str().ok());
    if status == reqwest::StatusCode::FORBIDDEN && remaining == Some("0") {
        return GithubApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "GitHub API rate limit exceeded (60 req/hr unauthenticated). Set GITHUB_TOKEN environment variable for 5,000 req/hr.",
        );
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return GithubApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "GitHub API rate limit exceeded. Wait a few minutes or configure GITHUB_TOKEN.",
        );
    }
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return GithubApiError::new(
            StatusCode::BAD_GATEWAY,
            "GitHub authentication failed (401). Check your GITHUB_TOKEN.",
        );
    }
    if status == reqwest::StatusCode::NOT_FOUND {
        let hint = default_branch_hint
            .filter(|def| *def != branch)
            .map(|def| format!(" Repository default branch is '{def}' — switch Branch to '{def}'."))
            .unwrap_or_default();
        return GithubApiError::new(
            StatusCode::NOT_FOUND,
            format!("GitHub repository '{repo}' or branch '{branch}' not found (404).{hint}"),
        );
    }
    let detail = if body_snippet.is_empty() {
        format!("GitHub API returned HTTP {}", status.as_u16())
    } else {
        format!(
            "GitHub API returned HTTP {}: {body_snippet}",
            status.as_u16()
        )
    };
    GithubApiError::new(StatusCode::BAD_GATEWAY, detail)
}

async fn discover_via_contents_api(
    client: &reqwest::Client,
    endpoints: &GithubEndpoints,
    repo: &str,
    branch: &str,
    path_prefix: &str,
    glob: &str,
) -> Result<(Vec<DiscoveredFile>, bool, Vec<String>), GithubApiError> {
    let mut files = Vec::new();
    let mut warnings = Vec::new();
    let mut queue = std::collections::VecDeque::new();
    queue.push_back(path_prefix.to_string());
    let mut fetched_dirs = 0usize;
    let mut truncated = false;

    while let Some(dir) = queue.pop_front() {
        if fetched_dirs >= MAX_CONTENTS_API_DIRS {
            truncated = true;
            warnings.push(format!(
                "Stopped directory scan after {MAX_CONTENTS_API_DIRS} subfolders to protect GitHub API rate limit. Narrow 'Path prefix' to a specific subject subfolder."
            ));
            break;
        }
        fetched_dirs += 1;
        let encoded_dir = encode_github_path_segments(&dir);
        let url = if encoded_dir.is_empty() {
            format!(
                "{}/repos/{repo}/contents?ref={}",
                endpoints.api_base,
                percent_encode_segment(branch)
            )
        } else {
            format!(
                "{}/repos/{repo}/contents/{encoded_dir}?ref={}",
                endpoints.api_base,
                percent_encode_segment(branch)
            )
        };
        let resp = apply_github_headers(client.get(&url), endpoints, true)
            .send()
            .await
            .map_err(|e| {
                GithubApiError::new(
                    StatusCode::BAD_GATEWAY,
                    format!("Failed to connect to GitHub Contents API: {e}"),
                )
            })?;
        if !resp.status().is_success() {
            let st = resp.status();
            let hdrs = resp.headers().clone();
            let text = resp.text().await.unwrap_or_default();
            let snippet: String = text.chars().take(200).collect();
            return Err(map_github_http_error(
                st, &hdrs, repo, branch, None, &snippet,
            ));
        }
        let body: Value = resp.json().await.map_err(|e| {
            GithubApiError::new(
                StatusCode::BAD_GATEWAY,
                format!("Invalid JSON from GitHub Contents API: {e}"),
            )
        })?;
        let entries: Vec<Value> = if let Some(arr) = body.as_array() {
            arr.clone()
        } else if body.is_object() {
            vec![body]
        } else {
            Vec::new()
        };
        for item in entries {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            let p = item.get("path").and_then(Value::as_str).unwrap_or("");
            if p.is_empty() || p.starts_with(".git/") {
                continue;
            }
            if kind == "dir" {
                queue.push_back(p.to_string());
            } else if kind == "file" && path_matches_prefix(p, path_prefix) && glob_matches(p, glob)
            {
                files.push(DiscoveredFile {
                    path: p.to_string(),
                    size: item.get("size").and_then(Value::as_u64).unwrap_or(0),
                    sha: item
                        .get("sha")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    download_url: item
                        .get("download_url")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                });
            }
        }
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok((files, truncated, warnings))
}

async fn discover_github_files(
    client: &reqwest::Client,
    endpoints: &GithubEndpoints,
    repo: &str,
    branch: &str,
    allow_default_branch_fallback: bool,
    path_prefix: &str,
    glob: &str,
) -> Result<DiscoveryResult, GithubApiError> {
    let mut active_branch = branch.trim().to_string();
    if active_branch.is_empty() {
        active_branch = "main".to_string();
    }
    let mut warnings = Vec::new();

    let mut tree_url = format!(
        "{}/repos/{repo}/git/trees/{}?recursive=1",
        endpoints.api_base,
        percent_encode_segment(&active_branch)
    );
    let mut resp = apply_github_headers(client.get(&tree_url), endpoints, true)
        .send()
        .await
        .map_err(|e| {
            GithubApiError::new(
                StatusCode::BAD_GATEWAY,
                format!("Failed to reach GitHub API ({}): {e}", endpoints.api_base),
            )
        })?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        let default_branch = fetch_default_branch(client, endpoints, repo).await;
        if allow_default_branch_fallback
            && let Some(ref def_br) = default_branch
            && def_br != &active_branch
        {
            warnings.push(format!(
                "Branch '{active_branch}' not found; automatically switched to repository default branch '{def_br}'."
            ));
            active_branch = def_br.clone();
            tree_url = format!(
                "{}/repos/{repo}/git/trees/{}?recursive=1",
                endpoints.api_base,
                percent_encode_segment(&active_branch)
            );
            resp = apply_github_headers(client.get(&tree_url), endpoints, true)
                .send()
                .await
                .map_err(|e| {
                    GithubApiError::new(
                        StatusCode::BAD_GATEWAY,
                        format!("Failed to reach GitHub API ({}): {e}", endpoints.api_base),
                    )
                })?;
        } else {
            let st = resp.status();
            let hdrs = resp.headers().clone();
            let text = resp.text().await.unwrap_or_default();
            let snippet: String = text.chars().take(200).collect();
            return Err(map_github_http_error(
                st,
                &hdrs,
                repo,
                &active_branch,
                default_branch.as_deref(),
                &snippet,
            ));
        }
    }

    if !resp.status().is_success() {
        let st = resp.status();
        let hdrs = resp.headers().clone();
        let text = resp.text().await.unwrap_or_default();
        let snippet: String = text.chars().take(200).collect();
        return Err(map_github_http_error(
            st,
            &hdrs,
            repo,
            &active_branch,
            None,
            &snippet,
        ));
    }

    let body: Value = resp.json().await.map_err(|e| {
        GithubApiError::new(
            StatusCode::BAD_GATEWAY,
            format!("Invalid JSON from GitHub Trees API: {e}"),
        )
    })?;
    let tree_sha = body
        .get("sha")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let tree_truncated = body
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let norm_prefix = normalize_path_prefix(path_prefix);
    if tree_truncated {
        warnings.push(
            "Repository Git tree was truncated by GitHub (>100k entries); falling back to scoped Contents API scan."
                .to_string(),
        );
        let (files, contents_truncated, mut c_warns) =
            discover_via_contents_api(client, endpoints, repo, &active_branch, &norm_prefix, glob)
                .await?;
        warnings.append(&mut c_warns);
        return Ok(DiscoveryResult {
            branch: active_branch,
            tree_sha,
            truncated: contents_truncated || norm_prefix.is_empty(),
            files,
            warnings,
        });
    }

    let mut files = Vec::new();
    if let Some(arr) = body.get("tree").and_then(Value::as_array) {
        for entry in arr {
            if entry.get("type").and_then(Value::as_str) != Some("blob") {
                continue;
            }
            let Some(p) = entry.get("path").and_then(Value::as_str) else {
                continue;
            };
            if p.is_empty() || p.starts_with(".git/") {
                continue;
            }
            if !path_matches_prefix(p, &norm_prefix) {
                continue;
            }
            if !glob_matches(p, glob) {
                continue;
            }
            files.push(DiscoveredFile {
                path: p.to_string(),
                size: entry.get("size").and_then(Value::as_u64).unwrap_or(0),
                sha: entry
                    .get("sha")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                download_url: None,
            });
        }
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));

    Ok(DiscoveryResult {
        branch: active_branch,
        tree_sha,
        truncated: false,
        files,
        warnings,
    })
}

fn repo_slug(repo: &str) -> String {
    repo.replace('/', "__")
}

fn local_rel_path_for_repo_file(repo: &str, repo_file_path: &str) -> Option<String> {
    let safe_sub = safe_rel_path(repo_file_path)?;
    let sub_str = safe_sub.to_string_lossy().replace('\\', "/");
    Some(format!("github/{}/{}", repo_slug(repo), sub_str))
}

fn load_synced_shas(source: Option<&Value>) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if let Some(obj) = source
        .and_then(|s| s.get("synced_file_shas"))
        .and_then(Value::as_object)
    {
        for (k, v) in obj {
            if let Some(sha) = v.as_str() {
                map.insert(k.clone(), sha.to_string());
            }
        }
    }
    map
}

fn is_file_already_synced(
    kb_dir: &Path,
    repo: &str,
    file: &DiscoveredFile,
    synced_shas: &HashMap<String, String>,
) -> bool {
    let Some(prev_sha) = synced_shas.get(&file.path) else {
        return false;
    };
    if prev_sha.is_empty() || prev_sha != &file.sha {
        return false;
    }
    let Some(rel) = local_rel_path_for_repo_file(repo, &file.path) else {
        return false;
    };
    kb_dir.join("raw").join(rel).is_file()
}

fn directory_bucket(file_path: &str, prefix: &str, depth: usize) -> String {
    let rel = if prefix.is_empty() {
        file_path
    } else {
        file_path
            .strip_prefix(prefix)
            .map(|s| s.trim_start_matches('/'))
            .unwrap_or(file_path)
    };
    let segs: Vec<&str> = rel.split('/').filter(|s| !s.is_empty()).collect();
    if segs.len() <= 1 {
        if prefix.is_empty() {
            return "/".to_string();
        }
        return format!("{prefix}/");
    }
    let take_dirs = depth.min(segs.len() - 1);
    let sub = segs[..take_dirs].join("/");
    if prefix.is_empty() {
        format!("{sub}/")
    } else {
        format!("{prefix}/{sub}/")
    }
}

fn build_directory_summaries(
    files: &[DiscoveredFile],
    already_synced_flags: &[bool],
    prefix: &str,
    depth: usize,
) -> Vec<DirSummaryItem> {
    let mut buckets: BTreeMap<String, (usize, usize, u64, u64)> = BTreeMap::new();
    for (file, &synced) in files.iter().zip(already_synced_flags.iter()) {
        let dir = directory_bucket(&file.path, prefix, depth);
        let entry = buckets.entry(dir).or_insert((0, 0, 0, 0));
        entry.0 += 1;
        entry.2 = entry.2.saturating_add(file.size);
        if !synced {
            entry.1 += 1;
            entry.3 = entry.3.saturating_add(file.size);
        }
    }
    let mut out: Vec<DirSummaryItem> = buckets
        .into_iter()
        .map(
            |(path, (file_count, pending_count, total_bytes, pending_bytes))| DirSummaryItem {
                path,
                file_count,
                pending_count,
                total_bytes,
                total_size_human: format_bytes_human(total_bytes),
                pending_bytes,
                pending_size_human: format_bytes_human(pending_bytes),
            },
        )
        .collect();
    out.sort_by(|a, b| {
        b.total_bytes
            .cmp(&a.total_bytes)
            .then_with(|| a.path.cmp(&b.path))
    });
    out
}

/// Partition pending non-oversized files into safe batches fitting `guardrails`.
/// Returns `(file_index -> 1-based batch_index, suggested_batch_summaries, total_batches)`.
fn plan_batches(
    files: &[DiscoveredFile],
    already_synced_flags: &[bool],
    guardrails: GithubGuardrails,
) -> (HashMap<usize, usize>, Vec<BatchPlanItem>, usize) {
    let mut file_to_batch = HashMap::new();
    let mut plans = Vec::new();
    let mut current_count = 0usize;
    let mut current_bytes = 0u64;
    let mut current_preview: Vec<String> = Vec::new();
    let mut batch_idx = 0usize;

    let flush = |plans: &mut Vec<BatchPlanItem>,
                 batch_idx: &mut usize,
                 current_count: &mut usize,
                 current_bytes: &mut u64,
                 current_preview: &mut Vec<String>| {
        if *current_count == 0 {
            return;
        }
        if plans.len() < MAX_SUGGESTED_BATCHES {
            plans.push(BatchPlanItem {
                batch_index: *batch_idx,
                file_count: *current_count,
                total_bytes: *current_bytes,
                total_size_human: format_bytes_human(*current_bytes),
                paths_preview: std::mem::take(current_preview),
            });
        } else {
            current_preview.clear();
        }
        *current_count = 0;
        *current_bytes = 0;
    };

    for (idx, (file, &synced)) in files.iter().zip(already_synced_flags.iter()).enumerate() {
        if synced || file.size > guardrails.max_single_file_bytes {
            continue;
        }
        let would_exceed = current_count > 0
            && (current_count >= guardrails.max_batch_files
                || current_bytes.saturating_add(file.size) > guardrails.max_batch_bytes);
        if batch_idx == 0 || would_exceed {
            flush(
                &mut plans,
                &mut batch_idx,
                &mut current_count,
                &mut current_bytes,
                &mut current_preview,
            );
            batch_idx += 1;
        }
        file_to_batch.insert(idx, batch_idx);
        current_count += 1;
        current_bytes = current_bytes.saturating_add(file.size);
        if current_preview.len() < 5 {
            current_preview.push(file.path.clone());
        }
    }
    flush(
        &mut plans,
        &mut batch_idx,
        &mut current_count,
        &mut current_bytes,
        &mut current_preview,
    );

    (file_to_batch, plans, batch_idx)
}

async fn download_repo_file(
    client: &reqwest::Client,
    endpoints: &GithubEndpoints,
    repo: &str,
    branch: &str,
    file: &DiscoveredFile,
    max_allowed_bytes: u64,
) -> Result<Vec<u8>, String> {
    let url = file.download_url.clone().unwrap_or_else(|| {
        format!(
            "{}/{repo}/{}/{}",
            endpoints.raw_base,
            percent_encode_segment(branch),
            encode_github_path_segments(&file.path)
        )
    });
    let mut resp = apply_github_headers(client.get(&url), endpoints, false)
        .send()
        .await
        .map_err(|e| format!("Network error downloading '{}': {e}", file.path))?;
    if !resp.status().is_success() {
        return Err(format!(
            "Failed to download '{}' (HTTP {})",
            file.path,
            resp.status().as_u16()
        ));
    }
    if let Some(len) = resp.content_length()
        && len > max_allowed_bytes
    {
        return Err(format!(
            "File '{}' ({}) exceeds allowed single-file limit ({})",
            file.path,
            format_bytes_human(len),
            format_bytes_human(max_allowed_bytes)
        ));
    }

    let cap = resp
        .content_length()
        .map(|n| (n as usize).min(16 * 1024 * 1024))
        .unwrap_or(0);
    let mut buf = Vec::with_capacity(cap);
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("Stream error downloading '{}': {e}", file.path))?
    {
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > max_allowed_bytes {
            return Err(format!(
                "File '{}' exceeded allowed single-file limit ({}) during transfer",
                file.path,
                format_bytes_human(max_allowed_bytes)
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

fn is_git_lfs_pointer(bytes: &[u8]) -> bool {
    bytes.len() <= 512 && bytes.starts_with(b"version https://git-lfs.github.com/spec/v1")
}

struct BatchImportExecution {
    ok: bool,
    skipped: bool,
    files_added: usize,
    files_updated: usize,
    files_skipped: usize,
    skipped_oversized: Vec<Value>,
    failed_files: Vec<Value>,
    downloaded_rel_paths: Vec<String>,
    downloaded_repo_paths: Vec<String>,
    downloaded_bytes: u64,
    remaining_files: usize,
    remaining_bytes: u64,
    total_matched_files: usize,
    total_matched_bytes: u64,
    tree_sha: String,
    branch: String,
    task_id: Value,
    indexing_mode: &'static str,
    parsing_reports: Vec<Value>,
    warnings: Vec<String>,
    error: Option<String>,
}

struct BatchImportRequest<'a> {
    selected_paths: &'a [String],
    path_prefix_override: Option<&'a str>,
    batch_offset: usize,
    guardrails: GithubGuardrails,
    explicit_single_limit: Option<u64>,
    allow_oversized: bool,
    force: bool,
    reindex: bool,
}

async fn execute_batch_import_for_source(
    paths: &RuntimePaths,
    kb_dir: &Path,
    kb_name: &str,
    source: &mut Value,
    endpoints: &GithubEndpoints,
    req: BatchImportRequest<'_>,
) -> Result<BatchImportExecution, GithubApiError> {
    let raw_repo = source["repo"].as_str().unwrap_or("").trim();
    let parsed_repo = parse_github_repo_input(raw_repo)
        .map_err(|e| GithubApiError::new(StatusCode::BAD_REQUEST, e))?;
    let repo = parsed_repo.repo;
    let branch = source["branch"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("main")
        .to_string();
    let base_prefix = normalize_path_prefix(source["path"].as_str().unwrap_or(""));
    let active_prefix = req
        .path_prefix_override
        .map(normalize_path_prefix)
        .unwrap_or_else(|| base_prefix.clone());
    let glob = source["glob"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("*.md")
        .to_string();

    let meta_client = build_github_client(endpoints, 45)?;
    let discovery = discover_github_files(
        &meta_client,
        endpoints,
        &repo,
        &branch,
        false,
        &active_prefix,
        &glob,
    )
    .await?;

    let mut warnings = discovery.warnings;
    let total_matched_files = discovery.files.len();
    let total_matched_bytes: u64 = discovery.files.iter().map(|f| f.size).sum();
    let mut synced_shas = load_synced_shas(Some(source));

    let mut skipped_oversized = Vec::new();
    let mut failed_files = Vec::new();
    let mut selected_files: Vec<DiscoveredFile> = Vec::new();
    let mut files_skipped = 0usize;

    if !req.selected_paths.is_empty() {
        let lookup: HashMap<&str, &DiscoveredFile> = discovery
            .files
            .iter()
            .map(|f| (f.path.as_str(), f))
            .collect();
        let mut seen = HashSet::new();
        let single_cap = req
            .explicit_single_limit
            .map(|v| v.clamp(1024, HARD_MAX_SINGLE_FILE_BYTES))
            .unwrap_or(HARD_MAX_SINGLE_FILE_BYTES);

        for raw_sel in req.selected_paths {
            let clean = normalize_path_prefix(raw_sel);
            if clean.is_empty() || !seen.insert(clean.clone()) {
                continue;
            }
            let Some(&file) = lookup.get(clean.as_str()) else {
                failed_files.push(json!({
                    "path": clean,
                    "error": "Path not found in matched GitHub source tree",
                }));
                continue;
            };
            if !req.force && is_file_already_synced(kb_dir, &repo, file, &synced_shas) {
                files_skipped += 1;
                continue;
            }
            if file.size > single_cap {
                skipped_oversized.push(json!({
                    "path": file.path,
                    "size": file.size,
                    "size_human": format_bytes_human(file.size),
                    "limit_bytes": single_cap,
                }));
                continue;
            }
            if file.size > req.guardrails.max_single_file_bytes {
                warnings.push(format!(
                    "Downloading large explicitly selected file '{}' ({}).",
                    file.path,
                    format_bytes_human(file.size)
                ));
            }
            selected_files.push(file.clone());
        }
    } else {
        let single_cap = if req.allow_oversized {
            HARD_MAX_SINGLE_FILE_BYTES
        } else {
            req.guardrails.max_single_file_bytes
        };
        let mut eligible = Vec::new();
        for file in &discovery.files {
            if !req.force && is_file_already_synced(kb_dir, &repo, file, &synced_shas) {
                files_skipped += 1;
                continue;
            }
            if file.size > single_cap {
                skipped_oversized.push(json!({
                    "path": file.path,
                    "size": file.size,
                    "size_human": format_bytes_human(file.size),
                    "limit_bytes": single_cap,
                }));
                continue;
            }
            eligible.push(file.clone());
        }

        let mut acc_bytes = 0u64;
        for file in eligible.into_iter().skip(req.batch_offset) {
            if selected_files.len() >= req.guardrails.max_batch_files {
                break;
            }
            if !selected_files.is_empty()
                && acc_bytes.saturating_add(file.size) > req.guardrails.max_batch_bytes
            {
                break;
            }
            acc_bytes = acc_bytes.saturating_add(file.size);
            selected_files.push(file);
        }
    }

    let dl_client = build_github_client(endpoints, 300)?;
    let max_dl_bytes = if !req.selected_paths.is_empty() || req.allow_oversized {
        req.explicit_single_limit
            .map(|v| v.clamp(1024, HARD_MAX_SINGLE_FILE_BYTES))
            .unwrap_or(HARD_MAX_SINGLE_FILE_BYTES)
    } else {
        req.guardrails.max_single_file_bytes
    };

    let mut files_added = 0usize;
    let mut files_updated = 0usize;
    let mut downloaded_rel_paths = Vec::new();
    let mut downloaded_repo_paths = Vec::new();
    let mut downloaded_bytes = 0u64;

    for file in &selected_files {
        let Some(local_rel) = local_rel_path_for_repo_file(&repo, &file.path) else {
            failed_files.push(json!({
                "path": file.path,
                "error": "Rejected unsafe relative file path",
            }));
            continue;
        };
        match download_repo_file(
            &dl_client,
            endpoints,
            &repo,
            &discovery.branch,
            file,
            max_dl_bytes,
        )
        .await
        {
            Ok(bytes) => {
                if is_git_lfs_pointer(&bytes) {
                    warnings.push(format!(
                        "File '{}' appears to be a Git LFS pointer rather than raw file content.",
                        file.path
                    ));
                }
                let target = kb_dir.join("raw").join(&local_rel);
                if let Some(parent) = target.parent()
                    && let Err(e) = fs::create_dir_all(parent)
                {
                    failed_files.push(json!({
                        "path": file.path,
                        "error": format!("Failed to create directory: {e}"),
                    }));
                    continue;
                }
                let existed = target.is_file() || synced_shas.contains_key(&file.path);
                if let Err(e) = fs::write(&target, &bytes) {
                    failed_files.push(json!({
                        "path": file.path,
                        "error": format!("Failed to write file: {e}"),
                    }));
                    continue;
                }
                if existed {
                    files_updated += 1;
                } else {
                    files_added += 1;
                }
                downloaded_bytes = downloaded_bytes.saturating_add(bytes.len() as u64);
                synced_shas.insert(file.path.clone(), file.sha.clone());
                downloaded_rel_paths.push(local_rel);
                downloaded_repo_paths.push(file.path.clone());
            }
            Err(err) => {
                failed_files.push(json!({
                    "path": file.path,
                    "error": err,
                }));
            }
        }
    }

    // Recompute remaining unsynced files in this discovery scope.
    let mut remaining_files = 0usize;
    let mut remaining_bytes = 0u64;
    for file in &discovery.files {
        if !is_file_already_synced(kb_dir, &repo, file, &synced_shas) {
            remaining_files += 1;
            remaining_bytes = remaining_bytes.saturating_add(file.size);
        }
    }

    let mut task_id = Value::Null;
    let mut indexing_mode = "none";
    let mut parsing_reports = Vec::new();
    if req.reindex && !downloaded_rel_paths.is_empty() {
        let tid = format!("gh_sync_{}", Uuid::new_v4().simple());
        if downloaded_bytes > LARGE_UPLOAD_BG_THRESHOLD_BYTES as u64 {
            indexing_mode = "background";
            task_id = Value::String(tid.clone());
            write_kb_indexing_progress(
                kb_dir,
                kb_name,
                &tid,
                "processing",
                15,
                downloaded_rel_paths.len(),
            );
            let bg_paths = paths.clone();
            let bg_kb_dir = kb_dir.to_path_buf();
            let bg_kb_name = kb_name.to_string();
            let bg_files = downloaded_rel_paths.clone();
            let bg_tid = tid;
            tokio::spawn(async move {
                if let Ok(client) = reqwest::Client::builder().no_proxy().build() {
                    let _ = run_kb_parse_and_sync(
                        &bg_paths,
                        &bg_kb_dir,
                        &bg_kb_name,
                        &bg_files,
                        &client,
                    )
                    .await;
                }
                write_kb_indexing_progress(
                    &bg_kb_dir,
                    &bg_kb_name,
                    &bg_tid,
                    "completed",
                    100,
                    bg_files.len(),
                );
            });
        } else {
            indexing_mode = "sync";
            task_id = Value::String(tid);
            if let Ok(client) = reqwest::Client::builder().no_proxy().build() {
                parsing_reports =
                    run_kb_parse_and_sync(paths, kb_dir, kb_name, &downloaded_rel_paths, &client)
                        .await;
            }
        }
    }

    // Update persisted source metadata.
    let now = now_iso();
    let total_synced_count = synced_shas.len();
    let ok = failed_files.is_empty();
    let error = if !failed_files.is_empty() {
        Some(format!(
            "{} file(s) failed during GitHub import; {} imported.",
            failed_files.len(),
            files_added + files_updated
        ))
    } else {
        None
    };

    if let Some(obj) = source.as_object_mut() {
        obj.insert("repo".to_string(), json!(repo));
        obj.insert("branch".to_string(), json!(discovery.branch));
        obj.insert("last_synced_sha".to_string(), json!(discovery.tree_sha));
        obj.insert("last_synced_at".to_string(), json!(now));
        obj.insert(
            "last_sync_status".to_string(),
            json!(if ok { "success" } else { "error" }),
        );
        obj.insert("last_sync_error".to_string(), json!(error));
        obj.insert("files_synced".to_string(), json!(total_synced_count));
        obj.insert(
            "total_matched_files".to_string(),
            json!(total_matched_files),
        );
        obj.insert("pending_files".to_string(), json!(remaining_files));
        obj.insert("total_bytes".to_string(), json!(total_matched_bytes));
        obj.insert("last_warnings".to_string(), json!(warnings));
        let mut sha_map = Map::new();
        for (k, v) in synced_shas {
            sha_map.insert(k, Value::String(v));
        }
        obj.insert("synced_file_shas".to_string(), Value::Object(sha_map));
    }

    let skipped = files_added == 0 && files_updated == 0 && failed_files.is_empty();

    Ok(BatchImportExecution {
        ok,
        skipped,
        files_added,
        files_updated,
        files_skipped,
        skipped_oversized,
        failed_files,
        downloaded_rel_paths,
        downloaded_repo_paths,
        downloaded_bytes,
        remaining_files,
        remaining_bytes,
        total_matched_files,
        total_matched_bytes,
        tree_sha: discovery.tree_sha,
        branch: discovery.branch,
        task_id,
        indexing_mode,
        parsing_reports,
        warnings,
        error,
    })
}

/// `POST /api/knowledge-bases/{kb_name}/github-source`
pub async fn kb_add_github_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: AddGithubSourcePayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }

    let parsed = match parse_github_repo_input(&payload.repo) {
        Ok(p) => p,
        Err(msg) => return err_resp(StatusCode::BAD_REQUEST, msg),
    };
    let branch = payload
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(parsed.inferred_branch)
        .unwrap_or_else(|| "main".to_string());
    let path = {
        let trimmed = normalize_path_prefix(&payload.path);
        if trimmed.is_empty() {
            parsed.inferred_path.unwrap_or_default()
        } else {
            trimmed
        }
    };
    let glob = {
        let g = payload.glob.trim();
        if g.is_empty() {
            default_md_glob()
        } else {
            g.to_string()
        }
    };
    let guardrails = GithubGuardrails::from_source_with_overrides(
        None,
        payload.max_single_file_bytes,
        payload.max_batch_bytes,
        payload.max_batch_files,
    );

    let mut sources = load_github_sources(&kb_dir);
    let info = json!({
        "id": format!("gh_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "repo": parsed.repo,
        "branch": branch,
        "path": path,
        "glob": glob,
        "enabled": true,
        "last_synced_sha": "",
        "last_synced_at": "",
        "last_sync_status": "pending",
        "last_sync_error": Value::Null,
        "files_synced": 0,
        "total_matched_files": 0,
        "pending_files": 0,
        "total_bytes": 0,
        "max_single_file_bytes": guardrails.max_single_file_bytes,
        "max_batch_bytes": guardrails.max_batch_bytes,
        "max_batch_files": guardrails.max_batch_files,
        "synced_file_shas": {},
        "last_warnings": [],
        "added_at": now_iso(),
    });
    sources.push(info.clone());
    if let Err(e) = save_github_sources(&kb_dir, &sources) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(info).into_response()
}

/// `GET /api/knowledge-bases/{kb_name}/github-sources`
pub async fn kb_list_github_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    Json(load_github_sources(&kb_dir)).into_response()
}

/// `DELETE /api/knowledge-bases/{kb_name}/github-source/{source_id}`
pub async fn kb_delete_github_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let mut sources = load_github_sources(&kb_dir);
    let before = sources.len();
    sources.retain(|s| s["id"].as_str() != Some(source_id.as_str()));
    if sources.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Source not found");
    }
    if let Err(e) = save_github_sources(&kb_dir, &sources) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({ "message": "Removed", "source_id": source_id })).into_response()
}

/// `POST /api/knowledge-bases/{kb_name}/github-source/preview`
pub async fn kb_preview_github_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: PreviewGithubSourcePayload,
) -> Response {
    kb_preview_github_source_with_endpoints(
        paths,
        user,
        kb_name,
        payload,
        GithubEndpoints::from_env(),
    )
    .await
}

pub async fn kb_preview_github_source_with_endpoints(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: PreviewGithubSourcePayload,
    endpoints: GithubEndpoints,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }

    let sources = load_github_sources(&kb_dir);
    let saved_source = if let Some(ref sid) = payload.source_id {
        let Some(found) = sources
            .iter()
            .find(|s| s["id"].as_str() == Some(sid.as_str()))
        else {
            return err_resp(
                StatusCode::NOT_FOUND,
                format!("GitHub source '{sid}' not found"),
            );
        };
        Some(found)
    } else {
        None
    };

    let raw_repo = payload
        .repo
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| saved_source.and_then(|s| s["repo"].as_str()))
        .unwrap_or("");
    let parsed = match parse_github_repo_input(raw_repo) {
        Ok(p) => p,
        Err(msg) => return err_resp(StatusCode::BAD_REQUEST, msg),
    };
    let explicit_branch = payload
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let allow_default_fallback = explicit_branch.is_none() && saved_source.is_none();
    let branch = explicit_branch
        .or(parsed.inferred_branch)
        .or_else(|| {
            saved_source
                .and_then(|s| s["branch"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "main".to_string());
    let path_prefix = payload
        .path
        .as_deref()
        .map(normalize_path_prefix)
        .or(parsed.inferred_path)
        .or_else(|| {
            saved_source
                .and_then(|s| s["path"].as_str())
                .map(normalize_path_prefix)
        })
        .unwrap_or_default();
    let glob = payload
        .glob
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| saved_source.and_then(|s| s["glob"].as_str()))
        .unwrap_or("*.md")
        .to_string();

    let matching_source = saved_source.or_else(|| {
        sources
            .iter()
            .find(|s| s["repo"].as_str() == Some(parsed.repo.as_str()))
    });
    let guardrails = GithubGuardrails::from_source_with_overrides(
        matching_source,
        payload.max_single_file_bytes,
        payload.max_batch_bytes,
        payload.max_batch_files,
    );

    let client = match build_github_client(&endpoints, 45) {
        Ok(c) => c,
        Err(e) => return err_resp(e.status, e.message),
    };
    let discovery = match discover_github_files(
        &client,
        &endpoints,
        &parsed.repo,
        &branch,
        allow_default_fallback,
        &path_prefix,
        &glob,
    )
    .await
    {
        Ok(d) => d,
        Err(e) => return err_resp(e.status, e.message),
    };

    let synced_shas = load_synced_shas(matching_source);
    let already_synced_flags: Vec<bool> = discovery
        .files
        .iter()
        .map(|f| is_file_already_synced(&kb_dir, &parsed.repo, f, &synced_shas))
        .collect();

    let total_files = discovery.files.len();
    let total_bytes: u64 = discovery.files.iter().map(|f| f.size).sum();
    let mut pending_files = 0usize;
    let mut pending_bytes = 0u64;
    let mut already_synced_files = 0usize;
    let mut oversized_files_count = 0usize;
    for (file, &synced) in discovery.files.iter().zip(already_synced_flags.iter()) {
        if synced {
            already_synced_files += 1;
        } else {
            pending_files += 1;
            pending_bytes = pending_bytes.saturating_add(file.size);
        }
        if file.size > guardrails.max_single_file_bytes {
            oversized_files_count += 1;
        }
    }

    let exceeds_batch_limits = pending_files > guardrails.max_batch_files
        || pending_bytes > guardrails.max_batch_bytes
        || discovery.truncated;
    let requires_selection = exceeds_batch_limits || oversized_files_count > 0;

    let mut warnings = discovery.warnings;
    if total_files == 0 {
        warnings.push(format!(
            "No files matched path '{}' with glob '{}'. Verify Path prefix and Glob pattern (e.g. '*.pdf' for textbook repos).",
            if path_prefix.is_empty() { "/" } else { &path_prefix },
            glob
        ));
    }
    if pending_files > guardrails.max_batch_files || pending_bytes > guardrails.max_batch_bytes {
        warnings.push(format!(
            "Detected {pending_files} pending file(s) ({}), exceeding single-batch limit ({} files / {}). Recommend narrowing 'Path prefix' or importing in batches.",
            format_bytes_human(pending_bytes),
            guardrails.max_batch_files,
            format_bytes_human(guardrails.max_batch_bytes),
        ));
    }
    if oversized_files_count > 0 {
        warnings.push(format!(
            "{oversized_files_count} file(s) exceed single-file threshold ({}). Select them explicitly if you still want to import them (hard cap: {}).",
            format_bytes_human(guardrails.max_single_file_bytes),
            format_bytes_human(HARD_MAX_SINGLE_FILE_BYTES),
        ));
    }

    let dir_depth = payload.dir_depth.unwrap_or(1).clamp(1, 4);
    let directories = build_directory_summaries(
        &discovery.files,
        &already_synced_flags,
        &path_prefix,
        dir_depth,
    );
    let (file_to_batch, suggested_batches, total_batches) =
        plan_batches(&discovery.files, &already_synced_flags, guardrails);

    let file_limit = payload
        .file_limit
        .unwrap_or(DEFAULT_PREVIEW_FILE_LIMIT)
        .clamp(1, 2000);
    let files_omitted = discovery.files.len().saturating_sub(file_limit);
    let files_json: Vec<Value> = discovery
        .files
        .iter()
        .enumerate()
        .take(file_limit)
        .map(|(idx, f)| {
            let name = f.path.rsplit('/').next().unwrap_or(f.path.as_str());
            let dir = f
                .path
                .rsplit_once('/')
                .map(|(d, _)| format!("{d}/"))
                .unwrap_or_else(|| "/".to_string());
            let synced = already_synced_flags[idx];
            let oversized = f.size > guardrails.max_single_file_bytes;
            json!({
                "path": f.path,
                "name": name,
                "directory": dir,
                "size": f.size,
                "size_human": format_bytes_human(f.size),
                "sha": f.sha,
                "already_synced": synced,
                "oversized": oversized,
                "selectable": f.size <= HARD_MAX_SINGLE_FILE_BYTES,
                "batch_index": file_to_batch.get(&idx).copied(),
            })
        })
        .collect();

    Json(json!({
        "repo": parsed.repo,
        "branch": discovery.branch,
        "path": path_prefix,
        "glob": glob,
        "tree_sha": discovery.tree_sha,
        "truncated": discovery.truncated,
        "total_files": total_files,
        "total_bytes": total_bytes,
        "total_size_human": format_bytes_human(total_bytes),
        "pending_files": pending_files,
        "pending_bytes": pending_bytes,
        "pending_size_human": format_bytes_human(pending_bytes),
        "already_synced_files": already_synced_files,
        "oversized_files_count": oversized_files_count,
        "exceeds_batch_limits": exceeds_batch_limits,
        "requires_selection": requires_selection,
        "total_batches": total_batches,
        "limits": {
            "max_single_file_bytes": guardrails.max_single_file_bytes,
            "max_batch_bytes": guardrails.max_batch_bytes,
            "max_batch_files": guardrails.max_batch_files,
            "hard_max_single_file_bytes": HARD_MAX_SINGLE_FILE_BYTES,
        },
        "warnings": warnings,
        "directories": directories,
        "suggested_batches": suggested_batches,
        "files": files_json,
        "files_omitted": files_omitted,
    }))
    .into_response()
}

/// `POST /api/knowledge-bases/{kb_name}/github-source/{source_id}/import-batch`
pub async fn kb_import_github_batch_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
    payload: ImportGithubBatchPayload,
) -> Response {
    kb_import_github_batch_with_endpoints(
        paths,
        user,
        kb_name,
        source_id,
        payload,
        GithubEndpoints::from_env(),
    )
    .await
}

pub async fn kb_import_github_batch_with_endpoints(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
    payload: ImportGithubBatchPayload,
    endpoints: GithubEndpoints,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }

    let mut sources = load_github_sources(&kb_dir);
    let Some(pos) = sources
        .iter()
        .position(|s| s["id"].as_str() == Some(source_id.as_str()))
    else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("GitHub source '{source_id}' not found"),
        );
    };

    let guardrails = GithubGuardrails::from_source_with_overrides(
        Some(&sources[pos]),
        payload.max_single_file_bytes,
        payload.max_batch_bytes,
        payload.batch_limit,
    );
    let repo_label = sources[pos]["repo"].as_str().unwrap_or("").to_string();

    let exec = match execute_batch_import_for_source(
        &paths,
        &kb_dir,
        &kb_name,
        &mut sources[pos],
        &endpoints,
        BatchImportRequest {
            selected_paths: &payload.selected_paths,
            path_prefix_override: payload.path_prefix.as_deref(),
            batch_offset: payload.batch_offset,
            guardrails,
            explicit_single_limit: payload.max_single_file_bytes,
            allow_oversized: payload.allow_oversized,
            force: payload.force,
            reindex: payload.reindex,
        },
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            if let Some(obj) = sources[pos].as_object_mut() {
                obj.insert("last_sync_status".to_string(), json!("error"));
                obj.insert("last_sync_error".to_string(), json!(err.message));
            }
            let _ = save_github_sources(&kb_dir, &sources);
            return err_resp(err.status, err.message);
        }
    };

    if let Err(e) = save_github_sources(&kb_dir, &sources) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }

    Json(json!({
        "ok": exec.ok,
        "source_id": source_id,
        "repo": sources[pos]["repo"].as_str().unwrap_or(&repo_label),
        "branch": exec.branch,
        "tree_sha": exec.tree_sha,
        "skipped": exec.skipped,
        "files_added": exec.files_added,
        "files_updated": exec.files_updated,
        "files_skipped": exec.files_skipped,
        "files_removed": 0,
        "skipped_oversized": exec.skipped_oversized,
        "failed_files": exec.failed_files,
        "downloaded_bytes": exec.downloaded_bytes,
        "downloaded_size_human": format_bytes_human(exec.downloaded_bytes),
        "total_matched_files": exec.total_matched_files,
        "total_matched_bytes": exec.total_matched_bytes,
        "remaining_files": exec.remaining_files,
        "remaining_bytes": exec.remaining_bytes,
        "remaining_size_human": format_bytes_human(exec.remaining_bytes),
        "has_more": exec.remaining_files > 0,
        "task_id": exec.task_id,
        "indexing_mode": exec.indexing_mode,
        "parsing": exec.parsing_reports,
        "files": exec.downloaded_rel_paths,
        "imported_repo_paths": exec.downloaded_repo_paths,
        "warnings": exec.warnings,
        "error": exec.error,
    }))
    .into_response()
}

/// `POST /api/knowledge-bases/{kb_name}/sync-github`
///
/// Works seamlessly with an empty POST body from the existing WebUI ("Sync now") as well as
/// optional JSON parameters for targeted / auto-batched syncs.
pub async fn kb_sync_github_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: SyncGithubSourcesPayload,
) -> Response {
    kb_sync_github_sources_with_endpoints(
        paths,
        user,
        kb_name,
        payload,
        GithubEndpoints::from_env(),
    )
    .await
}

pub async fn kb_sync_github_sources_with_endpoints(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: SyncGithubSourcesPayload,
    endpoints: GithubEndpoints,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }

    let mut sources = load_github_sources(&kb_dir);
    let mut results = Vec::new();
    let mut checked = 0usize;

    for source in &mut sources {
        if !source["enabled"].as_bool().unwrap_or(true) {
            continue;
        }
        let sid = source["id"].as_str().unwrap_or("").to_string();
        if let Some(ref target_id) = payload.source_id
            && target_id != &sid
        {
            continue;
        }
        checked += 1;

        let raw_repo = source["repo"].as_str().unwrap_or("").trim().to_string();
        let parsed = match parse_github_repo_input(&raw_repo) {
            Ok(p) => p,
            Err(msg) => {
                if let Some(obj) = source.as_object_mut() {
                    obj.insert("last_sync_status".to_string(), json!("error"));
                    obj.insert("last_sync_error".to_string(), json!(msg));
                }
                results.push(json!({
                    "source_id": sid,
                    "repo": raw_repo,
                    "ok": false,
                    "skipped": false,
                    "files_added": 0,
                    "files_updated": 0,
                    "files_removed": 0,
                    "error": msg,
                }));
                continue;
            }
        };

        let guardrails = GithubGuardrails::from_source_with_overrides(
            Some(source),
            payload.max_single_file_bytes,
            payload.max_batch_bytes,
            payload.batch_limit,
        );
        let branch = source["branch"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("main")
            .to_string();
        let base_prefix = normalize_path_prefix(source["path"].as_str().unwrap_or(""));
        let active_prefix = payload
            .path_prefix
            .as_deref()
            .map(normalize_path_prefix)
            .unwrap_or(base_prefix);
        let glob = source["glob"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("*.md")
            .to_string();

        // Pre-flight size guardrail when doing an unselected one-shot sync.
        if payload.selected_paths.is_empty() && !payload.auto_batch {
            let meta_client = match build_github_client(&endpoints, 45) {
                Ok(c) => c,
                Err(err) => {
                    if let Some(obj) = source.as_object_mut() {
                        obj.insert("last_sync_status".to_string(), json!("error"));
                        obj.insert("last_sync_error".to_string(), json!(err.message));
                    }
                    results.push(json!({
                        "source_id": sid,
                        "repo": parsed.repo,
                        "ok": false,
                        "skipped": false,
                        "files_added": 0,
                        "files_updated": 0,
                        "files_removed": 0,
                        "error": err.message,
                    }));
                    continue;
                }
            };
            let discovery = match discover_github_files(
                &meta_client,
                &endpoints,
                &parsed.repo,
                &branch,
                false,
                &active_prefix,
                &glob,
            )
            .await
            {
                Ok(d) => d,
                Err(err) => {
                    if let Some(obj) = source.as_object_mut() {
                        obj.insert("last_sync_status".to_string(), json!("error"));
                        obj.insert("last_sync_error".to_string(), json!(err.message));
                    }
                    results.push(json!({
                        "source_id": sid,
                        "repo": parsed.repo,
                        "ok": false,
                        "skipped": false,
                        "files_added": 0,
                        "files_updated": 0,
                        "files_removed": 0,
                        "error": err.message,
                    }));
                    continue;
                }
            };

            let synced_shas = load_synced_shas(Some(source));
            let flags: Vec<bool> = discovery
                .files
                .iter()
                .map(|f| {
                    !payload.force && is_file_already_synced(&kb_dir, &parsed.repo, f, &synced_shas)
                })
                .collect();
            let pending_files = flags.iter().filter(|&&s| !s).count();
            let pending_bytes: u64 = discovery
                .files
                .iter()
                .zip(flags.iter())
                .filter(|(_, synced)| !**synced)
                .map(|(f, _)| f.size)
                .sum();
            let total_bytes: u64 = discovery.files.iter().map(|f| f.size).sum();

            if discovery.files.is_empty() {
                let msg = format!(
                    "No files matched path '{}' with glob '{}'. Check Branch / Path prefix / Glob pattern.",
                    if active_prefix.is_empty() {
                        "/"
                    } else {
                        &active_prefix
                    },
                    glob
                );
                if let Some(obj) = source.as_object_mut() {
                    obj.insert("repo".to_string(), json!(parsed.repo));
                    obj.insert("last_synced_sha".to_string(), json!(discovery.tree_sha));
                    obj.insert("last_synced_at".to_string(), json!(now_iso()));
                    obj.insert("last_sync_status".to_string(), json!("error"));
                    obj.insert("last_sync_error".to_string(), json!(msg));
                    obj.insert("total_matched_files".to_string(), json!(0));
                    obj.insert("pending_files".to_string(), json!(0));
                    obj.insert("total_bytes".to_string(), json!(0));
                }
                results.push(json!({
                    "source_id": sid,
                    "repo": parsed.repo,
                    "ok": false,
                    "skipped": true,
                    "files_added": 0,
                    "files_updated": 0,
                    "files_removed": 0,
                    "error": msg,
                }));
                continue;
            }

            if pending_files > guardrails.max_batch_files
                || pending_bytes > guardrails.max_batch_bytes
                || discovery.truncated
            {
                let dirs = build_directory_summaries(&discovery.files, &flags, &active_prefix, 1);
                let top_dirs_hint = dirs
                    .iter()
                    .take(5)
                    .map(|d| {
                        format!(
                            "{} ({} files, {})",
                            d.path, d.pending_count, d.pending_size_human
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let msg = format!(
                    "Scope too large for one-shot sync: {pending_files} pending file(s) ({}), exceeding safe limit ({} files / {}). Narrow 'Path prefix' (top folders: {top_dirs_hint}) or use Preview + Selective Batch Import (/github-source/preview & /import-batch).",
                    format_bytes_human(pending_bytes),
                    guardrails.max_batch_files,
                    format_bytes_human(guardrails.max_batch_bytes),
                );
                if let Some(obj) = source.as_object_mut() {
                    obj.insert("repo".to_string(), json!(parsed.repo));
                    obj.insert("last_sync_status".to_string(), json!("error"));
                    obj.insert("last_sync_error".to_string(), json!(msg));
                    obj.insert(
                        "total_matched_files".to_string(),
                        json!(discovery.files.len()),
                    );
                    obj.insert("pending_files".to_string(), json!(pending_files));
                    obj.insert("total_bytes".to_string(), json!(total_bytes));
                }
                results.push(json!({
                    "source_id": sid,
                    "repo": parsed.repo,
                    "ok": false,
                    "skipped": false,
                    "requires_selection": true,
                    "pending_files": pending_files,
                    "pending_bytes": pending_bytes,
                    "pending_size_human": format_bytes_human(pending_bytes),
                    "directories": dirs,
                    "files_added": 0,
                    "files_updated": 0,
                    "files_removed": 0,
                    "error": msg,
                }));
                continue;
            }
        }

        match execute_batch_import_for_source(
            &paths,
            &kb_dir,
            &kb_name,
            source,
            &endpoints,
            BatchImportRequest {
                selected_paths: &payload.selected_paths,
                path_prefix_override: payload.path_prefix.as_deref(),
                batch_offset: payload.batch_offset,
                guardrails,
                explicit_single_limit: payload.max_single_file_bytes,
                allow_oversized: payload.allow_oversized,
                force: payload.force,
                reindex: payload.reindex,
            },
        )
        .await
        {
            Ok(exec) => {
                results.push(json!({
                    "source_id": sid,
                    "repo": parsed.repo,
                    "ok": exec.ok,
                    "skipped": exec.skipped,
                    "files_added": exec.files_added,
                    "files_updated": exec.files_updated,
                    "files_removed": 0,
                    "files_skipped": exec.files_skipped,
                    "downloaded_bytes": exec.downloaded_bytes,
                    "downloaded_size_human": format_bytes_human(exec.downloaded_bytes),
                    "remaining_files": exec.remaining_files,
                    "remaining_bytes": exec.remaining_bytes,
                    "has_more": exec.remaining_files > 0,
                    "skipped_oversized": exec.skipped_oversized,
                    "failed_files": exec.failed_files,
                    "task_id": exec.task_id,
                    "indexing_mode": exec.indexing_mode,
                    "warnings": exec.warnings,
                    "error": exec.error,
                }));
            }
            Err(err) => {
                if let Some(obj) = source.as_object_mut() {
                    obj.insert("last_sync_status".to_string(), json!("error"));
                    obj.insert("last_sync_error".to_string(), json!(err.message));
                }
                results.push(json!({
                    "source_id": sid,
                    "repo": parsed.repo,
                    "ok": false,
                    "skipped": false,
                    "files_added": 0,
                    "files_updated": 0,
                    "files_removed": 0,
                    "error": err.message,
                }));
            }
        }
    }

    let _ = save_github_sources(&kb_dir, &sources);
    Json(json!({
        "message": format!("Synced {checked} GitHub source(s)"),
        "results": results,
    }))
    .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_github_repo_urls_and_tree_paths() {
        let a = parse_github_repo_input("https://github.com/TapXWorld/ChinaTextbook.git").unwrap();
        assert_eq!(a.repo, "TapXWorld/ChinaTextbook");
        assert_eq!(a.inferred_branch, None);
        assert_eq!(a.inferred_path, None);

        let b = parse_github_repo_input("git@github.com:HKUDS/DeepTutor.git").unwrap();
        assert_eq!(b.repo, "HKUDS/DeepTutor");

        let c = parse_github_repo_input(
            "https://github.com/TapXWorld/ChinaTextbook/tree/master/%E9%AB%98%E4%B8%AD/%E8%8B%B1%E8%AF%AD",
        )
        .unwrap();
        assert_eq!(c.repo, "TapXWorld/ChinaTextbook");
        assert_eq!(c.inferred_branch.as_deref(), Some("master"));
        assert_eq!(c.inferred_path.as_deref(), Some("高中/英语"));

        assert!(parse_github_repo_input("https://gitlab.com/foo/bar").is_err());
        assert!(parse_github_repo_input("../evil/repo").is_err());
    }

    #[test]
    fn glob_matches_pdf_md_braces_and_nested_paths() {
        assert!(glob_matches("高中/英语/人教版必修一.pdf", "*.pdf"));
        assert!(glob_matches("高中/英语/人教版必修一.PDF", "*.pdf"));
        assert!(!glob_matches("高中/英语/人教版必修一.pdf", "*.md"));
        assert!(glob_matches("docs/guide/intro.md", "**/*.md"));
        assert!(glob_matches("高中/数学/选修.pdf", "*.{md,pdf}"));
        assert!(glob_matches("高中/数学/选修.pdf", "*.md, *.pdf"));
        assert!(glob_matches("高中/英语/必修一.pdf", "高中/**/*.pdf"));
        assert!(!glob_matches("初中/英语/七年级.pdf", "高中/**/*.pdf"));
    }

    #[test]
    fn percent_encodes_chinese_and_special_chars() {
        let enc = encode_github_path_segments("高中/英语/【1】必修+第一册.pdf");
        assert!(enc.starts_with("%E9%AB%98%E4%B8%AD/%E8%8B%B1%E8%AF%AD/"));
        assert!(enc.contains("%2B"));
        assert!(enc.ends_with(".pdf"));
    }
}
