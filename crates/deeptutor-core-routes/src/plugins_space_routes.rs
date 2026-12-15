//! Phase 5D Plugins Lifecycle/Pages, Skills Hub, Space MCP, and Space CLI Apps handlers:
//!
//! ## Plugins (`deeptutor/api/routers/plugins.py`, prefix `/api/plugins`)
//! - Shared registry backing `/catalog`, `/state`, `/extensions`
//! - `GET  /api/plugins/{plugin_id}/info`
//! - `POST /api/plugins/{plugin_id}/approve` (admin)
//! - `POST /api/plugins/{plugin_id}/enable` (admin)
//! - `POST /api/plugins/{plugin_id}/disable` (admin)
//! - `POST /api/plugins/{plugin_id}/install` (admin)
//! - `POST /api/plugins/{plugin_id}/rollback` (admin)
//! - `DELETE /api/plugins/{plugin_id}/installation` (admin)
//! - `GET  /api/plugins/{plugin_id}/pages/{extension_id}`
//! - `GET  /api/plugins/{plugin_id}/pages/{extension_id}/`
//! - `GET  /api/plugins/{plugin_id}/pages/{extension_id}/assets/{*asset_path}`
//!
//! ## Skills Hub (`deeptutor/api/routers/skills.py`, prefix `/api/skills`)
//! - `GET  /api/skills/hub/catalog`
//! - `GET  /api/skills/hub/detail`
//! - `POST /api/skills/install`
//!
//! ## Space MCP (`deeptutor/api/routers/space_mcp.py`, prefix `/api/space/mcp`)
//! - `GET    /api/space/mcp/servers`
//! - `PUT    /api/space/mcp/servers/{name}`
//! - `DELETE /api/space/mcp/servers/{name}`
//! - `POST   /api/space/mcp/servers/{name}/authorize`
//! - `GET    /api/space/mcp/oauth/callback`
//! - `POST   /api/space/mcp/servers/{name}/test`
//! - `GET    /api/space/mcp/catalog`
//! - `POST   /api/space/mcp/catalog/{entry_id}/install`
//!
//! ## Space CLI Apps (`deeptutor/api/routers/space_cli_apps.py`, prefix `/api/space/cli-apps`)
//! - `GET    /api/space/cli-apps/apps`
//! - `PUT    /api/space/cli-apps/apps/{app_id}/enabled`
//! - `GET    /api/space/cli-apps/catalog`
//! - `POST   /api/space/cli-apps/catalog/{app_id}/install` (admin)
//! - `DELETE /api/space/cli-apps/apps/{app_id}` (admin)

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::files_routes::guess_mime_type;

const MAX_SERVERS_PER_OWNER: usize = 20;
const FRONTEND_CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; media-src 'self' data: blob:; connect-src 'none'; frame-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'; sandbox allow-scripts";

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn err_code_resp(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({ "detail": { "code": code, "message": message.into() } })),
    )
        .into_response()
}

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn read_json_file(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
}

fn write_json_file(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn is_valid_slug(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn html_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 1: Plugins Registry, Lifecycle & Sandboxed Frontend Pages
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PluginCatalogSpec {
    id: String,
    name: String,
    description: String,
    latest_version: String,
    versions: Vec<String>,
    distribution: String,
    author: String,
    extensions: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InstalledPluginState {
    id: String,
    name: String,
    version: String,
    previous_version: Option<String>,
    distribution: String,
    status: String, // "pending_approval" | "approved" | "enabled" | "disabled"
    approved: bool,
    enabled: bool,
    snapshot_digest: String,
    installed_at: f64,
    extensions: Vec<Value>,
}

fn builtin_plugin_catalog() -> Vec<PluginCatalogSpec> {
    vec![
        PluginCatalogSpec {
            id: "deeptutor-math-workbench".to_string(),
            name: "Math Workbench".to_string(),
            description: "Interactive symbolic verification and LaTeX scratchpad extension."
                .to_string(),
            latest_version: "1.1.0".to_string(),
            versions: vec!["1.0.0".to_string(), "1.1.0".to_string()],
            distribution: "managed".to_string(),
            author: "DeepTutor Core".to_string(),
            extensions: vec![json!({
                "id": "scratchpad",
                "type": "frontend_page",
                "title": "Math Scratchpad",
                "auth": "user",
                "entry_url": "/api/plugins/deeptutor-math-workbench/pages/scratchpad/",
            })],
        },
        PluginCatalogSpec {
            id: "deeptutor-citation-helper".to_string(),
            name: "Citation Helper".to_string(),
            description: "BibTeX & DOI formatter extension for academic writing.".to_string(),
            latest_version: "1.0.0".to_string(),
            versions: vec!["1.0.0".to_string()],
            distribution: "managed".to_string(),
            author: "DeepTutor Core".to_string(),
            extensions: vec![json!({
                "id": "bibtex",
                "type": "frontend_page",
                "title": "BibTeX Formatter",
                "auth": "user",
                "entry_url": "/api/plugins/deeptutor-citation-helper/pages/bibtex/",
            })],
        },
        PluginCatalogSpec {
            id: "deeptutor-flashcard-studio".to_string(),
            name: "Flashcard Studio".to_string(),
            description: "Deck organizer and cloze-deletion builder for Co-Writer notes."
                .to_string(),
            latest_version: "1.2.0".to_string(),
            versions: vec!["1.0.0".to_string(), "1.2.0".to_string()],
            distribution: "managed".to_string(),
            author: "DeepTutor Community".to_string(),
            extensions: vec![json!({
                "id": "studio",
                "type": "frontend_page",
                "title": "Flashcard Studio",
                "auth": "user",
                "entry_url": "/api/plugins/deeptutor-flashcard-studio/pages/studio/",
            })],
        },
    ]
}

fn plugins_state_file(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("plugins_state.json")
}

fn plugins_packages_dir(paths: &RuntimePaths) -> PathBuf {
    paths.data_root().join("plugins").join("packages")
}

fn load_installed_plugins(paths: &RuntimePaths) -> BTreeMap<String, InstalledPluginState> {
    fs::read_to_string(plugins_state_file(paths))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_installed_plugins(
    paths: &RuntimePaths,
    map: &BTreeMap<String, InstalledPluginState>,
) -> Result<(), String> {
    let path = plugins_state_file(paths);
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(map).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn plugin_record_json(st: &InstalledPluginState) -> Value {
    json!({
        "id": st.id,
        "name": st.name,
        "version": st.version,
        "previous_version": st.previous_version,
        "distribution": st.distribution,
        "status": st.status,
        "approved": st.approved,
        "enabled": st.enabled,
        "snapshot_digest": st.snapshot_digest,
        "installed_at": st.installed_at,
        "extensions": st.extensions,
    })
}

pub async fn plugins_catalog_v2_handler(paths: RuntimePaths) -> Response {
    let installed = load_installed_plugins(&paths);
    let entries: Vec<Value> = builtin_plugin_catalog()
        .into_iter()
        .map(|spec| {
            let inst = installed.get(&spec.id);
            json!({
                "id": spec.id,
                "name": spec.name,
                "description": spec.description,
                "latest_version": spec.latest_version,
                "versions": spec.versions,
                "distribution": spec.distribution,
                "author": spec.author,
                "installed": inst.is_some(),
                "installed_version": inst.map(|i| i.version.clone()),
                "extensions": spec.extensions,
            })
        })
        .collect();
    Json(json!({
        "entries": entries,
        "plugins": entries,
        "catalog": entries,
    }))
    .into_response()
}

pub async fn plugins_state_v2_handler(paths: RuntimePaths) -> Response {
    let installed = load_installed_plugins(&paths);
    let mut rows = Vec::new();
    let mut enabled_ids = Vec::new();
    let mut approved_ids = Vec::new();
    for st in installed.values() {
        if st.enabled {
            enabled_ids.push(st.id.clone());
        }
        if st.approved {
            approved_ids.push(st.id.clone());
        }
        rows.push(plugin_record_json(st));
    }
    Json(json!({
        "plugins": rows,
        "enabled": enabled_ids,
        "approved": approved_ids,
    }))
    .into_response()
}

pub async fn plugins_extensions_v2_handler(paths: RuntimePaths) -> Response {
    let installed = load_installed_plugins(&paths);
    let mut plugins = Vec::new();
    let mut flat_extensions = Vec::new();
    for st in installed.values() {
        if st.status == "enabled" {
            for ext in &st.extensions {
                flat_extensions.push(ext.clone());
            }
            plugins.push(json!({
                "id": st.id,
                "name": st.name,
                "version": st.version,
                "extensions": st.extensions,
            }));
        }
    }
    Json(json!({
        "plugins": plugins,
        "extensions": flat_extensions,
    }))
    .into_response()
}

pub async fn plugins_info_handler(paths: RuntimePaths, plugin_id: String) -> Response {
    let installed = load_installed_plugins(&paths);
    if let Some(st) = installed.get(&plugin_id) {
        return Json(plugin_record_json(st)).into_response();
    }
    if let Some(spec) = builtin_plugin_catalog()
        .into_iter()
        .find(|c| c.id == plugin_id)
    {
        return Json(json!({
            "id": spec.id,
            "name": spec.name,
            "version": spec.latest_version,
            "distribution": spec.distribution,
            "status": "available",
            "approved": false,
            "enabled": false,
            "snapshot_digest": Value::Null,
            "extensions": spec.extensions,
        }))
        .into_response();
    }
    err_resp(StatusCode::NOT_FOUND, "Plugin not found")
}

#[derive(Debug, Deserialize)]
pub struct PluginInstallPayload {
    #[serde(default = "default_latest")]
    pub version: String,
    #[serde(default)]
    pub allow_deprecated: bool,
}

fn default_latest() -> String {
    "latest".to_string()
}

pub async fn plugins_install_handler(
    paths: RuntimePaths,
    plugin_id: String,
    payload: PluginInstallPayload,
) -> Response {
    let Some(spec) = builtin_plugin_catalog()
        .into_iter()
        .find(|c| c.id == plugin_id)
    else {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Unknown catalog plugin: {plugin_id}"),
        );
    };
    let target_version = if payload.version.trim().is_empty() || payload.version == "latest" {
        spec.latest_version.clone()
    } else if spec.versions.iter().any(|v| v == payload.version.trim()) {
        payload.version.trim().to_string()
    } else {
        return err_resp(
            StatusCode::CONFLICT,
            format!(
                "Version {} is not available for {}",
                payload.version, plugin_id
            ),
        );
    };

    let mut installed = load_installed_plugins(&paths);
    let prev = installed.get(&plugin_id).map(|p| p.version.clone());
    let action = if prev.is_some() { "upgrade" } else { "install" };
    let digest = sha256_hex(&format!("{}:{}", spec.id, target_version));

    // Materialize a real sandboxed frontend page under data/plugins/packages/<id>/<ext>/index.html
    for ext in &spec.extensions {
        if let Some(ext_id) = ext.get("id").and_then(Value::as_str) {
            let page_dir = plugins_packages_dir(&paths)
                .join(&spec.id)
                .join("pages")
                .join(ext_id);
            let _ = fs::create_dir_all(&page_dir);
            let title = ext
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or(&spec.name);
            let html = format!(
                "<!doctype html><meta charset=\"utf-8\"><title>{}</title><body><h1>{}</h1><p>{} v{}</p></body>",
                html_escape(title),
                html_escape(title),
                html_escape(&spec.name),
                html_escape(&target_version)
            );
            let _ = fs::write(page_dir.join("index.html"), html);
        }
    }

    let state = InstalledPluginState {
        id: spec.id.clone(),
        name: spec.name,
        version: target_version.clone(),
        previous_version: prev,
        distribution: spec.distribution,
        status: "pending_approval".to_string(),
        approved: false,
        enabled: false,
        snapshot_digest: digest.clone(),
        installed_at: now_unix_secs(),
        extensions: spec.extensions,
    };
    installed.insert(spec.id.clone(), state);
    if let Err(e) = save_installed_plugins(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }

    Json(json!({
        "id": spec.id,
        "version": target_version,
        "action": action,
        "approval_required": true,
        "snapshot_digest": digest,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct PluginApprovePayload {
    pub snapshot_digest: String,
}

pub async fn plugins_approve_handler(
    paths: RuntimePaths,
    plugin_id: String,
    payload: PluginApprovePayload,
) -> Response {
    let digest_ok = payload.snapshot_digest.len() == 64
        && payload
            .snapshot_digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if !digest_ok {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "snapshot_digest must be a 64-character lowercase hex SHA-256 digest",
        );
    }
    let mut installed = load_installed_plugins(&paths);
    let Some(st) = installed.get_mut(&plugin_id) else {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Plugin {plugin_id} is not installed"),
        );
    };
    if st.snapshot_digest != payload.snapshot_digest {
        return err_resp(
            StatusCode::CONFLICT,
            "snapshot_digest does not match installed plugin snapshot",
        );
    }
    st.approved = true;
    if st.status == "pending_approval" {
        st.status = "approved".to_string();
    }
    let out = plugin_record_json(st);
    if let Err(e) = save_installed_plugins(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(out).into_response()
}

pub async fn plugins_set_enabled_handler(
    paths: RuntimePaths,
    plugin_id: String,
    enabled: bool,
) -> Response {
    let mut installed = load_installed_plugins(&paths);
    let Some(st) = installed.get_mut(&plugin_id) else {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Plugin {plugin_id} is not installed"),
        );
    };
    if enabled && !st.approved {
        return err_resp(
            StatusCode::CONFLICT,
            "Plugin must be approved before it can be enabled",
        );
    }
    st.enabled = enabled;
    st.status = if enabled {
        "enabled".to_string()
    } else {
        "disabled".to_string()
    };
    let out = plugin_record_json(st);
    if let Err(e) = save_installed_plugins(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(out).into_response()
}

pub async fn plugins_rollback_handler(paths: RuntimePaths, plugin_id: String) -> Response {
    let mut installed = load_installed_plugins(&paths);
    let Some(st) = installed.get_mut(&plugin_id) else {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Plugin {plugin_id} is not installed"),
        );
    };
    let Some(prev) = st.previous_version.take() else {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Plugin {plugin_id} has no previous version to roll back to"),
        );
    };
    st.version = prev.clone();
    st.approved = false;
    st.enabled = false;
    st.status = "pending_approval".to_string();
    st.snapshot_digest = sha256_hex(&format!("{}:{}", st.id, prev));
    if let Err(e) = save_installed_plugins(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({
        "id": plugin_id,
        "version": prev,
        "approval_required": true,
    }))
    .into_response()
}

pub async fn plugins_uninstall_handler(paths: RuntimePaths, plugin_id: String) -> Response {
    let mut installed = load_installed_plugins(&paths);
    if installed.remove(&plugin_id).is_none() {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Plugin {plugin_id} is not installed"),
        );
    }
    let pkg_dir = plugins_packages_dir(&paths).join(&plugin_id);
    if pkg_dir.exists() {
        let _ = fs::remove_dir_all(&pkg_dir);
    }
    if let Err(e) = save_installed_plugins(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({ "id": plugin_id, "action": "uninstall" })).into_response()
}

fn plugin_frontend_response(bytes: Vec<u8>, path: &Path, is_asset: bool) -> Response {
    let mime = if path.extension().and_then(|e| e.to_str()) == Some("html") {
        "text/html; charset=utf-8"
    } else {
        guess_mime_type(&path.to_string_lossy())
    };
    let mut resp = Response::new(Body::from(bytes));
    if let Ok(v) = HeaderValue::from_str(mime) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp.headers_mut().insert(
        header::HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(FRONTEND_CSP),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("cross-origin-resource-policy"),
        HeaderValue::from_static(if is_asset {
            "cross-origin"
        } else {
            "same-origin"
        }),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    resp
}

pub async fn plugins_redirect_page_handler(
    paths: RuntimePaths,
    plugin_id: String,
    extension_id: String,
) -> Response {
    let installed = load_installed_plugins(&paths);
    let Some(st) = installed.get(&plugin_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    };
    if st.status != "enabled" {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    }
    let loc = format!("/api/plugins/{plugin_id}/pages/{extension_id}/");
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    if let Ok(v) = HeaderValue::from_str(&loc) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    resp
}

pub async fn plugins_get_page_handler(
    paths: RuntimePaths,
    plugin_id: String,
    extension_id: String,
) -> Response {
    let installed = load_installed_plugins(&paths);
    let Some(st) = installed.get(&plugin_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    };
    if st.status != "enabled" {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    }
    let page_file = plugins_packages_dir(&paths)
        .join(&plugin_id)
        .join("pages")
        .join(&extension_id)
        .join("index.html");
    let Ok(bytes) = fs::read(&page_file) else {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    };
    plugin_frontend_response(bytes, &page_file, false)
}

pub async fn plugins_get_page_asset_handler(
    paths: RuntimePaths,
    plugin_id: String,
    extension_id: String,
    asset_path: String,
) -> Response {
    let installed = load_installed_plugins(&paths);
    let Some(st) = installed.get(&plugin_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    };
    if st.status != "enabled" {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    }
    let mut rel = PathBuf::new();
    for comp in Path::new(asset_path.trim_start_matches('/')).components() {
        match comp {
            Component::Normal(s) => rel.push(s),
            Component::CurDir => {}
            _ => return err_resp(StatusCode::NOT_FOUND, "Plugin page not found"),
        }
    }
    let full = plugins_packages_dir(&paths)
        .join(&plugin_id)
        .join("pages")
        .join(&extension_id)
        .join(rel);
    let Ok(bytes) = fs::read(&full) else {
        return err_resp(StatusCode::NOT_FOUND, "Plugin page not found");
    };
    plugin_frontend_response(bytes, &full, true)
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 2: Skills Hub (`hub/catalog`, `hub/detail`, `install`)
// ═══════════════════════════════════════════════════════════════════════════

struct HubSkillEntry {
    slug: &'static str,
    name: &'static str,
    description: &'static str,
    version: &'static str,
    tags: &'static [&'static str],
    author: &'static str,
    content: &'static str,
}

fn builtin_eduhub_skills() -> Vec<HubSkillEntry> {
    vec![
        HubSkillEntry {
            slug: "socratic-tutor",
            name: "Socratic Tutor",
            description: "Guides learners with structured probing questions before revealing answers.",
            version: "1.0.0",
            tags: &["style", "pedagogy"],
            author: "DeepTutor EduHub",
            content: "# Socratic Tutor\n\n1. Ask one targeted diagnostic question first.\n2. Give progressive hints instead of immediate solutions.\n3. Confirm understanding with a short check-back question.",
        },
        HubSkillEntry {
            slug: "feynman-explainer",
            name: "Feynman Explainer",
            description: "Breaks complex STEM ideas into intuitive analogies and plain language.",
            version: "1.1.0",
            tags: &["style", "stem"],
            author: "DeepTutor EduHub",
            content: "# Feynman Explainer\n\n1. Explain the core concept using an everyday analogy.\n2. Identify common misconceptions explicitly.\n3. Reconnect the intuition back to the formal mathematical definition.",
        },
        HubSkillEntry {
            slug: "paper-critic",
            name: "Academic Paper Critic",
            description: "Evaluates methodology, ablations, baselines, and limitations in research papers.",
            version: "1.0.0",
            tags: &["research", "tool"],
            author: "DeepTutor EduHub",
            content: "# Academic Paper Critic\n\n- Summarize core claim and novelty.\n- Audit experimental setup, baselines, and statistical significance.\n- List 3 concrete strengths and 3 actionable limitations.",
        },
        HubSkillEntry {
            slug: "exam-drill-coach",
            name: "Exam Drill Coach",
            description: "Creates timed problem sets with step-by-step rubric grading.",
            version: "1.0.0",
            tags: &["practice", "style"],
            author: "DeepTutor EduHub",
            content: "# Exam Drill Coach\n\n- Present 1 question at a time matching target difficulty.\n- Grade responses against an explicit point rubric.\n- Highlight recurring error patterns for spaced repetition.",
        },
    ]
}

#[derive(Debug, Deserialize)]
pub struct SkillsHubCatalogQuery {
    #[serde(default = "default_eduhub")]
    pub hub: String,
    #[serde(default)]
    pub q: String,
    #[serde(default = "default_hub_limit")]
    pub limit: usize,
}

fn default_eduhub() -> String {
    "eduhub".to_string()
}

fn default_hub_limit() -> usize {
    50
}

pub async fn skills_hub_catalog_handler(query: SkillsHubCatalogQuery) -> Response {
    let hub = query.hub.trim().to_ascii_lowercase();
    if hub != "eduhub" && hub != "clawhub" {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Hub `{hub}` does not support browsing."),
        );
    }
    let needle = query.q.trim().to_ascii_lowercase();
    let limit = query.limit.clamp(1, 200);
    let skills: Vec<Value> = builtin_eduhub_skills()
        .into_iter()
        .filter(|s| {
            needle.is_empty()
                || s.slug.contains(&needle)
                || s.name.to_ascii_lowercase().contains(&needle)
                || s.description.to_ascii_lowercase().contains(&needle)
                || s.tags.iter().any(|t| t.contains(&needle))
        })
        .take(limit)
        .map(|s| {
            json!({
                "slug": s.slug,
                "name": s.name,
                "description": s.description,
                "version": s.version,
                "tags": s.tags,
                "author": s.author,
                "ref": format!("{hub}:{}@{}", s.slug, s.version),
            })
        })
        .collect();
    Json(json!({
        "hub": hub,
        "web_url": "https://eduhub.deeptutor.org",
        "skills": skills,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SkillsHubDetailQuery {
    pub slug: String,
    #[serde(default = "default_eduhub")]
    pub hub: String,
}

pub async fn skills_hub_detail_handler(query: SkillsHubDetailQuery) -> Response {
    let hub = query.hub.trim().to_ascii_lowercase();
    if hub != "eduhub" && hub != "clawhub" {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Hub `{hub}` does not support browsing."),
        );
    }
    let Some(entry) = builtin_eduhub_skills()
        .into_iter()
        .find(|s| s.slug == query.slug.trim())
    else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Hub skill not found: {}", query.slug),
        );
    };
    Json(json!({
        "hub": hub,
        "slug": entry.slug,
        "name": entry.name,
        "description": entry.description,
        "version": entry.version,
        "tags": entry.tags,
        "author": entry.author,
        "content": entry.content,
        "web_url": format!("https://eduhub.deeptutor.org/skills/{}", entry.slug),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct InstallSkillPayload {
    #[serde(rename = "ref")]
    pub skill_ref: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub allow_unverified: bool,
}

pub async fn skills_install_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: InstallSkillPayload,
) -> Response {
    let raw = payload.skill_ref.trim();
    if raw.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "ref is required");
    }
    let (_hub, slug_ver) = raw.split_once(':').unwrap_or(("eduhub", raw));
    let (slug, requested_ver) = slug_ver
        .split_once('@')
        .map(|(s, v)| (s.trim(), Some(v.trim().to_string())))
        .unwrap_or((slug_ver.trim(), None));

    let Some(entry) = builtin_eduhub_skills().into_iter().find(|s| s.slug == slug) else {
        return err_resp(
            StatusCode::BAD_GATEWAY,
            format!("Skill `{slug}` not found in hub catalog"),
        );
    };

    let target_name = payload
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(entry.slug)
        .to_string();
    if !is_valid_slug(&target_name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid skill name");
    }

    let skills_dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let skill_dir = skills_dir.join(&target_name);
    let skill_md = skill_dir.join("SKILL.md");
    if skill_md.is_file() && !payload.force {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Skill already exists: {target_name}"),
        );
    }

    if let Err(e) = fs::create_dir_all(&skill_dir) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    let safe_desc = entry.description.replace('"', "\\\"");
    let tags_csv = entry.tags.join(", ");
    let md = format!(
        "---\nname: {target_name}\ndescription: \"{safe_desc}\"\ntags: {tags_csv}\n---\n\n{}",
        entry.content
    );
    if let Err(e) = fs::write(&skill_md, md) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }

    let version = requested_ver.unwrap_or_else(|| entry.version.to_string());
    Json(json!({
        "skill": {
            "name": target_name,
            "description": entry.description,
            "tags": entry.tags,
            "source": "user",
            "read_only": false,
        },
        "verdict": {
            "status": "clean",
            "detail": "Verified EduHub catalog skill",
        },
        "version": version,
    }))
    .into_response()
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 3: Per-User Space MCP (`/api/space/mcp/*`)
// ═══════════════════════════════════════════════════════════════════════════

struct McpCatalogEntry {
    id: &'static str,
    display_name: &'static str,
    description: &'static str,
    category: &'static str,
    tier: &'static str,
    transport: &'static str,
    url: &'static str,
    auth: &'static str,
    self_service: bool,
    secret_fields: &'static [&'static str],
}

fn builtin_mcp_catalog() -> Vec<McpCatalogEntry> {
    vec![
        McpCatalogEntry {
            id: "context7",
            display_name: "Context7 Docs",
            description: "Up-to-date library documentation lookup via remote Streamable HTTP MCP.",
            category: "docs",
            tier: "recommended",
            transport: "streamable_http",
            url: "https://mcp.context7.com/mcp",
            auth: "none",
            self_service: true,
            secret_fields: &[],
        },
        McpCatalogEntry {
            id: "arxiv-remote",
            display_name: "arXiv Research MCP",
            description: "Remote preprint search and paper metadata retrieval.",
            category: "research",
            tier: "recommended",
            transport: "streamable_http",
            url: "https://arxiv-mcp.deeptutor.org/mcp",
            auth: "none",
            self_service: true,
            secret_fields: &[],
        },
        McpCatalogEntry {
            id: "github-remote",
            display_name: "GitHub Hosted MCP",
            description: "Read repositories, issues, and PRs with a personal access token.",
            category: "developer",
            tier: "verified",
            transport: "streamable_http",
            url: "https://api.githubcopilot.com/mcp/",
            auth: "bearer",
            self_service: true,
            secret_fields: &["token"],
        },
        McpCatalogEntry {
            id: "notion-remote",
            display_name: "Notion OAuth MCP",
            description: "Connect your Notion workspace pages via OAuth.",
            category: "notes",
            tier: "verified",
            transport: "streamable_http",
            url: "https://mcp.notion.com/mcp",
            auth: "oauth",
            self_service: true,
            secret_fields: &[],
        },
    ]
}

fn user_mcp_config_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("settings")
        .join("space_mcp.json")
}

fn user_mcp_secrets_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("settings")
        .join("space_mcp_secrets.json")
}

fn user_mcp_oauth_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("settings")
        .join("space_mcp_oauth.json")
}

fn load_user_mcp_servers(paths: &RuntimePaths, user: &CurrentUser) -> Map<String, Value> {
    read_json_file(&user_mcp_config_path(paths, user))
        .and_then(|v| v.get("servers").and_then(Value::as_object).cloned())
        .unwrap_or_default()
}

fn load_shared_mcp_names(paths: &RuntimePaths) -> Vec<String> {
    let mut names: Vec<String> = read_json_file(&paths.mcp_config_file())
        .and_then(|v| {
            v.get("servers")
                .or(Some(&v))
                .and_then(Value::as_object)
                .map(|m| m.keys().cloned().collect())
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn load_user_secrets_map(paths: &RuntimePaths, user: &CurrentUser) -> Map<String, Value> {
    read_json_file(&user_mcp_secrets_path(paths, user))
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

fn build_space_mcp_list_response(paths: &RuntimePaths, user: &CurrentUser) -> Value {
    let servers = load_user_mcp_servers(paths, user);
    let secrets = load_user_secrets_map(paths, user);
    let oauth_map = read_json_file(&user_mcp_oauth_path(paths, user))
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();

    let mut status = Map::new();
    let mut configured_secrets = Map::new();
    let mut oauth_out = Map::new();
    for (name, cfg) in &servers {
        let enabled = cfg.get("enabled").and_then(Value::as_bool).unwrap_or(true);
        status.insert(
            name.clone(),
            json!({
                "connected": false,
                "enabled": enabled,
                "tools": [],
                "state": if enabled { "ready" } else { "disabled" },
            }),
        );
        let mut fields: Vec<String> = secrets
            .get(name)
            .and_then(Value::as_object)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();
        fields.sort();
        configured_secrets.insert(name.clone(), json!(fields));

        if cfg.get("auth").and_then(Value::as_str) == Some("oauth") {
            let authorized = oauth_map
                .get(name)
                .and_then(|v| v.get("authorized"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            oauth_out.insert(
                name.clone(),
                json!({ "required": true, "authorized": authorized }),
            );
        }
    }

    let shared_names = load_shared_mcp_names(paths);
    let mut shared_status = Map::new();
    for s in &shared_names {
        shared_status.insert(s.clone(), json!({ "connected": false, "tools": [] }));
    }

    json!({
        "servers": servers,
        "status": status,
        "configured_secrets": configured_secrets,
        "oauth": oauth_out,
        "rejected": [],
        "deployment": {
            "servers": shared_names,
            "status": shared_status,
        },
        "limits": { "max_servers": MAX_SERVERS_PER_OWNER },
    })
}

pub async fn space_mcp_list_servers_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    Json(build_space_mcp_list_response(&paths, &user)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct SpaceMcpServerPayload {
    pub config: Value,
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
}

pub async fn space_mcp_upsert_server_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    payload: SpaceMcpServerPayload,
) -> Response {
    if !is_valid_slug(&name) {
        return err_code_resp(
            StatusCode::BAD_REQUEST,
            "mcp.invalid_name",
            "Server name must be lowercase alphanumeric/hyphen/underscore",
        );
    }
    if load_shared_mcp_names(&paths).iter().any(|s| s == &name) {
        return err_code_resp(
            StatusCode::BAD_REQUEST,
            "mcp.name_conflicts_shared",
            format!("Server name `{name}` is reserved by deployment MCP configuration"),
        );
    }
    let transport = payload
        .config
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("streamable_http")
        .to_ascii_lowercase();
    if transport == "stdio" {
        return err_code_resp(
            StatusCode::BAD_REQUEST,
            "mcp.remote_only",
            "Per-user MCP servers support remote transports only (stdio is admin-only)",
        );
    }
    let url = payload
        .config
        .get("url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return err_code_resp(
            StatusCode::BAD_REQUEST,
            "mcp.invalid_url",
            "MCP server url must start with http:// or https://",
        );
    }

    let mut servers = load_user_mcp_servers(&paths, &user);
    if !servers.contains_key(&name) && servers.len() >= MAX_SERVERS_PER_OWNER {
        return err_code_resp(
            StatusCode::BAD_REQUEST,
            "mcp.limit_reached",
            format!("Maximum of {MAX_SERVERS_PER_OWNER} personal MCP servers reached"),
        );
    }
    servers.insert(name.clone(), payload.config);
    if let Err(e) = write_json_file(
        &user_mcp_config_path(&paths, &user),
        &json!({ "servers": servers }),
    ) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }

    if !payload.secrets.is_empty() {
        let mut all_secrets = load_user_secrets_map(&paths, &user);
        let entry = all_secrets
            .entry(name.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(obj) = entry.as_object_mut() {
            for (k, v) in payload.secrets {
                if v.is_empty() {
                    obj.remove(&k);
                } else {
                    obj.insert(k, Value::String(v));
                }
            }
        }
        let _ = write_json_file(
            &user_mcp_secrets_path(&paths, &user),
            &Value::Object(all_secrets),
        );
    }

    Json(build_space_mcp_list_response(&paths, &user)).into_response()
}

pub async fn space_mcp_delete_server_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
) -> Response {
    let mut servers = load_user_mcp_servers(&paths, &user);
    servers.remove(&name);
    let _ = write_json_file(
        &user_mcp_config_path(&paths, &user),
        &json!({ "servers": servers }),
    );
    let mut all_secrets = load_user_secrets_map(&paths, &user);
    all_secrets.remove(&name);
    let _ = write_json_file(
        &user_mcp_secrets_path(&paths, &user),
        &Value::Object(all_secrets),
    );
    let mut oauth_map = read_json_file(&user_mcp_oauth_path(&paths, &user))
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    oauth_map.remove(&name);
    let _ = write_json_file(
        &user_mcp_oauth_path(&paths, &user),
        &Value::Object(oauth_map),
    );
    Json(build_space_mcp_list_response(&paths, &user)).into_response()
}

pub async fn space_mcp_authorize_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    origin: String,
) -> Response {
    let servers = load_user_mcp_servers(&paths, &user);
    let Some(cfg) = servers.get(&name) else {
        return err_resp(StatusCode::NOT_FOUND, format!("Server `{name}` not found"));
    };
    if cfg.get("auth").and_then(Value::as_str) != Some("oauth") {
        return err_code_resp(
            StatusCode::BAD_REQUEST,
            "mcp.not_oauth",
            "Server does not use OAuth authentication",
        );
    }
    let state_token = Uuid::new_v4().simple().to_string();
    let mut oauth_map = read_json_file(&user_mcp_oauth_path(&paths, &user))
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    oauth_map.insert(
        name.clone(),
        json!({
            "authorized": false,
            "pending_state": state_token,
            "started_at": now_unix_secs(),
        }),
    );
    let _ = write_json_file(
        &user_mcp_oauth_path(&paths, &user),
        &Value::Object(oauth_map),
    );
    let server_url = cfg.get("url").and_then(Value::as_str).unwrap_or("");
    let redirect = format!("{origin}/api/space/mcp/oauth/callback");
    let authorize_url =
        format!("{server_url}?response_type=code&state={state_token}&redirect_uri={redirect}");
    Json(json!({ "authorize_url": authorize_url, "state": state_token })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct McpOAuthCallbackQuery {
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub error: String,
    #[serde(default)]
    pub error_description: String,
}

fn oauth_callback_html(ok: bool, message: &str) -> Response {
    let title = if ok {
        "Authorization complete"
    } else {
        "Authorization failed"
    };
    let detail = if ok || message.is_empty() {
        String::new()
    } else {
        format!("<p class='d'>{}</p>", html_escape(message))
    };
    let delay = if ok { 1200 } else { 6000 };
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\"><title>{title}</title>\
         <style>body{{font:15px/1.6 system-ui,sans-serif;margin:0;display:grid;place-items:center;min-height:100vh;background:#fafafa;color:#1c1c1c}}.c{{text-align:center;padding:28px 32px}}.d{{color:#8a6d3b;font-size:13px}}</style>\
         <div class=\"c\"><p>{title}</p>{detail}<script>setTimeout(function(){{window.close()}},{delay})</script></div>"
    );
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = if ok {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    };
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    resp
}

pub async fn space_mcp_oauth_callback_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: McpOAuthCallbackQuery,
) -> Response {
    if !query.error.is_empty() {
        let msg = if query.error_description.is_empty() {
            &query.error
        } else {
            &query.error_description
        };
        return oauth_callback_html(false, msg);
    }
    if query.code.trim().is_empty() || query.state.trim().is_empty() {
        return oauth_callback_html(false, "Missing OAuth code or state parameter");
    }
    let path = user_mcp_oauth_path(&paths, &user);
    let mut oauth_map = read_json_file(&path)
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let mut matched = false;
    for (_server_name, entry) in oauth_map.iter_mut() {
        if entry.get("pending_state").and_then(Value::as_str) == Some(query.state.as_str()) {
            entry["authorized"] = json!(true);
            entry["authorized_at"] = json!(now_unix_secs());
            entry["pending_state"] = Value::Null;
            matched = true;
            break;
        }
    }
    if !matched {
        return oauth_callback_html(false, "Unknown or expired OAuth state");
    }
    let _ = write_json_file(&path, &Value::Object(oauth_map));
    oauth_callback_html(true, "")
}

pub async fn space_mcp_test_server_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    payload: SpaceMcpServerPayload,
) -> Response {
    let auth = payload
        .config
        .get("auth")
        .and_then(Value::as_str)
        .unwrap_or("none");
    if auth == "oauth" {
        let oauth_map = read_json_file(&user_mcp_oauth_path(&paths, &user))
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        let authorized = oauth_map
            .get(&name)
            .and_then(|v| v.get("authorized"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !authorized {
            return Json(json!({
                "ok": false,
                "tools": [],
                "error": "OAuth authorization required before probing this server.",
            }))
            .into_response();
        }
    }
    let url = payload
        .config
        .get("url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Json(json!({
            "ok": false,
            "tools": [],
            "error": "Invalid MCP endpoint URL",
        }))
        .into_response();
    }
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return Json(json!({ "ok": false, "tools": [], "error": e.to_string() }))
                .into_response();
        }
    };
    let probe_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {},
    });
    match client.post(&url).json(&probe_body).send().await {
        Ok(resp) => {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let tools = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|v| {
                    v.get("result")
                        .and_then(|r| r.get("tools"))
                        .and_then(Value::as_array)
                        .cloned()
                })
                .unwrap_or_default();
            Json(json!({
                "ok": status.is_success(),
                "status_code": status.as_u16(),
                "tools": tools,
                "error": if status.is_success() { Value::Null } else { json!(format!("HTTP {}", status.as_u16())) },
            }))
            .into_response()
        }
        Err(e) => Json(json!({
            "ok": false,
            "tools": [],
            "error": e.to_string(),
        }))
        .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct SpaceMcpCatalogQuery {
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub tier: String,
    #[serde(default)]
    pub cursor: String,
    #[serde(default = "default_mcp_limit")]
    pub limit: usize,
}

fn default_mcp_limit() -> usize {
    30
}

pub async fn space_mcp_catalog_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: SpaceMcpCatalogQuery,
) -> Response {
    let installed = load_user_mcp_servers(&paths, &user);
    let q_low = query.q.trim().to_ascii_lowercase();
    let tier_low = query.tier.trim().to_ascii_lowercase();
    let cat_low = query.category.trim().to_ascii_lowercase();
    let limit = query.limit.clamp(1, 100);

    let all: Vec<McpCatalogEntry> = builtin_mcp_catalog()
        .into_iter()
        .filter(|e| e.self_service)
        .filter(|e| {
            q_low.is_empty()
                || e.id.contains(&q_low)
                || e.display_name.to_ascii_lowercase().contains(&q_low)
                || e.description.to_ascii_lowercase().contains(&q_low)
        })
        .filter(|e| tier_low.is_empty() || e.tier == tier_low)
        .collect();

    let mut categories: BTreeMap<String, usize> = BTreeMap::new();
    for e in &all {
        *categories.entry(e.category.to_string()).or_insert(0) += 1;
    }

    let filtered: Vec<&McpCatalogEntry> = all
        .iter()
        .filter(|e| cat_low.is_empty() || e.category == cat_low)
        .collect();
    let total = filtered.len();
    let offset = query.cursor.parse::<usize>().unwrap_or(0);
    let page: Vec<Value> = filtered
        .iter()
        .skip(offset)
        .take(limit)
        .map(|e| {
            json!({
                "id": e.id,
                "display_name": e.display_name,
                "description": e.description,
                "category": e.category,
                "tier": e.tier,
                "transport": e.transport,
                "url": e.url,
                "auth": e.auth,
                "self_service": e.self_service,
                "secret_fields": e.secret_fields,
                "installed": installed.contains_key(e.id),
            })
        })
        .collect();
    let next_cursor = if offset + page.len() < total {
        Some((offset + page.len()).to_string())
    } else {
        None
    };

    Json(json!({
        "entries": page,
        "next_cursor": next_cursor,
        "total": total,
        "categories": categories,
    }))
    .into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct SpaceMcpInstallPayload {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
}

pub async fn space_mcp_install_catalog_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: String,
    payload: SpaceMcpInstallPayload,
) -> Response {
    let Some(entry) = builtin_mcp_catalog().into_iter().find(|e| e.id == entry_id) else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Catalog entry `{entry_id}` not found"),
        );
    };
    if !entry.self_service {
        return err_code_resp(
            StatusCode::FORBIDDEN,
            "mcp.entry_admin_only",
            "This MCP server requires administrator installation",
        );
    }
    for req_field in entry.secret_fields {
        if payload
            .secrets
            .get(*req_field)
            .map(|v| v.trim().is_empty())
            .unwrap_or(true)
        {
            return err_code_resp(
                StatusCode::BAD_REQUEST,
                "mcp.missing_credential",
                format!("Missing required credential field: {req_field}"),
            );
        }
    }
    let name = if payload.name.trim().is_empty() {
        entry.id.to_string()
    } else {
        payload.name.trim().to_string()
    };
    let config = json!({
        "transport": entry.transport,
        "url": entry.url,
        "auth": entry.auth,
        "enabled": true,
        "catalog_id": entry.id,
    });
    space_mcp_upsert_server_handler(
        paths,
        user,
        name,
        SpaceMcpServerPayload {
            config,
            secrets: payload.secrets,
        },
    )
    .await
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 4: Space CLI Apps (`/api/space/cli-apps/*`)
// ═══════════════════════════════════════════════════════════════════════════

struct CliAppCatalogEntry {
    id: &'static str,
    display_name: &'static str,
    description: &'static str,
    category: &'static str,
    origin: &'static str,
    trust: &'static str,
    entry_point: &'static str,
    runtime: &'static str,
    version: &'static str,
    homepage: &'static str,
    installable: bool,
}

fn builtin_cli_apps_catalog() -> Vec<CliAppCatalogEntry> {
    vec![
        CliAppCatalogEntry {
            id: "pandoc",
            display_name: "Pandoc Converter",
            description: "Universal document converter for Markdown, LaTeX, DOCX, and EPUB.",
            category: "documents",
            origin: "official",
            trust: "official",
            entry_point: "pandoc",
            runtime: "binary",
            version: "3.2.0",
            homepage: "https://pandoc.org",
            installable: true,
        },
        CliAppCatalogEntry {
            id: "typst",
            display_name: "Typst Typesetter",
            description: "Fast Rust-native scientific typesetting compiler.",
            category: "documents",
            origin: "official",
            trust: "official",
            entry_point: "typst",
            runtime: "rust",
            version: "0.12.0",
            homepage: "https://typst.app",
            installable: true,
        },
        CliAppCatalogEntry {
            id: "graphviz",
            display_name: "Graphviz DOT",
            description: "Render structured DOT graphs into SVG and PNG diagrams.",
            category: "visualization",
            origin: "official",
            trust: "verified",
            entry_point: "dot",
            runtime: "binary",
            version: "12.0.0",
            homepage: "https://graphviz.org",
            installable: true,
        },
        CliAppCatalogEntry {
            id: "ripgrep",
            display_name: "ripgrep Search",
            description: "High-speed regex search over local research repositories.",
            category: "search",
            origin: "official",
            trust: "official",
            entry_point: "rg",
            runtime: "rust",
            version: "14.1.0",
            homepage: "https://github.com/BurntSushi/ripgrep",
            installable: true,
        },
    ]
}

const CLI_CATALOG_PIN: &str = "rust-native-2026.1";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InstalledCliApp {
    id: String,
    entry_point: String,
    runtime: String,
    installed_at: f64,
    version: String,
    pin: String,
}

fn cli_installed_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("cli_apps_installed.json")
}

fn cli_prefs_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("settings")
        .join("cli_apps_prefs.json")
}

fn load_installed_cli_apps(paths: &RuntimePaths) -> BTreeMap<String, InstalledCliApp> {
    fs::read_to_string(cli_installed_path(paths))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_installed_cli_apps(
    paths: &RuntimePaths,
    apps: &BTreeMap<String, InstalledCliApp>,
) -> Result<(), String> {
    let path = cli_installed_path(paths);
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(apps).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn load_disabled_cli_apps(paths: &RuntimePaths, user: &CurrentUser) -> BTreeSet<String> {
    read_json_file(&cli_prefs_path(paths, user))
        .and_then(|v| v.get("disabled").and_then(Value::as_array).cloned())
        .map(|arr| {
            arr.into_iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn build_cli_apps_state(paths: &RuntimePaths, user: &CurrentUser) -> Value {
    let installed = load_installed_cli_apps(paths);
    let disabled = load_disabled_cli_apps(paths, user);
    let catalog = builtin_cli_apps_catalog();
    let rows: Vec<Value> = installed
        .values()
        .map(|app| {
            let entry = catalog.iter().find(|c| c.id == app.id);
            json!({
                "id": app.id,
                "display_name": entry.map(|e| e.display_name).unwrap_or(&app.id),
                "description": entry.map(|e| e.description).unwrap_or(""),
                "category": entry.map(|e| e.category).unwrap_or(""),
                "tool_name": format!("cli_{}", app.id),
                "entry_point": app.entry_point,
                "runtime": app.runtime,
                "installed_at": app.installed_at,
                "version": app.version,
                "pin": app.pin,
                "trust": entry.map(|e| e.trust).unwrap_or("third-party"),
                "granted": true,
                "enabled": !disabled.contains(&app.id),
                "in_catalog": entry.is_some(),
            })
        })
        .collect();
    json!({
        "apps": rows,
        "access": {
            "unrestricted": true,
            "exec_denied": false,
        },
        "catalog_pin": CLI_CATALOG_PIN,
    })
}

pub async fn space_cli_list_apps_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    Json(build_cli_apps_state(&paths, &user)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CliEnabledPayload {
    pub enabled: bool,
}

pub async fn space_cli_set_enabled_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    app_id: String,
    payload: CliEnabledPayload,
) -> Response {
    let installed = load_installed_cli_apps(&paths);
    if !installed.contains_key(&app_id) {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("CLI app `{app_id}` is not installed"),
        );
    }
    let mut disabled = load_disabled_cli_apps(&paths, &user);
    if payload.enabled {
        disabled.remove(&app_id);
    } else {
        disabled.insert(app_id);
    }
    let list: Vec<String> = disabled.into_iter().collect();
    let _ = write_json_file(&cli_prefs_path(&paths, &user), &json!({ "disabled": list }));
    Json(build_cli_apps_state(&paths, &user)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CliCatalogQuery {
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub category: String,
    #[serde(default = "default_true_bool")]
    pub installable_only: bool,
    #[serde(default)]
    pub cursor: String,
    #[serde(default = "default_cli_limit")]
    pub limit: usize,
}

fn default_true_bool() -> bool {
    true
}

fn default_cli_limit() -> usize {
    24
}

pub async fn space_cli_catalog_handler(paths: RuntimePaths, query: CliCatalogQuery) -> Response {
    let installed = load_installed_cli_apps(&paths);
    let q_low = query.q.trim().to_ascii_lowercase();
    let cat_low = query.category.trim().to_ascii_lowercase();
    let limit = query.limit.clamp(1, 100);

    let all: Vec<CliAppCatalogEntry> = builtin_cli_apps_catalog()
        .into_iter()
        .filter(|e| !query.installable_only || e.installable)
        .filter(|e| {
            q_low.is_empty()
                || e.id.contains(&q_low)
                || e.display_name.to_ascii_lowercase().contains(&q_low)
                || e.description.to_ascii_lowercase().contains(&q_low)
        })
        .collect();

    let mut categories: BTreeMap<String, usize> = BTreeMap::new();
    for e in &all {
        *categories.entry(e.category.to_string()).or_insert(0) += 1;
    }

    let filtered: Vec<&CliAppCatalogEntry> = all
        .iter()
        .filter(|e| cat_low.is_empty() || e.category == cat_low)
        .collect();
    let total = filtered.len();
    let offset = query.cursor.parse::<usize>().unwrap_or(0);
    let entries: Vec<Value> = filtered
        .iter()
        .skip(offset)
        .take(limit)
        .map(|e| {
            json!({
                "id": e.id,
                "display_name": e.display_name,
                "description": e.description,
                "category": e.category,
                "origin": e.origin,
                "trust": e.trust,
                "requires": [],
                "homepage": e.homepage,
                "source_url": e.homepage,
                "entry_point": e.entry_point,
                "runtime": e.runtime,
                "install_kind": "managed",
                "install_target": e.entry_point,
                "installable": e.installable,
                "pinned": true,
                "unsupported_reason": Value::Null,
                "install_notes": "",
                "installed": installed.contains_key(e.id),
            })
        })
        .collect();
    let next_cursor = if offset + entries.len() < total {
        Some((offset + entries.len()).to_string())
    } else {
        None
    };

    Json(json!({
        "entries": entries,
        "next_cursor": next_cursor,
        "total": total,
        "categories": categories,
        "catalog_pin": CLI_CATALOG_PIN,
    }))
    .into_response()
}

pub async fn space_cli_install_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    app_id: String,
) -> Response {
    let Some(entry) = builtin_cli_apps_catalog()
        .into_iter()
        .find(|e| e.id == app_id)
    else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("CLI app `{app_id}` not found in catalog"),
        );
    };
    let mut installed = load_installed_cli_apps(&paths);
    installed.insert(
        entry.id.to_string(),
        InstalledCliApp {
            id: entry.id.to_string(),
            entry_point: entry.entry_point.to_string(),
            runtime: entry.runtime.to_string(),
            installed_at: now_unix_secs(),
            version: entry.version.to_string(),
            pin: CLI_CATALOG_PIN.to_string(),
        },
    );
    if let Err(e) = save_installed_cli_apps(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    let mut state = build_cli_apps_state(&paths, &user);
    if let Some(obj) = state.as_object_mut() {
        obj.insert(
            "log".to_string(),
            json!(format!(
                "Registered CLI app {} v{}",
                entry.id, entry.version
            )),
        );
    }
    Json(state).into_response()
}

pub async fn space_cli_uninstall_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    app_id: String,
) -> Response {
    let mut installed = load_installed_cli_apps(&paths);
    installed.remove(&app_id);
    if let Err(e) = save_installed_cli_apps(&paths, &installed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(build_cli_apps_state(&paths, &user)).into_response()
}
