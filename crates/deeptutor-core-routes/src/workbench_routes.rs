//! Phase 4A native Workbench & First-Paint handlers (zero-501 standalone `web/` support):
//! - `GET /api/capabilities/registered`
//! - `GET /api/tools`
//! - `GET /api/plugins/catalog`, `GET /api/plugins/state`, `GET /api/plugins/extensions`
//! - `/api/personas` CRUD (5 routes: list, get, create, update, delete)
//! - `/api/skills` & `/api/skills/tags/*` CRUD (9 routes)
//! - `/api/settings/mcp` CRUD (4 admin routes)

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::{
    ModuleCatalog, RuntimePaths, USER_TOGGLEABLE_TOOL_NAMES, interface_settings_path,
    load_ui_settings,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn is_valid_slug_name(raw: &str) -> bool {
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
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_valid_tag(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b' '))
}

// ── 1. Capabilities Registered ───────────────────────────────────────────

pub async fn list_registered_capabilities_handler(paths: RuntimePaths) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let catalog = ModuleCatalog::load(&paths)
            .or_else(|_| ModuleCatalog::load_embedded(false))
            .ok();
        let mut descriptors = Vec::new();
        if let Some(cat) = catalog {
            for module in cat.all_manifests().values() {
                for (cap_id, cap_val) in &module.capabilities {
                    let mut manifest = cap_val
                        .get("manifest")
                        .cloned()
                        .unwrap_or_else(|| json!({ "name": cap_id }));
                    if let Some(obj) = manifest.as_object_mut() {
                        obj.entry("name".to_string())
                            .or_insert_with(|| Value::String(cap_id.clone()));
                        obj.remove("request_schema");
                        obj.remove("kind");
                    }
                    descriptors.push(json!({
                        "id": cap_id,
                        "kind": "turn",
                        "available": true,
                        "manifest": manifest,
                        "config_schema": {},
                    }));
                }
            }
        }
        descriptors.sort_by(|a, b| {
            a["id"]
                .as_str()
                .unwrap_or("")
                .cmp(b["id"].as_str().unwrap_or(""))
        });
        descriptors
    })
    .await;

    match res {
        Ok(capabilities) => Json(json!({ "capabilities": capabilities })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 2. Built-in Tools Catalog ────────────────────────────────────────────

pub async fn list_builtin_tools_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let iface_path = interface_settings_path(&paths, &user.id, user.is_admin());
        let iface = load_ui_settings(&iface_path);
        let enabled_set: BTreeSet<String> = iface
            .get("enabled_optional_tools")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_else(|| {
                USER_TOGGLEABLE_TOOL_NAMES
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            });

        let specs: &[(&str, &str, &str, bool)] = &[
            (
                "brainstorm",
                "Breadth-first idea exploration with rationale.",
                "发散式头脑风暴与多角度思路探索。",
                true,
            ),
            (
                "web_search",
                "Search the public web with citations.",
                "联网搜索并返回引用来源。",
                true,
            ),
            (
                "paper_search",
                "Search arXiv preprints and academic papers.",
                "检索 arXiv 学术论文与预印本。",
                true,
            ),
            (
                "zotero_search",
                "Search a configured Zotero library.",
                "检索已配置的 Zotero 文献库。",
                true,
            ),
            (
                "reason",
                "Dedicated deep-reasoning LLM call.",
                "调用深度推理模型进行严谨推导。",
                true,
            ),
            (
                "geogebra_analysis",
                "Analyze math images into GeoGebra commands.",
                "解析数学图像并生成 GeoGebra 命令。",
                true,
            ),
            (
                "imagegen",
                "Generate educational illustrations and diagrams.",
                "生成教学配图与示意图。",
                true,
            ),
            (
                "videogen",
                "Generate short instructional video clips.",
                "生成教学短视频片段。",
                true,
            ),
            (
                "rag",
                "Hybrid BM25 + dense vector knowledge base retrieval.",
                "知识库混合检索（BM25 + 向量 RRF）。",
                false,
            ),
            (
                "web_fetch",
                "Fetch public web pages cleanly as Markdown.",
                "抓取公开网页并提取为 Markdown。",
                false,
            ),
            (
                "read_memory",
                "Read persisted learner memory notes.",
                "读取持久化学习者记忆文档。",
                false,
            ),
            (
                "write_memory",
                "Persist learner preferences and progress notes.",
                "写入学习者偏好与进度记忆。",
                false,
            ),
            (
                "ask_user",
                "Ask structured clarifying questions to the learner.",
                "向学习者发起结构化澄清提问。",
                false,
            ),
        ];

        let mut tools = Vec::with_capacity(specs.len());
        for &(name, desc_en, desc_zh, toggleable) in specs {
            let enabled = if toggleable {
                enabled_set.contains(name)
            } else {
                true
            };
            tools.push(json!({
                "name": name,
                "description": desc_en,
                "description_i18n": { "en": desc_en, "zh": desc_zh },
                "parameters": [],
                "hints": { "en": [], "zh": [] },
                "aliases": [],
                "toggleable": toggleable && USER_TOGGLEABLE_TOOL_NAMES.contains(&name),
                "enabled": enabled,
                "coming_soon": false,
                "capability": Value::Null,
                "available": true,
                "unavailable_reason": Value::Null,
            }));
        }
        tools
    })
    .await;

    match res {
        Ok(tools) => Json(json!({ "tools": tools })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 3. Plugins Introspection (Standalone-Safe) ───────────────────────────

pub async fn plugins_catalog_handler() -> Response {
    Json(json!({ "plugins": [], "catalog": [] })).into_response()
}

pub async fn plugins_state_handler() -> Response {
    Json(json!({ "plugins": {}, "enabled": [], "approved": [] })).into_response()
}

pub async fn plugins_extensions_handler() -> Response {
    Json(json!({ "extensions": [] })).into_response()
}

// ── 4. Personas CRUD (`PERSONA.md`) ──────────────────────────────────────

fn parse_frontmatter(raw: &str) -> (BTreeMap<String, String>, String) {
    let trimmed = raw.trim_start_matches('\u{feff}');
    if let Some(rest) = trimmed
        .strip_prefix("---\n")
        .or_else(|| trimmed.strip_prefix("---\r\n"))
        && let Some(end) = rest.find("\n---")
    {
        let fm_block = &rest[..end];
        let after = &rest[end + 4..];
        let body = after
            .strip_prefix("\r\n")
            .or_else(|| after.strip_prefix('\n'))
            .unwrap_or(after)
            .to_string();
        let mut map = BTreeMap::new();
        for line in fm_block.lines() {
            if let Some((k, v)) = line.split_once(':') {
                let key = k.trim().to_string();
                let val = v.trim().trim_matches('"').trim_matches('\'').to_string();
                if !key.is_empty() {
                    map.insert(key, val);
                }
            }
        }
        return (map, body);
    }
    (BTreeMap::new(), raw.to_string())
}

fn format_persona_md(name: &str, description: &str, body: &str) -> String {
    let safe_desc = description.replace('"', "\\\"");
    format!(
        "---\nname: {name}\ndescription: \"{safe_desc}\"\n---\n\n{}",
        body.trim()
    )
}

fn load_personas_in_dir(root: &Path, source: &str) -> Vec<(String, String, String, String)> {
    let Ok(rd) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut rows = Vec::new();
    for entry in rd.flatten() {
        let p = entry.path();
        if !p.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if !is_valid_slug_name(&name) {
            continue;
        }
        let md_path = p.join("PERSONA.md");
        if !md_path.is_file() {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(&md_path) {
            let (fm, body) = parse_frontmatter(&raw);
            let desc = fm.get("description").cloned().unwrap_or_default();
            rows.push((name, desc, body, source.to_string()));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

pub async fn list_personas_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let own_dir = paths.personas_dir_for_user(&user.id, user.is_admin());
    let admin_dir = paths.personas_dir_for_user("local-admin", true);
    let res = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        for (name, desc, _, src) in load_personas_in_dir(&own_dir, "user") {
            seen.insert(name.clone());
            out.push(json!({
                "name": name,
                "description": desc,
                "source": src,
                "read_only": false,
            }));
        }
        if own_dir != admin_dir {
            for (name, desc, _, _) in load_personas_in_dir(&admin_dir, "admin") {
                if seen.insert(name.clone()) {
                    out.push(json!({
                        "name": name,
                        "description": desc,
                        "source": "admin",
                        "read_only": true,
                    }));
                }
            }
        }
        out
    })
    .await;

    match res {
        Ok(personas) => Json(json!({ "personas": personas })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_persona_handler(paths: RuntimePaths, user: CurrentUser, name: String) -> Response {
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid persona name");
    }
    let own_dir = paths.personas_dir_for_user(&user.id, user.is_admin());
    let admin_dir = paths.personas_dir_for_user("local-admin", true);
    let res = tokio::task::spawn_blocking(move || -> Option<Value> {
        let own_file = own_dir.join(&name).join("PERSONA.md");
        if own_file.is_file()
            && let Ok(raw) = fs::read_to_string(&own_file)
        {
            let (fm, body) = parse_frontmatter(&raw);
            return Some(json!({
                "name": name,
                "description": fm.get("description").cloned().unwrap_or_default(),
                "content": body,
                "source": "user",
                "read_only": false,
            }));
        }
        if own_dir != admin_dir {
            let adm_file = admin_dir.join(&name).join("PERSONA.md");
            if adm_file.is_file()
                && let Ok(raw) = fs::read_to_string(&adm_file)
            {
                let (fm, body) = parse_frontmatter(&raw);
                return Some(json!({
                    "name": name,
                    "description": fm.get("description").cloned().unwrap_or_default(),
                    "content": body,
                    "source": "admin",
                    "read_only": true,
                }));
            }
        }
        None
    })
    .await;

    match res {
        Ok(Some(val)) => Json(val).into_response(),
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Persona not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreatePersonaPayload {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub content: String,
}

pub async fn create_persona_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreatePersonaPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    if !is_valid_slug_name(&name) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Persona name must match ^[a-z0-9][a-z0-9-]{0,63}$",
        );
    }
    let own_dir = paths.personas_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let dir = own_dir.join(&name);
        if dir.join("PERSONA.md").is_file() {
            return Err(err_resp(
                StatusCode::CONFLICT,
                format!("Persona '{name}' already exists"),
            ));
        }
        fs::create_dir_all(&dir)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let text = format_persona_md(&name, &payload.description, &payload.content);
        fs::write(dir.join("PERSONA.md"), text)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "name": name,
            "description": payload.description,
            "content": payload.content,
            "source": "user",
            "read_only": false,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdatePersonaPayload {
    pub description: Option<String>,
    pub content: Option<String>,
    pub rename_to: Option<String>,
}

pub async fn update_persona_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    payload: UpdatePersonaPayload,
) -> Response {
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid persona name");
    }
    let own_dir = paths.personas_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let cur_dir = own_dir.join(&name);
        let cur_file = cur_dir.join("PERSONA.md");
        if !cur_file.is_file() {
            return Err(err_resp(StatusCode::NOT_FOUND, "Persona not found"));
        }
        let raw = fs::read_to_string(&cur_file)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let (fm, old_body) = parse_frontmatter(&raw);
        let next_desc = payload
            .description
            .unwrap_or_else(|| fm.get("description").cloned().unwrap_or_default());
        let next_body = payload.content.unwrap_or(old_body);
        let mut final_name = name.clone();
        let mut target_dir = cur_dir.clone();

        if let Some(ref rename) = payload.rename_to {
            let trimmed = rename.trim();
            if trimmed != name {
                if !is_valid_slug_name(trimmed) {
                    return Err(err_resp(StatusCode::BAD_REQUEST, "Invalid rename target"));
                }
                let next_dir = own_dir.join(trimmed);
                if next_dir.exists() {
                    return Err(err_resp(
                        StatusCode::CONFLICT,
                        format!("Persona '{trimmed}' already exists"),
                    ));
                }
                fs::rename(&cur_dir, &next_dir)
                    .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                final_name = trimmed.to_string();
                target_dir = next_dir;
            }
        }
        let text = format_persona_md(&final_name, &next_desc, &next_body);
        fs::write(target_dir.join("PERSONA.md"), text)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "name": final_name,
            "description": next_desc,
            "content": next_body,
            "source": "user",
            "read_only": false,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn delete_persona_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
) -> Response {
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid persona name");
    }
    let own_dir = paths.personas_dir_for_user(&user.id, user.is_admin());
    let name_ret = name.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let dir = own_dir.join(&name);
        if !dir.join("PERSONA.md").is_file() {
            return Err(err_resp(StatusCode::NOT_FOUND, "Persona not found"));
        }
        fs::remove_dir_all(&dir)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(())
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "status": "deleted", "name": name_ret })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 5. Skills & Tags CRUD (`SKILL.md` + `.tags.json`) ────────────────────

fn tags_file(skills_dir: &Path) -> PathBuf {
    skills_dir.join(".tags.json")
}

fn load_tags(skills_dir: &Path) -> Vec<String> {
    let path = tags_file(skills_dir);
    if path.is_file()
        && let Ok(raw) = fs::read_to_string(&path)
        && let Ok(list) = serde_json::from_str::<Vec<String>>(&raw)
    {
        return list;
    }
    vec!["style".to_string(), "tool".to_string()]
}

fn save_tags(skills_dir: &Path, tags: &[String]) -> Result<(), String> {
    fs::create_dir_all(skills_dir).map_err(|e| e.to_string())?;
    let text = serde_json::to_string_pretty(tags).map_err(|e| e.to_string())?;
    fs::write(tags_file(skills_dir), text).map_err(|e| e.to_string())
}

fn format_skill_md(name: &str, description: &str, tags: &[String], body: &str) -> String {
    let safe_desc = description.replace('"', "\\\"");
    let tags_csv = tags.join(", ");
    format!(
        "---\nname: {name}\ndescription: \"{safe_desc}\"\ntags: {tags_csv}\n---\n\n{}",
        body.trim()
    )
}

fn parse_skill_tags(fm: &BTreeMap<String, String>) -> Vec<String> {
    fm.get("tags")
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub async fn skills_list_tags_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || load_tags(&dir)).await;
    match res {
        Ok(tags) => Json(json!({ "tags": tags })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateTagPayload {
    pub name: String,
}

pub async fn skills_create_tag_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateTagPayload,
) -> Response {
    let tag = payload.name.trim().to_ascii_lowercase();
    if !is_valid_tag(&tag) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid tag name");
    }
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let tag_ret = tag.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let mut tags = load_tags(&dir);
        if tags.iter().any(|t| t == &tag) {
            return Err(err_resp(
                StatusCode::CONFLICT,
                format!("Tag already exists: {tag}"),
            ));
        }
        tags.push(tag);
        tags.sort();
        save_tags(&dir, &tags).map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "name": tag_ret })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct RenameTagPayload {
    pub rename_to: String,
}

pub async fn skills_rename_tag_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    tag: String,
    payload: RenameTagPayload,
) -> Response {
    let next = payload.rename_to.trim().to_ascii_lowercase();
    if !is_valid_tag(&next) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid target tag name");
    }
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let next_ret = next.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let mut tags = load_tags(&dir);
        let Some(pos) = tags.iter().position(|t| t == &tag) else {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("Tag not found: {tag}"),
            ));
        };
        if tags.iter().any(|t| t == &next) {
            return Err(err_resp(
                StatusCode::CONFLICT,
                format!("Tag already exists: {next}"),
            ));
        }
        tags[pos] = next;
        tags.sort();
        save_tags(&dir, &tags).map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "name": next_ret })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn skills_delete_tag_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    tag: String,
) -> Response {
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let tag_ret = tag.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let mut tags = load_tags(&dir);
        let before = tags.len();
        tags.retain(|t| t != &tag);
        if tags.len() == before {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("Tag not found: {tag}"),
            ));
        }
        save_tags(&dir, &tags).map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "status": "deleted", "name": tag_ret })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn skills_list_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        if let Ok(rd) = fs::read_dir(&dir) {
            let mut entries: Vec<_> = rd.flatten().filter(|e| e.path().is_dir()).collect();
            entries.sort_by_key(|e| e.file_name());
            for entry in entries {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !is_valid_slug_name(&name) {
                    continue;
                }
                let md = entry.path().join("SKILL.md");
                if let Ok(raw) = fs::read_to_string(&md) {
                    let (fm, _) = parse_frontmatter(&raw);
                    out.push(json!({
                        "name": name,
                        "description": fm.get("description").cloned().unwrap_or_default(),
                        "tags": parse_skill_tags(&fm),
                        "source": "user",
                        "read_only": false,
                        "available": true,
                    }));
                }
            }
        }
        out
    })
    .await;

    match res {
        Ok(skills) => Json(json!({ "skills": skills })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn skills_get_handler(paths: RuntimePaths, user: CurrentUser, name: String) -> Response {
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid skill name");
    }
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Option<Value> {
        let md = dir.join(&name).join("SKILL.md");
        let raw = fs::read_to_string(&md).ok()?;
        let (fm, body) = parse_frontmatter(&raw);
        Some(json!({
            "name": name,
            "description": fm.get("description").cloned().unwrap_or_default(),
            "tags": parse_skill_tags(&fm),
            "content": body,
            "source": "user",
            "read_only": false,
            "available": true,
        }))
    })
    .await;

    match res {
        Ok(Some(val)) => Json(val).into_response(),
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Skill not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateSkillPayload {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub tags: Vec<String>,
}

pub async fn skills_create_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateSkillPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid skill name");
    }
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let sdir = dir.join(&name);
        if sdir.join("SKILL.md").is_file() {
            return Err(err_resp(
                StatusCode::CONFLICT,
                format!("Skill '{name}' already exists"),
            ));
        }
        fs::create_dir_all(&sdir)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let text = format_skill_md(&name, &payload.description, &payload.tags, &payload.content);
        fs::write(sdir.join("SKILL.md"), text)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "name": name,
            "description": payload.description,
            "tags": payload.tags,
            "content": payload.content,
            "source": "user",
            "read_only": false,
            "available": true,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateSkillPayload {
    pub description: Option<String>,
    pub content: Option<String>,
    pub tags: Option<Vec<String>>,
    pub rename_to: Option<String>,
}

pub async fn skills_update_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    payload: UpdateSkillPayload,
) -> Response {
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid skill name");
    }
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let cur_dir = dir.join(&name);
        let cur_file = cur_dir.join("SKILL.md");
        if !cur_file.is_file() {
            return Err(err_resp(StatusCode::NOT_FOUND, "Skill not found"));
        }
        let raw = fs::read_to_string(&cur_file)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let (fm, old_body) = parse_frontmatter(&raw);
        let desc = payload
            .description
            .unwrap_or_else(|| fm.get("description").cloned().unwrap_or_default());
        let tags = payload.tags.unwrap_or_else(|| parse_skill_tags(&fm));
        let body = payload.content.unwrap_or(old_body);
        let mut final_name = name.clone();
        let mut target_dir = cur_dir.clone();
        if let Some(ref ren) = payload.rename_to {
            let trimmed = ren.trim();
            if trimmed != name {
                if !is_valid_slug_name(trimmed) {
                    return Err(err_resp(StatusCode::BAD_REQUEST, "Invalid rename target"));
                }
                let next_dir = dir.join(trimmed);
                if next_dir.exists() {
                    return Err(err_resp(
                        StatusCode::CONFLICT,
                        "Target skill already exists",
                    ));
                }
                fs::rename(&cur_dir, &next_dir)
                    .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                final_name = trimmed.to_string();
                target_dir = next_dir;
            }
        }
        let text = format_skill_md(&final_name, &desc, &tags, &body);
        fs::write(target_dir.join("SKILL.md"), text)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "name": final_name,
            "description": desc,
            "tags": tags,
            "content": body,
            "source": "user",
            "read_only": false,
            "available": true,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn skills_delete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
) -> Response {
    if !is_valid_slug_name(&name) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid skill name");
    }
    let dir = paths.skills_dir_for_user(&user.id, user.is_admin());
    let name_ret = name.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let sdir = dir.join(&name);
        if !sdir.join("SKILL.md").is_file() {
            return Err(err_resp(StatusCode::NOT_FOUND, "Skill not found"));
        }
        fs::remove_dir_all(&sdir)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(())
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "status": "deleted", "name": name_ret })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 6. MCP Settings Registry (`data/user/settings/mcp.json`, Admin-only) ─

fn load_mcp_servers(path: &Path) -> Map<String, Value> {
    if !path.is_file() {
        return Map::new();
    }
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("servers").and_then(Value::as_object).cloned())
        .unwrap_or_default()
}

fn save_mcp_servers(path: &Path, servers: &Map<String, Value>) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let doc = json!({ "servers": Value::Object(servers.clone()) });
    let text = serde_json::to_string_pretty(&doc).map_err(|e| e.to_string())?;
    let tmp = path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4().simple()));
    fs::write(&tmp, text).map_err(|e| e.to_string())?;
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

fn build_mcp_status(servers: &Map<String, Value>) -> Map<String, Value> {
    let mut status = Map::new();
    for (name, cfg) in servers {
        let enabled = cfg.get("enabled").and_then(Value::as_bool).unwrap_or(true);
        status.insert(
            name.clone(),
            json!({
                "connected": false,
                "enabled": enabled,
                "tools": [],
                "error": Value::Null,
            }),
        );
    }
    status
}

pub async fn mcp_get_settings_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let cfg_path = paths.mcp_config_file();
    let res = tokio::task::spawn_blocking(move || {
        let servers = load_mcp_servers(&cfg_path);
        let status = build_mcp_status(&servers);
        json!({ "servers": servers, "status": status })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mcp_put_settings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    body: Map<String, Value>,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let servers = body
        .get("servers")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let cfg_path = paths.mcp_config_file();
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        save_mcp_servers(&cfg_path, &servers)?;
        let status = build_mcp_status(&servers);
        Ok(json!({ "status": status }))
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mcp_upsert_server_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    cfg: Value,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    if name.trim().is_empty() || name.len() > 64 {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid MCP server name");
    }
    let cfg_path = paths.mcp_config_file();
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let mut servers = load_mcp_servers(&cfg_path);
        servers.insert(name, cfg);
        save_mcp_servers(&cfg_path, &servers)?;
        let status = build_mcp_status(&servers);
        Ok(json!({ "servers": servers, "status": status }))
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mcp_delete_server_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let cfg_path = paths.mcp_config_file();
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let mut servers = load_mcp_servers(&cfg_path);
        servers.remove(&name);
        save_mcp_servers(&cfg_path, &servers)?;
        let status = build_mcp_status(&servers);
        Ok(json!({ "servers": servers, "status": status }))
    })
    .await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
