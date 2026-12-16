//! Active LLM profile resolution from `data/user/settings/model_catalog.json`
//! and native execution admission checks aligned with `packages/chat-engine/README.md`.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::StartTurnPayload;
use crate::tools::is_native_tool_name;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireProtocol {
    OpenAiChatCompletions,
    AnthropicMessages,
    GeminiGenerateContent,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedLlmProfile {
    pub binding: String,
    pub api_format: String,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    pub extra_headers: HashMap<String, String>,
}

impl ResolvedLlmProfile {
    /// Classify which native streaming wire protocol this profile speaks, or `None`
    /// if it requires a Python-only adapter (e.g., OAuth/Azure/Responses-only).
    pub fn wire_protocol(&self) -> Option<WireProtocol> {
        let fmt = self.api_format.trim().to_ascii_lowercase();
        let binding = self.binding.trim().to_ascii_lowercase();
        let base_lower = self.base_url.trim().to_ascii_lowercase();

        if fmt == "anthropic" || matches!(binding.as_str(), "anthropic" | "claude") {
            return Some(WireProtocol::AnthropicMessages);
        }
        if fmt == "gemini"
            || (matches!(binding.as_str(), "gemini" | "google") && !base_lower.contains("/openai"))
        {
            return Some(WireProtocol::GeminiGenerateContent);
        }
        let openai_chat_ok = matches!(
            fmt.as_str(),
            "" | "auto" | "openai" | "openai_chat" | "chat_completions" | "openai_responses"
        ) && (binding.is_empty()
            || OPENAI_COMPAT_BINDINGS.contains(&binding.as_str())
            || (matches!(binding.as_str(), "gemini" | "google") && base_lower.contains("/openai"))
            || !matches!(
                binding.as_str(),
                "anthropic" | "claude" | "gemini" | "google"
            ));
        if openai_chat_ok {
            return Some(WireProtocol::OpenAiChatCompletions);
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionDecision {
    NativeRust,
    FallbackPython(&'static str),
}

const OPENAI_COMPAT_BINDINGS: &[&str] = &[
    "openai",
    "openai_compatible",
    "custom",
    "deepseek",
    "openrouter",
    "ollama",
    "siliconflow",
    "vllm",
    "lmstudio",
    "lm_studio",
    "moonshot",
    "zhipu",
    "volcengine",
    "minimax",
    "groq",
    "together",
    "fireworks",
    "mistral",
    "xai",
    "qwen",
    "dashscope",
    "modelgo",
    "baichuan",
    "stepfun",
];

/// Decide whether a `start_turn` command should execute natively in Rust
/// or transparently delegate to the Python upstream `/ws` session.
pub fn check_native_admission(
    payload: &StartTurnPayload,
    profile: Option<&ResolvedLlmProfile>,
) -> AdmissionDecision {
    check_native_admission_inner(payload, profile, None)
}

/// User/path-aware admission check: additionally admits turns with local standard KBs
/// (via native `M-01` `rag` tool) and extractable document/text attachments (via native `deeptutor-docs`).
pub fn check_native_admission_for_user(
    payload: &StartTurnPayload,
    profile: Option<&ResolvedLlmProfile>,
    paths: &RuntimePaths,
    user_id: &str,
    is_admin: bool,
) -> AdmissionDecision {
    check_native_admission_inner(payload, profile, Some((paths, user_id, is_admin)))
}

fn check_native_admission_inner(
    payload: &StartTurnPayload,
    profile: Option<&ResolvedLlmProfile>,
    user_scope: Option<(&RuntimePaths, &str, bool)>,
) -> AdmissionDecision {
    let cap = payload
        .capability
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("chat");
    if !matches!(
        cap,
        "chat"
            | "ask_questions"
            | "deep_solve"
            | "deep_question"
            | "deep_research"
            | "visualize"
            | "mastery_path"
            | "audio_overview"
            | "immersive_reading"
            | "math_animator"
            | "video_lesson"
    ) {
        return AdmissionDecision::FallbackPython("non_native_capability");
    }
    if cap == "audio_overview" && payload.knowledge_bases.is_empty() {
        return AdmissionDecision::FallbackPython("audio_overview_missing_kb");
    }
    if cap == "visualize"
        && payload
            .config
            .get("render_mode")
            .or_else(|| payload.config.get("render_type"))
            .and_then(Value::as_str)
            .is_some_and(|m| {
                let lower = m.trim().to_ascii_lowercase();
                lower == "manim_video" || lower == "manim_image"
            })
    {
        return AdmissionDecision::FallbackPython("manim_requires_external_boundary_b01");
    }
    if cap == "deep_question"
        && payload
            .config
            .get("mode")
            .and_then(Value::as_str)
            .is_some_and(|m| m.eq_ignore_ascii_case("mimic"))
    {
        return AdmissionDecision::FallbackPython("mimic_question_requires_pdf_parser");
    }
    if !payload.knowledge_bases.is_empty() {
        let native_kbs_ok = match user_scope {
            Some((paths, uid, is_admin)) => {
                let kb_root = paths.knowledge_bases_dir_for_user(uid, is_admin);
                payload.knowledge_bases.iter().all(|kb| {
                    let clean = kb.trim();
                    !clean.is_empty()
                        && !clean.contains('/')
                        && !clean.contains('\\')
                        && !clean.contains("..")
                        && deeptutor_rag::index::is_native_searchable_kb(&kb_root.join(clean))
                })
            }
            None => false,
        };
        if !native_kbs_ok {
            return AdmissionDecision::FallbackPython("knowledge_base_rag_attached");
        }
    }
    if !payload.attachments.is_empty() {
        let native_atts_ok = user_scope.is_some()
            && payload
                .attachments
                .iter()
                .all(crate::attachments::is_native_extractable_attachment);
        if !native_atts_ok {
            return AdmissionDecision::FallbackPython("attachments_require_extractor");
        }
    }
    let reading_allowed = cap == "immersive_reading";
    if !payload.notebook_references.is_empty()
        || (!payload.book_references.is_empty() && !reading_allowed)
        || (!payload.reading_references.is_empty() && !reading_allowed)
        || !payload.history_references.is_empty()
        || !payload.partner_group_references.is_empty()
        || !payload.question_notebook_references.is_empty()
        || !payload.memory_references.is_empty()
    {
        return AdmissionDecision::FallbackPython("references_require_python_context");
    }
    // Phase 6B: `payload.skills` (via dynamic `read_skill`) and `payload.mcp`
    // (via Streamable-HTTP `mcp_call`) are now admitted natively in Rust!
    if let Some(ref tools) = payload.tools
        && tools.iter().any(|t| !is_native_tool_name(t))
    {
        return AdmissionDecision::FallbackPython("unported_tool_requested");
    }
    let mastery_allowed = cap == "mastery_path";
    if (payload.mastery_path_id.is_some() && !mastery_allowed)
        || (payload.reading_material_id.is_some() && !reading_allowed)
        || payload.note_document_id.is_some()
        || (payload.timed_media_id.is_some() && !reading_allowed)
        || payload
            .create_target
            .as_deref()
            .is_some_and(|s| !s.is_empty())
        || payload.persona.as_deref().is_some_and(|s| !s.is_empty())
        || payload.workspace_mode.as_deref().is_some_and(|s| {
            !s.is_empty()
                && s != "chat"
                && !(mastery_allowed && (s == "mastery" || s == "mastery_path"))
                && !(reading_allowed && (s == "reading" || s == "immersive_reading"))
        })
        || (payload
            .workspace_id
            .as_deref()
            .is_some_and(|s| !s.is_empty())
            && !reading_allowed)
    {
        return AdmissionDecision::FallbackPython("specialized_surface_context");
    }

    let Some(llm) = profile else {
        return AdmissionDecision::FallbackPython("no_active_llm_profile");
    };
    if llm.base_url.trim().is_empty() || llm.model.trim().is_empty() {
        return AdmissionDecision::FallbackPython("incomplete_llm_profile");
    }
    if llm.wire_protocol().is_none() {
        return AdmissionDecision::FallbackPython("unsupported_llm_wire_protocol");
    }

    AdmissionDecision::NativeRust
}

/// Resolve the active LLM profile from explicit env overrides (`DEEPTUTOR_LLM_BASE_URL` +
/// `DEEPTUTOR_LLM_MODEL`) first, then `data/user/settings/model_catalog.json`.
pub fn resolve_active_llm(
    paths: &RuntimePaths,
    llm_selection: Option<&Value>,
) -> Option<ResolvedLlmProfile> {
    if let (Ok(base_url), Ok(model)) = (
        std::env::var("DEEPTUTOR_LLM_BASE_URL"),
        std::env::var("DEEPTUTOR_LLM_MODEL"),
    ) {
        let base_url = base_url.trim().to_string();
        let model = model.trim().to_string();
        if !base_url.is_empty() && !model.is_empty() {
            let api_key =
                std::env::var("DEEPTUTOR_LLM_API_KEY").unwrap_or_else(|_| "sk-local".to_string());
            let binding =
                std::env::var("DEEPTUTOR_LLM_BINDING").unwrap_or_else(|_| "openai".to_string());
            return Some(ResolvedLlmProfile {
                binding,
                api_format: "openai".to_string(),
                base_url,
                api_key,
                model,
                extra_headers: HashMap::new(),
            });
        }
    }

    let catalog_path = paths.settings_dir().join("model_catalog.json");
    resolve_from_catalog_file(&catalog_path, llm_selection)
}

pub fn resolve_from_catalog_file(
    path: &Path,
    llm_selection: Option<&Value>,
) -> Option<ResolvedLlmProfile> {
    if !path.is_file() {
        return None;
    }
    let raw = fs::read_to_string(path).ok()?;
    let root: Value = serde_json::from_str(&raw).ok()?;
    let llm_service = root.get("services")?.get("llm")?;

    let sel_profile = llm_selection
        .and_then(|v| v.get("profile_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let sel_model = llm_selection
        .and_then(|v| v.get("model_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let active_profile_id = sel_profile.or_else(|| {
        llm_service
            .get("active_profile_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    });
    let profiles = llm_service.get("profiles")?.as_array()?;
    let profile = match active_profile_id {
        Some(pid) => profiles
            .iter()
            .find(|p| p.get("id").and_then(Value::as_str) == Some(pid))
            .or_else(|| profiles.first())?,
        None => profiles.first()?,
    };

    let active_model_id = sel_model
        .or_else(|| {
            llm_service
                .get("active_model_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            profile
                .get("active_model_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            profile
                .get("model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        });

    let selected_model_obj = profile
        .get("models")
        .and_then(Value::as_array)
        .and_then(|arr| {
            if let Some(mid) = active_model_id {
                arr.iter()
                    .find(|m| {
                        m.get("id").and_then(Value::as_str) == Some(mid)
                            || m.get("model").and_then(Value::as_str) == Some(mid)
                    })
                    .or_else(|| arr.first())
            } else {
                arr.first()
            }
        });

    // Optional linked connection entry (`connections[]`) via `connection_id` or `provider_ref.connection_id`
    let conn_id = selected_model_obj
        .and_then(|m| m.pointer("/provider_ref/connection_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            profile
                .pointer("/provider_ref/connection_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            profile
                .get("connection_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        });
    let connection = conn_id.and_then(|cid| {
        root.get("connections")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
            })
    });

    let extract_key_str = |val: Option<&Value>| -> Option<String> {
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
    };

    let pick_str = |key: &str| -> String {
        profile
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                connection
                    .and_then(|c| c.get(key))
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_default()
            .trim()
            .to_string()
    };

    let base_url = pick_str("base_url");
    let api_key = extract_key_str(profile.get("api_key"))
        .or_else(|| extract_key_str(connection.and_then(|c| c.get("api_key"))))
        .unwrap_or_default();
    let binding = {
        let b = pick_str("binding");
        if !b.is_empty() {
            b
        } else {
            connection
                .and_then(|c| c.get("provider"))
                .and_then(Value::as_str)
                .unwrap_or("openai")
                .trim()
                .to_string()
        }
    };
    let api_format = pick_str("api_format");

    // Resolve model string from `models[]` entry or direct `model` field.
    let model = selected_model_obj
        .and_then(|m| {
            m.get("model")
                .or_else(|| m.get("id"))
                .and_then(Value::as_str)
        })
        .or(active_model_id)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| pick_str("model"));

    let mut extra_headers = HashMap::new();
    if let Some(hdrs) = profile
        .get("extra_headers")
        .or_else(|| connection.and_then(|c| c.get("extra_headers")))
        .and_then(Value::as_object)
    {
        for (k, v) in hdrs {
            if let Some(s) = v.as_str() {
                extra_headers.insert(k.clone(), s.to_string());
            }
        }
    }

    if base_url.is_empty() || model.is_empty() {
        return None;
    }

    Some(ResolvedLlmProfile {
        binding,
        api_format,
        base_url,
        api_key,
        model,
        extra_headers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn resolves_active_profile_from_model_catalog_and_checks_admission() {
        let dir = tempdir().unwrap();
        let catalog_path = dir.path().join("model_catalog.json");
        fs::write(
            &catalog_path,
            r#"{
                "services": {
                    "llm": {
                        "active_profile_id": "p_deepseek",
                        "active_model_id": "m_chat",
                        "profiles": [{
                            "id": "p_deepseek",
                            "binding": "deepseek",
                            "api_format": "openai",
                            "base_url": "https://api.deepseek.com/v1",
                            "api_key": "sk-test",
                            "models": [{"id": "m_chat", "model": "deepseek-chat"}]
                        }]
                    }
                }
            }"#,
        )
        .unwrap();

        let llm = resolve_from_catalog_file(&catalog_path, None).unwrap();
        assert_eq!(llm.model, "deepseek-chat");
        assert_eq!(llm.base_url, "https://api.deepseek.com/v1");

        let chat_req = StartTurnPayload {
            content: "Hello".to_string(),
            capability: Some("chat".to_string()),
            ..Default::default()
        };
        assert_eq!(
            check_native_admission(&chat_req, Some(&llm)),
            AdmissionDecision::NativeRust
        );

        let kb_req = StartTurnPayload {
            content: "Summarize my PDF".to_string(),
            knowledge_bases: vec!["physics".to_string()],
            ..Default::default()
        };
        assert_eq!(
            check_native_admission(&kb_req, Some(&llm)),
            AdmissionDecision::FallbackPython("knowledge_base_rag_attached")
        );
    }
}
