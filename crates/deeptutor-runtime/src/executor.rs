//! Durable native Rust `TurnCoordinator` and multi-round agentic chat executor.
//!
//! Coordinates active turns across concurrent WebSocket connections, persists
//! sessions/messages/turns/events to `deeptutor-store` (`chat_history.db`),
//! supports:
//! - Multi-provider streaming (OpenAI Chat Completions, Anthropic Messages, Gemini)
//! - Multi-round native `ToolRegistry` execution (`ask_user`, `brainstorm`, `reason`,
//!   `paper_search`, `web_search`) with truncated-call refusal
//! - Interactive `ask_user` pause (`waiting_input`) and `submit_user_reply` resume
//!   with idempotent `command_id` deduplication
//! - Native `regenerate_last_turn` creating sibling assistant branches
//! - Lossless `subscribe_turn` / `resume_from` replay + live tailing, `cancel_turn`,
//!   and mid-turn `user_input` delivery.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use deeptutor_config::RuntimePaths;
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Map, Value, json};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{Mutex, Notify, RwLock, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::capabilities::{
    CapabilityRunArgs, run_audio_overview_pipeline, run_deep_question_pipeline,
    run_deep_research_pipeline, run_math_animator_pipeline, run_video_lesson_pipeline,
    run_visualize_pipeline,
};
use crate::llm_config::{
    AdmissionDecision, ResolvedLlmProfile, check_native_admission_for_user, resolve_active_llm,
};
use crate::protocol::{
    ActiveTurnInfo, PROTOCOL_VERSION, StartTurnPayload, StreamEvent, StreamEventType,
    TurnFailureCode, UserAnswer,
};
use crate::sse_client::{
    ChatMessage, LlmError, LlmStreamChunk, LlmUsage, ToolSchema, stream_llm_step,
};
use crate::stream_bus::StreamBus;
use crate::tools::{
    NativeToolRegistry, SolvePlanState, ToolContext, format_ask_user_prompt,
    load_memory_prompt_snippet,
};

const MAX_TOOL_ITERATIONS: usize = 8;

const DEFAULT_SYSTEM_PROMPT: &str = "You are DeepTutor, a clear, rigorous, and encouraging AI learning companion. \
     Explain concepts step by step and answer accurately in the user's language.";

const ASK_QUESTIONS_SYSTEM_PROMPT: &str = "You are DeepTutor in Guided Clarification mode (`ask_questions`). \
     Before giving a long answer to an underspecified request, call the `ask_user` tool \
     with 1-4 concise clarifying questions and clickable options so the learner can steer the direction. \
     Once the user replies, give a tailored, thorough answer in their language.";

const DEEP_SOLVE_SYSTEM_PROMPT: &str = "You are DeepTutor in Deep Solve mode (`deep_solve`). \
     First call `solve_plan` with a concise analysis and 2-6 ordered steps. \
     Work through each step systematically (using `reason` or other available tools when helpful), \
     calling `solve_finish_step` after completing each step. If an approach fails, call `solve_replan`. \
     After all steps complete, present a clean, verified final solution in the user's language.";

const MASTERY_PATH_SYSTEM_PROMPT: &str = "You are DeepTutor in Guided Mastery Learning mode (`mastery_path`). \
     Guide the learner interactively through their mastery path objectives one concept at a time: \
     explain concisely with clear intuition, check understanding with focused questions, adapt to their progress, \
     and summarize key takeaways in the user's language.";

const IMMERSIVE_READING_SYSTEM_PROMPT: &str = "You are DeepTutor in Immersive Reading mode (`immersive_reading`). \
     Ground your explanations strictly in the open reading material's units, outline, viewport, and annotations provided in `<reading_context>`. \
     Cite specific locators (e.g. page/chapter/section/unit numbers) when quoting or explaining passages. \
     If no material is open yet, tell the learner honestly instead of fabricating citations.";

const TRUNCATED_TOOL_CALL_NOTICE: &str = "Model output was truncated. No tools in this batch were executed; retry with complete arguments.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegenerateOutcome {
    Native { session_id: String, turn_id: String },
    FallbackPython,
}

struct ActiveTurnHandle {
    session_id: String,
    owner_id: String,
    bus: StreamBus,
    cancel: CancellationToken,
    done_notify: Arc<Notify>,
    input_tx: mpsc::Sender<String>,
    pending_reply: Arc<Mutex<Option<oneshot::Sender<String>>>>,
    seen_reply_command_ids: Arc<Mutex<HashSet<String>>>,
}

#[derive(Clone)]
pub struct TurnCoordinator {
    owner_id: String,
    client: reqwest::Client,
    registry: NativeToolRegistry,
    active: Arc<RwLock<HashMap<String, ActiveTurnHandle>>>,
}

impl TurnCoordinator {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(30))
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .user_agent("DeepTutor/1.0")
            .build()
            .expect("HTTP client for LLM streaming");
        Self {
            owner_id: format!("rust-worker-{}", std::process::id()),
            client,
            registry: NativeToolRegistry::builtin(),
            active: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    /// Returns `true` if `turn_id` is currently executing inside this native Rust coordinator.
    pub async fn is_active_native_turn(&self, turn_id: &str) -> bool {
        self.active.read().await.contains_key(turn_id)
    }

    /// Returns the active native `turn_id` for `session_id` if one is currently running in Rust.
    pub async fn active_native_turn_for_session(&self, session_id: &str) -> Option<String> {
        let guard = self.active.read().await;
        guard
            .iter()
            .find(|(_, h)| h.session_id == session_id)
            .map(|(tid, _)| tid.clone())
    }

    /// Inspect SQLite to check if `turn_id` is currently active under a *different* worker
    /// (for example the Python upstream process during Strangler-Fig migration).
    pub async fn is_turn_active_in_other_worker(
        &self,
        paths: &RuntimePaths,
        user_id: &str,
        is_admin: bool,
        turn_id: &str,
    ) -> bool {
        if self.is_active_native_turn(turn_id).await {
            return false;
        }
        let db_path = db_path_for_user(paths, user_id, is_admin);
        let tid = turn_id.to_string();
        let my_owner = self.owner_id.clone();
        tokio::task::spawn_blocking(move || {
            let Ok(store) = SqliteSessionStore::open(db_path) else {
                return false;
            };
            let Ok(Some(turn)) = store.get_turn(&tid) else {
                return false;
            };
            let active = matches!(turn.status.as_str(), "queued" | "running" | "waiting_input");
            active && turn.owner_id != my_owner
        })
        .await
        .unwrap_or(false)
    }

    /// Inspect whether a session currently has an active turn (checking live memory + SQLite).
    pub async fn check_active_turn(
        &self,
        paths: &RuntimePaths,
        user_id: &str,
        is_admin: bool,
        session_id: &str,
    ) -> ActiveTurnInfo {
        {
            let guard = self.active.read().await;
            for (tid, handle) in guard.iter() {
                if handle.session_id == session_id {
                    let status = if handle.pending_reply.lock().await.is_some() {
                        "waiting_input"
                    } else {
                        "running"
                    };
                    return ActiveTurnInfo::active(
                        tid.clone(),
                        status.to_string(),
                        handle.owner_id.clone(),
                    );
                }
            }
        }
        let db_path = db_path_for_user(paths, user_id, is_admin);
        let sid = session_id.to_string();
        let my_owner = self.owner_id.clone();
        let active = tokio::task::spawn_blocking(move || {
            let store = SqliteSessionStore::open(db_path).ok()?;
            let _ = store.fail_stale_active_turns(&my_owner, 120.0);
            store.list_active_turns(&sid).ok()?.into_iter().next()
        })
        .await
        .ok()
        .flatten();

        match active {
            Some(turn) => ActiveTurnInfo::active(turn.id, turn.status, turn.owner_id),
            None => ActiveTurnInfo::none(),
        }
    }

    /// Start a native Rust chat / ask_questions turn, returning `(session_id, turn_id)`
    /// once durable rows exist and background execution has been spawned.
    pub async fn start_native_chat_turn(
        &self,
        paths: RuntimePaths,
        user_id: String,
        is_admin: bool,
        payload: StartTurnPayload,
        profile: ResolvedLlmProfile,
    ) -> Result<(String, String), String> {
        let db_path = db_path_for_user(&paths, &user_id, is_admin);
        let owner_id = self.owner_id.clone();

        let capability = payload
            .capability
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("chat")
            .to_string();
        let language = payload
            .reply_language_override
            .as_deref()
            .or(payload.language.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("en")
            .to_string();

        // Mount tools according to capability + explicit user request.
        let mut mounted_tool_names: Vec<String> = payload.tools.clone().unwrap_or_default();
        if capability == "ask_questions" && !mounted_tool_names.iter().any(|t| t == "ask_user") {
            mounted_tool_names.push("ask_user".to_string());
        }
        if capability == "deep_solve" {
            for solve_tool in ["solve_plan", "solve_finish_step", "solve_replan", "reason"] {
                if !mounted_tool_names.iter().any(|t| t == solve_tool) {
                    mounted_tool_names.push(solve_tool.to_string());
                }
            }
        }
        let memory_snippet = load_memory_prompt_snippet(&paths, &user_id, is_admin);
        let persona_name = payload
            .persona
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let persona_snippet = persona_name
            .as_deref()
            .map(|name| load_persona_prompt_snippet(&paths, &user_id, is_admin, name))
            .unwrap_or_default();
        if !memory_snippet.is_empty()
            && matches!(capability.as_str(), "chat" | "deep_solve" | "mastery_path")
        {
            for mem_tool in ["read_memory", "write_memory"] {
                if !mounted_tool_names.iter().any(|t| t == mem_tool) {
                    mounted_tool_names.push(mem_tool.to_string());
                }
            }
        }
        let mastery_path_id = payload
            .mastery_path_id
            .as_deref()
            .or_else(|| {
                payload
                    .config
                    .get("mastery_path_id")
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mastery_snippet = if capability == "mastery_path" || mastery_path_id.is_some() {
            load_mastery_context_snippet(&paths, &user_id, is_admin, mastery_path_id.as_deref())
        } else {
            String::new()
        };
        let reading_material_id = payload
            .reading_material_id
            .as_deref()
            .or_else(|| {
                payload
                    .config
                    .get("reading_material_id")
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let reading_snippet = if capability == "immersive_reading" || reading_material_id.is_some()
        {
            load_reading_context_snippet(
                &paths,
                &user_id,
                is_admin,
                reading_material_id.as_deref(),
                payload.config.get("reading_viewport"),
                &payload.content,
            )
        } else {
            String::new()
        };
        let raw_knowledge_bases: Vec<String> = payload
            .knowledge_bases
            .iter()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty())
            .collect();
        let persisted_knowledge_bases: Vec<String> = payload
            .config
            .get("_persistent_knowledge_bases")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_else(|| raw_knowledge_bases.clone());
        let mut seen_kbs = HashSet::new();
        let knowledge_bases: Vec<String> = raw_knowledge_bases
            .iter()
            .map(|k| deeptutor_rag::index::normalize_kb_ref_name(k))
            .filter(|k| !k.is_empty() && seen_kbs.insert(k.clone()))
            .collect();
        if !knowledge_bases.is_empty() && !mounted_tool_names.iter().any(|t| t == "rag") {
            mounted_tool_names.push("rag".to_string());
        }
        let requested_skills: Vec<String> = payload
            .skills
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !requested_skills.is_empty() && !mounted_tool_names.iter().any(|t| t == "read_skill") {
            mounted_tool_names.push("read_skill".to_string());
        }
        let requested_mcp: Vec<String> = payload
            .mcp
            .iter()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty())
            .collect();
        if !requested_mcp.is_empty() && !mounted_tool_names.iter().any(|t| t == "mcp_call") {
            mounted_tool_names.push("mcp_call".to_string());
        }
        let tool_schemas = self.registry.schemas_for(&mounted_tool_names);
        let config_overrides = payload.config.clone();
        let topic_raw = payload.content.clone();

        // Phase 3.4: Extract attached document text via native `deeptutor-docs`.
        let (doc_attachment_texts, persisted_attachments) = if payload.attachments.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let paths_att = paths.clone();
            let raw_atts = payload.attachments.clone();
            tokio::task::spawn_blocking(move || {
                crate::attachments::extract_chat_attachments(&raw_atts, &paths_att)
            })
            .await
            .map_err(|e| format!("attachment extract join error: {e}"))?
        };
        let effective_user_content = if doc_attachment_texts.is_empty() {
            payload.content.clone()
        } else {
            format!(
                "{}\n\n<attached_documents>\n{}\n</attached_documents>",
                payload.content,
                doc_attachment_texts.join("\n\n")
            )
        };
        let kb_prompt_list = knowledge_bases.clone();

        let requested_sid = payload.session_id.clone().filter(|s| !s.trim().is_empty());
        let user_content = payload.content.clone();
        let persist_user = payload.persist_user_message;
        let explicit_parent = payload.parent_message_id.as_ref().and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        });
        let has_explicit_parent = payload.parent_message_id.is_some();
        let cap_db = capability.clone();
        let tools_for_prefs = payload.tools.clone();
        let mastery_path_id_for_prefs = mastery_path_id.clone();
        let reading_material_id_for_prefs = reading_material_id.clone();

        let (store, session_id, turn_id, assistant_parent_id, history) =
            tokio::task::spawn_blocking(move || -> Result<_, String> {
                let store = SqliteSessionStore::open(db_path).map_err(|e| e.to_string())?;
                let _ = store.fail_stale_active_turns(&owner_id, 120.0);
                let session = match requested_sid {
                    Some(ref sid) => match store.get_session(sid).map_err(|e| e.to_string())? {
                        Some(existing) => existing,
                        None => {
                            let title = auto_title(&user_content);
                            store
                                .create_session(Some(sid), Some(&title), None)
                                .map_err(|e| e.to_string())?
                        }
                    },
                    None => {
                        let title = auto_title(&user_content);
                        store
                            .create_session(None, Some(&title), None)
                            .map_err(|e| e.to_string())?
                    }
                };
                let sid = session.id.clone();

                // Persist capability, requested tools & attached KBs into preferences so
                // session reloads and regenerate() preserve the learner's active KB scope.
                let mut pref_updates = Map::new();
                pref_updates.insert("capability".to_string(), json!(cap_db));
                pref_updates.insert(
                    "knowledge_bases".to_string(),
                    json!(persisted_knowledge_bases),
                );
                if let Some(ref ts) = tools_for_prefs {
                    pref_updates.insert("tools".to_string(), json!(ts));
                }
                if let Some(ref mp_id) = mastery_path_id_for_prefs {
                    pref_updates.insert("mastery_path_id".to_string(), json!(mp_id));
                }
                if let Some(ref rm_id) = reading_material_id_for_prefs {
                    pref_updates.insert("reading_material_id".to_string(), json!(rm_id));
                }
                let _ = store.update_session_preferences(&sid, &pref_updates, false);

                let turn = store
                    .create_turn(&sid, &cap_db, None, &owner_id)
                    .map_err(|e| e.to_string())?;

                let user_msg_id = if persist_user {
                    let mut meta = json!({ "turn_id": turn.id });
                    if let Some(ref sub_id) = payload.client_submission_id
                        && let Some(obj) = meta.as_object_mut()
                    {
                        obj.insert("client_submission_id".to_string(), json!(sub_id));
                    }
                    let id = store
                        .add_message(
                            &sid,
                            "user",
                            &user_content,
                            &cap_db,
                            &[],
                            &persisted_attachments,
                            &meta,
                            explicit_parent,
                            !has_explicit_parent,
                        )
                        .map_err(|e| e.to_string())?;
                    Some(id)
                } else {
                    explicit_parent
                };

                // Load conversation branch history (excluding sibling branches).
                let branch = match user_msg_id {
                    Some(leaf) => store
                        .get_message_path(&sid, leaf)
                        .map_err(|e| e.to_string())?,
                    None => store.get_messages(&sid).map_err(|e| e.to_string())?,
                };

                let base_sys = match cap_db.as_str() {
                    "ask_questions" => ASK_QUESTIONS_SYSTEM_PROMPT,
                    "deep_solve" => DEEP_SOLVE_SYSTEM_PROMPT,
                    "mastery_path" => MASTERY_PATH_SYSTEM_PROMPT,
                    "immersive_reading" => IMMERSIVE_READING_SYSTEM_PROMPT,
                    _ => DEFAULT_SYSTEM_PROMPT,
                };
                let mut full_sys = base_sys.to_string();
                if !persona_snippet.is_empty() {
                    let pname = persona_name.as_deref().unwrap_or("custom");
                    full_sys.push_str(&format!(
                        "\n\n<persona name=\"{pname}\">\n{persona_snippet}\n</persona>"
                    ));
                }
                if !mastery_snippet.is_empty() {
                    full_sys.push_str(&format!(
                        "\n\n<mastery_context>\n{mastery_snippet}\n</mastery_context>"
                    ));
                }
                if !reading_snippet.is_empty() {
                    full_sys.push_str(&format!(
                        "\n\n<reading_context>\n{reading_snippet}\n</reading_context>"
                    ));
                }
                if !memory_snippet.is_empty() {
                    full_sys.push_str(&format!("\n\n<user_memory>\n{memory_snippet}\n</user_memory>"));
                }
                if !kb_prompt_list.is_empty() {
                    full_sys.push_str(&format!(
                        "\n\n<knowledge_bases>\nAttached knowledge bases: {}. Ground your answer in the attached `<knowledge_base_context>` document catalog and retrieved passages, and call the `rag` tool when additional targeted lookup is helpful.\n</knowledge_bases>",
                        kb_prompt_list.join(", ")
                    ));
                }
                if !requested_skills.is_empty() {
                    full_sys.push_str(&format!(
                        "\n\n<available_skills>\nRequested skills: {}. Call `read_skill` with the skill name to load its instructions before applying it.\n</available_skills>",
                        requested_skills.join(", ")
                    ));
                }
                if !requested_mcp.is_empty() {
                    full_sys.push_str(&format!(
                        "\n\n<configured_mcp_servers>\nEnabled MCP servers: {}. Use `mcp_call` with `server` (and optional `tool_name` + `arguments`) to discover or invoke remote tools.\n</configured_mcp_servers>",
                        requested_mcp.join(", ")
                    ));
                }
                let mut chat_msgs = vec![ChatMessage::system(full_sys)];
                for msg in branch {
                    if matches!(msg.role.as_str(), "user" | "assistant") {
                        chat_msgs.push(ChatMessage {
                            role: msg.role,
                            content: msg.content,
                            images: Vec::new(),
                            tool_calls: None,
                            tool_call_id: None,
                            name: None,
                            reasoning_content: None,
                        });
                    }
                }
                // Inject extracted attachment text into the final user prompt sent to the LLM
                // while keeping the persisted user message clean in SQLite.
                if !doc_attachment_texts.is_empty()
                    && let Some(last) = chat_msgs.last_mut()
                    && last.role == "user"
                {
                    last.content = effective_user_content.clone();
                }
                // If persist_user is false and the user message isn't already the final message
                // in the loaded branch (e.g., non-persisted ephemeral turn), append it.
                if !persist_user
                    && chat_msgs
                        .last()
                        .is_none_or(|m| m.role != "user" || m.content != effective_user_content)
                {
                    chat_msgs.push(ChatMessage::user(effective_user_content));
                }

                Ok((store, sid, turn.id, user_msg_id, chat_msgs))
            })
            .await
            .map_err(|e| format!("join error: {e}"))??;

        let bus = StreamBus::new(store.clone(), session_id.clone(), turn_id.clone());
        let cancel = CancellationToken::new();
        let done_notify = Arc::new(Notify::new());
        let (input_tx, _input_rx) = mpsc::channel(16);
        let pending_reply = Arc::new(Mutex::new(None));
        let seen_reply_command_ids = Arc::new(Mutex::new(HashSet::new()));

        {
            let mut guard = self.active.write().await;
            guard.insert(
                turn_id.clone(),
                ActiveTurnHandle {
                    session_id: session_id.clone(),
                    owner_id: self.owner_id.clone(),
                    bus: bus.clone(),
                    cancel: cancel.clone(),
                    done_notify: done_notify.clone(),
                    input_tx,
                    pending_reply: pending_reply.clone(),
                    seen_reply_command_ids,
                },
            );
        }

        let coordinator = self.clone();
        let client = self.client.clone();
        let registry = self.registry.clone();
        let sid_task = session_id.clone();
        let tid_task = turn_id.clone();
        let bus_task = bus.clone();

        let user_id_task = user_id.clone();

        tokio::spawn(async move {
            let terminal_event = match capability.as_str() {
                "deep_question" => {
                    run_deep_question_pipeline(CapabilityRunArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        topic: topic_raw,
                        config: config_overrides,
                        enabled_tools: mounted_tool_names,
                        knowledge_bases,
                        profile,
                        assistant_parent_id,
                        cancel,
                    })
                    .await
                }
                "deep_research" => {
                    run_deep_research_pipeline(CapabilityRunArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        topic: topic_raw,
                        config: config_overrides,
                        enabled_tools: mounted_tool_names,
                        knowledge_bases,
                        profile,
                        assistant_parent_id,
                        cancel,
                    })
                    .await
                }
                "visualize" => {
                    run_visualize_pipeline(CapabilityRunArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        topic: topic_raw,
                        config: config_overrides,
                        enabled_tools: mounted_tool_names,
                        knowledge_bases,
                        profile,
                        assistant_parent_id,
                        cancel,
                    })
                    .await
                }
                "audio_overview" => {
                    run_audio_overview_pipeline(CapabilityRunArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        topic: topic_raw,
                        config: config_overrides,
                        enabled_tools: mounted_tool_names,
                        knowledge_bases,
                        profile,
                        assistant_parent_id,
                        cancel,
                    })
                    .await
                }
                "math_animator" => {
                    run_math_animator_pipeline(CapabilityRunArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        topic: topic_raw,
                        config: config_overrides,
                        enabled_tools: mounted_tool_names,
                        knowledge_bases,
                        profile,
                        assistant_parent_id,
                        cancel,
                    })
                    .await
                }
                "video_lesson" => {
                    run_video_lesson_pipeline(CapabilityRunArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        topic: topic_raw,
                        config: config_overrides,
                        enabled_tools: mounted_tool_names,
                        knowledge_bases,
                        profile,
                        assistant_parent_id,
                        cancel,
                    })
                    .await
                }
                _ => {
                    run_agentic_turn_task(TurnTaskArgs {
                        client,
                        registry,
                        paths,
                        user_id: user_id_task,
                        is_admin,
                        store,
                        bus: bus_task.clone(),
                        capability,
                        language,
                        profile,
                        history,
                        tool_schemas,
                        assistant_parent_id,
                        cancel,
                        pending_reply,
                        knowledge_bases,
                        user_query: topic_raw,
                    })
                    .await
                }
            };

            // Release active turn ownership BEFORE broadcasting the terminal event so clients
            // that immediately send a follow-up `start_turn` or `regenerate` on `done` never
            // hit `ActiveTurnConflict` or `regenerate_busy`.
            {
                let mut guard = coordinator.active.write().await;
                guard.remove(&tid_task);
            }
            if let Some(ev) = terminal_event {
                bus_task.broadcast_event(ev);
            }
            done_notify.notify_waiters();
            tracing::debug!(session_id = %sid_task, turn_id = %tid_task, "Native chat turn finished");
        });

        Ok((session_id, turn_id))
    }

    /// Re-run the last user message in `session_id` as a sibling assistant branch off that
    /// same user row, matching `request_preparer.py::regenerate_last_turn`.
    pub async fn regenerate_last_turn(
        &self,
        paths: RuntimePaths,
        user_id: String,
        is_admin: bool,
        session_id: String,
        overrides: &Map<String, Value>,
    ) -> Result<RegenerateOutcome, String> {
        let sid = session_id.trim().to_string();
        if sid.is_empty() {
            return Err("nothing_to_regenerate".to_string());
        }
        if self.active_native_turn_for_session(&sid).await.is_some() {
            return Err("regenerate_busy".to_string());
        }

        let db_path = db_path_for_user(&paths, &user_id, is_admin);
        let sid_q = sid.clone();
        let (session, last_user, has_active) =
            tokio::task::spawn_blocking(move || -> Result<_, String> {
                let store = SqliteSessionStore::open(db_path).map_err(|e| e.to_string())?;
                let session = store.get_session(&sid_q).map_err(|e| e.to_string())?;
                let active = store
                    .list_active_turns(&sid_q)
                    .map_err(|e| e.to_string())?
                    .into_iter()
                    .next()
                    .is_some();
                let last_user = store
                    .get_last_message(&sid_q, Some("user"))
                    .map_err(|e| e.to_string())?;
                Ok((session, last_user, active))
            })
            .await
            .map_err(|e| format!("join error: {e}"))??;

        let Some(session) = session else {
            return Err("nothing_to_regenerate".to_string());
        };
        if has_active {
            return Err("regenerate_busy".to_string());
        }
        let Some(last_user) = last_user else {
            return Err("nothing_to_regenerate".to_string());
        };

        let prefs = session.preferences.as_object();
        let pick_str_vec = |key: &str| -> Vec<String> {
            overrides
                .get(key)
                .or_else(|| prefs.and_then(|p| p.get(key)))
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default()
        };

        let capability = overrides
            .get("capability")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                let c = last_user.capability.trim();
                (!c.is_empty()).then_some(c)
            })
            .or_else(|| {
                prefs
                    .and_then(|p| p.get("capability"))
                    .and_then(Value::as_str)
            })
            .unwrap_or("chat")
            .to_string();

        let tools_vec = pick_str_vec("tools");
        let llm_selection = overrides
            .get("llm_selection")
            .cloned()
            .or_else(|| prefs.and_then(|p| p.get("llm_selection")).cloned());

        let payload = StartTurnPayload {
            content: last_user.content.clone(),
            capability: Some(capability),
            session_id: Some(sid.clone()),
            tools: if tools_vec.is_empty() {
                None
            } else {
                Some(tools_vec)
            },
            knowledge_bases: pick_str_vec("knowledge_bases"),
            skills: pick_str_vec("skills"),
            mcp: pick_str_vec("mcp"),
            language: overrides
                .get("language")
                .and_then(Value::as_str)
                .map(str::to_owned),
            reply_language_override: prefs
                .and_then(|p| p.get("reply_language_override"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            llm_selection,
            mastery_path_id: overrides
                .get("mastery_path_id")
                .and_then(Value::as_str)
                .or_else(|| {
                    prefs
                        .and_then(|p| p.get("mastery_path_id"))
                        .and_then(Value::as_str)
                })
                .map(str::to_owned),
            reading_material_id: overrides
                .get("reading_material_id")
                .and_then(Value::as_str)
                .or_else(|| {
                    prefs
                        .and_then(|p| p.get("reading_material_id"))
                        .and_then(Value::as_str)
                })
                .map(str::to_owned),
            attachments: last_user.attachments.clone(),
            parent_message_id: Some(json!(last_user.id)),
            persist_user_message: false,
            regenerate: true,
            ..Default::default()
        };

        let profile = resolve_active_llm(&paths, payload.llm_selection.as_ref());
        match check_native_admission_for_user(
            &payload,
            profile.as_ref(),
            &paths,
            &user_id,
            is_admin,
        ) {
            AdmissionDecision::NativeRust => {
                let llm = profile.expect("admitted profile");
                let (session_id, turn_id) = self
                    .start_native_chat_turn(paths, user_id, is_admin, payload, llm)
                    .await?;
                Ok(RegenerateOutcome::Native {
                    session_id,
                    turn_id,
                })
            }
            AdmissionDecision::FallbackPython(_) => Ok(RegenerateOutcome::FallbackPython),
        }
    }

    /// Submit a user's answer to a paused `ask_user` card (`waiting_input`),
    /// deduplicating retried `command_id`s idempotently.
    pub async fn submit_user_reply(
        &self,
        turn_id: &str,
        text: Option<String>,
        answers: Option<Vec<UserAnswer>>,
        command_id: &str,
    ) -> bool {
        let entry = {
            let guard = self.active.read().await;
            guard
                .get(turn_id)
                .map(|h| (h.pending_reply.clone(), h.seen_reply_command_ids.clone()))
        };
        let Some((pending_lock, seen_lock)) = entry else {
            return false;
        };

        if !command_id.trim().is_empty() {
            let seen = seen_lock.lock().await;
            if seen.contains(command_id) {
                return true;
            }
        }

        let formatted = format_user_reply(text.as_deref(), answers.as_deref());
        let sender = {
            let mut pending = pending_lock.lock().await;
            pending.take()
        };
        let Some(tx) = sender else {
            return false;
        };
        if !command_id.trim().is_empty() {
            seen_lock.lock().await.insert(command_id.to_string());
        }
        tx.send(formatted).is_ok()
    }

    /// Subscribe to a turn's durable events: replays SQLite `turn_events` with `seq > after_seq`,
    /// then tails live events until a terminal event (`done` or `turn_terminal` error) arrives.
    pub async fn subscribe_turn(
        &self,
        paths: RuntimePaths,
        user_id: String,
        is_admin: bool,
        turn_id: String,
        after_seq: i64,
    ) -> mpsc::Receiver<StreamEvent> {
        let (out_tx, out_rx) = mpsc::channel(256);
        let live_rx = {
            let guard = self.active.read().await;
            guard.get(&turn_id).map(|h| h.bus.subscribe())
        };
        let db_path = db_path_for_user(&paths, &user_id, is_admin);

        tokio::spawn(async move {
            let historical =
                load_turn_events_after(db_path.clone(), turn_id.clone(), after_seq).await;
            let mut last_sent = after_seq;
            let mut reached_terminal = false;

            for ev in historical {
                last_sent = last_sent.max(ev.seq);
                if ev.is_terminal() {
                    reached_terminal = true;
                }
                if out_tx.send(ev).await.is_err() {
                    return;
                }
            }
            if reached_terminal {
                return;
            }

            let Some(mut rx) = live_rx else {
                return;
            };
            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        if ev.seq <= last_sent {
                            continue;
                        }
                        last_sent = ev.seq;
                        let terminal = ev.is_terminal();
                        if out_tx.send(ev).await.is_err() || terminal {
                            break;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        let missed =
                            load_turn_events_after(db_path.clone(), turn_id.clone(), last_sent)
                                .await;
                        for ev in missed {
                            if ev.seq <= last_sent {
                                continue;
                            }
                            last_sent = ev.seq;
                            let terminal = ev.is_terminal();
                            if out_tx.send(ev).await.is_err() || terminal {
                                return;
                            }
                        }
                    }
                    Err(RecvError::Closed) => {
                        let tail =
                            load_turn_events_after(db_path.clone(), turn_id.clone(), last_sent)
                                .await;
                        for ev in tail {
                            if ev.seq <= last_sent {
                                continue;
                            }
                            if out_tx.send(ev).await.is_err() {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });

        out_rx
    }

    /// Cancel an active native turn and wait until its execution releases ownership.
    pub async fn cancel_turn_and_wait(&self, turn_id: &str) -> bool {
        let handle = {
            let guard = self.active.read().await;
            guard
                .get(turn_id)
                .map(|h| (h.cancel.clone(), h.done_notify.clone()))
        };
        let Some((cancel, notify)) = handle else {
            return false;
        };
        let notified = notify.notified();
        cancel.cancel();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), notified).await;
        true
    }

    /// Deliver mid-turn `user_input` to a running turn.
    pub async fn submit_user_input(&self, turn_id: &str, content: String) -> bool {
        let tx = {
            let guard = self.active.read().await;
            guard.get(turn_id).map(|h| h.input_tx.clone())
        };
        let Some(tx) = tx else {
            return false;
        };
        tx.send(content).await.is_ok()
    }
}

impl Default for TurnCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

fn format_user_reply(text: Option<&str>, answers: Option<&[UserAnswer]>) -> String {
    let mut parts = Vec::new();
    if let Some(ans) = answers {
        for item in ans {
            let qid = item.question_id.trim();
            let body = item.text.trim();
            if !qid.is_empty() && !body.is_empty() {
                parts.push(format!("[{qid}] {body}"));
            } else if !body.is_empty() {
                parts.push(body.to_string());
            }
        }
    }
    if parts.is_empty()
        && let Some(t) = text
        && !t.trim().is_empty()
    {
        parts.push(t.trim().to_string());
    }
    if parts.is_empty() {
        "User submitted an empty reply.".to_string()
    } else {
        format!("User answered:\n{}", parts.join("\n"))
    }
}

struct TurnTaskArgs {
    client: reqwest::Client,
    registry: NativeToolRegistry,
    paths: RuntimePaths,
    user_id: String,
    is_admin: bool,
    store: SqliteSessionStore,
    bus: StreamBus,
    capability: String,
    language: String,
    profile: ResolvedLlmProfile,
    history: Vec<ChatMessage>,
    tool_schemas: Vec<ToolSchema>,
    assistant_parent_id: Option<i64>,
    cancel: CancellationToken,
    pending_reply: Arc<Mutex<Option<oneshot::Sender<String>>>>,
    knowledge_bases: Vec<String>,
    user_query: String,
}

const MAX_AUTO_RAG_CONTEXT_CHARS: usize = 6_500;

/// Build grounded document catalog + pre-retrieved passages for all attached knowledge bases.
/// Ensures both tool-calling models and non-tool-calling OpenAI proxies receive the exact
/// uploaded document list and relevant passages before generating their first token.
async fn build_auto_rag_context_and_sources(args: &TurnTaskArgs) -> (String, Vec<Value>) {
    if args.knowledge_bases.is_empty() {
        return (String::new(), Vec::new());
    }
    let kb_root = args
        .paths
        .knowledge_bases_dir_for_user(&args.user_id, args.is_admin);
    let embedder = deeptutor_rag::embedder::resolve_active_embedding(&args.paths);
    let query = args.user_query.trim();
    let per_kb_top_k = if args.knowledge_bases.len() == 1 {
        5
    } else {
        3
    };

    let mut sections = Vec::new();
    let mut sources = Vec::new();
    let mut used_chars = 0usize;

    for raw_kb in &args.knowledge_bases {
        if args.cancel.is_cancelled() {
            break;
        }
        let kb_name = deeptutor_rag::index::normalize_kb_ref_name(raw_kb);
        if kb_name.is_empty() {
            continue;
        }
        let kb_dir = kb_root.join(&kb_name);
        if !kb_dir.is_dir() {
            continue;
        }
        let Ok(index) = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) else {
            continue;
        };
        if index.chunk_count().unwrap_or(0) == 0 {
            let _ = tokio::select! {
                () = args.cancel.cancelled() => break,
                res = index.sync_kb_directory(&kb_dir, &args.client, embedder.as_ref()) => res,
            };
        }

        let indexed_docs = index.list_indexed_documents().unwrap_or_default();
        let raw_files = deeptutor_rag::index::list_kb_raw_filenames(&kb_dir);

        let mut sec = format!("### Knowledge Base: {kb_name}\n");
        if indexed_docs.is_empty() && raw_files.is_empty() {
            sec.push_str("Documents: (none uploaded yet)\n");
        } else {
            if !indexed_docs.is_empty() {
                sec.push_str(&format!("Indexed documents ({}):\n", indexed_docs.len()));
                for doc in indexed_docs.iter().take(40) {
                    sec.push_str(&format!(
                        "- {} ({} chunks, {} chars)\n",
                        doc.filename, doc.chunk_count, doc.char_count
                    ));
                }
                if indexed_docs.len() > 40 {
                    sec.push_str(&format!(
                        "- ... and {} more documents\n",
                        indexed_docs.len() - 40
                    ));
                }
            }
            let indexed_names: HashSet<&str> =
                indexed_docs.iter().map(|d| d.filename.as_str()).collect();
            let unindexed: Vec<&String> = raw_files
                .iter()
                .filter(|rel| {
                    let fname = rel.rsplit('/').next().unwrap_or(rel.as_str());
                    !indexed_names.contains(fname) && !indexed_names.contains(rel.as_str())
                })
                .collect();
            if !unindexed.is_empty() {
                sec.push_str(&format!(
                    "Additional raw files ({}): {}\n",
                    unindexed.len(),
                    unindexed
                        .iter()
                        .take(20)
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
        }

        let mut hits = if !query.is_empty() && index.chunk_count().unwrap_or(0) > 0 {
            let search = tokio::select! {
                () = args.cancel.cancelled() => break,
                res = index.search(
                    &kb_name,
                    query,
                    "hybrid",
                    per_kb_top_k,
                    &args.client,
                    embedder.as_ref(),
                ) => res,
            };
            search.map(|r| r.hits).unwrap_or_default()
        } else {
            Vec::new()
        };

        let mut used_overview_fallback = false;
        if hits.is_empty() && index.chunk_count().unwrap_or(0) > 0 {
            hits = index.load_opening_chunks(3).unwrap_or_default();
            used_overview_fallback = !hits.is_empty();
        }

        if !hits.is_empty() {
            if used_overview_fallback {
                sec.push_str("\nDocument overview excerpts:\n");
            } else {
                sec.push_str("\nRetrieved passages matching the user's question:\n");
            }
            for (idx, h) in hits.iter().enumerate() {
                let block = format!(
                    "[{}] [{} #{}] (score={:.4})\n{}\n",
                    idx + 1,
                    h.filename,
                    h.chunk_index,
                    h.score,
                    h.snippet
                );
                if used_chars + sec.len() + block.len() > MAX_AUTO_RAG_CONTEXT_CHARS {
                    break;
                }
                sec.push_str(&block);
                sources.push(json!({
                    "type": "kb",
                    "kb_name": kb_name,
                    "title": h.filename,
                    "source": h.doc_id,
                    "chunk_id": h.chunk_id,
                    "score": h.score,
                    "snippet": h.snippet,
                }));
            }
        }

        used_chars += sec.len();
        sections.push(sec);
        if used_chars >= MAX_AUTO_RAG_CONTEXT_CHARS {
            break;
        }
    }

    if sections.is_empty() {
        return (String::new(), Vec::new());
    }

    let prompt_block = format!(
        "\n\n<knowledge_base_context>\n\
The user attached the following knowledge base(s). Use the document catalog and retrieved passages below as your primary factual source, cite the document titles/filenames accurately when answering, and call the `rag` tool if you need additional passages. Do NOT claim you cannot access the attached knowledge base.\n\n\
{}\n</knowledge_base_context>",
        sections.join("\n")
    );
    (prompt_block, sources)
}

fn push_unique_sources(target: &mut Vec<Value>, incoming: &[Value]) -> Vec<Value> {
    let mut existing_keys: HashSet<String> = target
        .iter()
        .filter_map(|s| {
            s.get("chunk_id")
                .or_else(|| s.get("source"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect();
    let mut added = Vec::new();
    for item in incoming {
        let key = item
            .get("chunk_id")
            .or_else(|| item.get("source"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let is_new = match key {
            Some(k) => existing_keys.insert(k),
            None => true,
        };
        if is_new {
            target.push(item.clone());
            added.push(item.clone());
        }
    }
    added
}

async fn run_agentic_turn_task(mut args: TurnTaskArgs) -> Option<StreamEvent> {
    let session_id = args.bus.session_id().to_string();
    let turn_id = args.bus.turn_id().to_string();
    let cap = args.capability.clone();

    let _ = args
        .bus
        .emit(
            StreamEventType::Session,
            "orchestrator",
            "",
            "",
            json!({
                "session_id": session_id,
                "turn_id": turn_id,
                "execution_runtime": "rust-native",
            }),
        )
        .await;
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            cap.clone(),
            "responding",
            "",
            json!({ "model": args.profile.model }),
        )
        .await;

    let mut total_usage = LlmUsage::default();
    let mut final_content = String::new();
    let mut all_sources: Vec<Value> = Vec::new();
    let mut terminal_err: Option<LlmError> = None;
    let solve_state = if cap == "deep_solve" {
        Some(Arc::new(Mutex::new(SolvePlanState::default())))
    } else {
        None
    };

    if !args.knowledge_bases.is_empty() && !args.cancel.is_cancelled() {
        let (kb_context_block, kb_sources) = build_auto_rag_context_and_sources(&args).await;
        if !kb_context_block.is_empty()
            && let Some(sys_msg) = args.history.first_mut()
            && sys_msg.role == "system"
        {
            sys_msg.content.push_str(&kb_context_block);
        }
        let added = push_unique_sources(&mut all_sources, &kb_sources);
        if !added.is_empty() {
            let _ = args
                .bus
                .emit(
                    StreamEventType::Sources,
                    cap.clone(),
                    "responding",
                    "",
                    json!({ "sources": added }),
                )
                .await;
        }
    }

    for iteration in 0..MAX_TOOL_ITERATIONS {
        if args.cancel.is_cancelled() {
            terminal_err = Some(LlmError::Cancelled);
            break;
        }

        let (chunk_tx, mut chunk_rx) = mpsc::channel::<LlmStreamChunk>(128);
        let cancel_step = args.cancel.clone();
        let client_step = args.client.clone();
        let profile_step = args.profile.clone();
        let messages_step = args.history.clone();
        let schemas_step = args.tool_schemas.clone();

        let step_handle = tokio::spawn(async move {
            stream_llm_step(
                &client_step,
                &profile_step,
                &messages_step,
                &schemas_step,
                cancel_step,
                chunk_tx,
            )
            .await
        });

        while let Some(chunk) = chunk_rx.recv().await {
            match chunk {
                LlmStreamChunk::Thinking(text) => {
                    let _ = args
                        .bus
                        .emit(
                            StreamEventType::Thinking,
                            cap.clone(),
                            "responding",
                            text,
                            json!({ "iteration": iteration }),
                        )
                        .await;
                }
                LlmStreamChunk::Content(text) => {
                    let _ = args
                        .bus
                        .emit(
                            StreamEventType::Content,
                            cap.clone(),
                            "responding",
                            text,
                            json!({ "iteration": iteration }),
                        )
                        .await;
                }
                LlmStreamChunk::Usage(_) | LlmStreamChunk::Done => {}
            }
        }

        let step = match step_handle.await {
            Ok(Ok(step)) => step,
            Ok(Err(err)) => {
                terminal_err = Some(err);
                break;
            }
            Err(e) => {
                terminal_err = Some(LlmError::ProviderStatus {
                    status: 500,
                    body: format!("stream task panicked: {e}"),
                });
                break;
            }
        };

        total_usage.accumulate(&step.usage);
        if !step.content.is_empty() {
            if !final_content.is_empty() {
                final_content.push_str("\n\n");
            }
            final_content.push_str(&step.content);
        }

        if step.tool_calls.is_empty() {
            break;
        }

        // Record assistant message carrying tool calls + reasoning_content.
        args.history.push(ChatMessage::assistant_with_tools(
            step.content.clone(),
            step.tool_calls.clone(),
            (!step.reasoning_content.is_empty()).then_some(step.reasoning_content.clone()),
        ));

        // Refuse truncated tool-call batches cleanly without executing partial args.
        if step.finish_was_truncated() {
            for call in &step.tool_calls {
                let parsed_args = serde_json::from_str::<Value>(&call.arguments)
                    .unwrap_or_else(|_| json!({ "arguments": call.arguments }));
                let _ = args
                    .bus
                    .emit(
                        StreamEventType::ToolCall,
                        cap.clone(),
                        "responding",
                        call.name.clone(),
                        json!({
                            "tool_name": call.name,
                            "tool_call_id": call.id,
                            "arguments": parsed_args,
                            "trace_kind": "tool_call",
                            "truncated": true,
                        }),
                    )
                    .await;
                let _ = args
                    .bus
                    .emit(
                        StreamEventType::ToolResult,
                        cap.clone(),
                        "responding",
                        TRUNCATED_TOOL_CALL_NOTICE,
                        json!({
                            "tool_name": call.name,
                            "tool_call_id": call.id,
                            "trace_kind": "tool_result",
                            "truncated": true,
                        }),
                    )
                    .await;
                args.history.push(ChatMessage::tool_result(
                    call.id.clone(),
                    call.name.clone(),
                    TRUNCATED_TOOL_CALL_NOTICE,
                ));
            }
            continue;
        }

        // Order non-pause tools before `ask_user` (matching PAUSE_LAST_TOOLS in tool_dispatch.py).
        let mut ordered_calls = step.tool_calls.clone();
        ordered_calls.sort_by_key(|c| usize::from(c.name == "ask_user"));

        let tool_ctx = ToolContext {
            paths: args.paths.clone(),
            user_id: args.user_id.clone(),
            is_admin: args.is_admin,
            http: args.client.clone(),
            llm: args.profile.clone(),
            language: args.language.clone(),
            cancel: args.cancel.clone(),
            solve_state: solve_state.clone(),
            knowledge_bases: args.knowledge_bases.clone(),
        };

        let mut pause_state: Option<(String, Value, usize)> = None;

        for call in ordered_calls {
            let parsed_args = serde_json::from_str::<Value>(&call.arguments)
                .unwrap_or_else(|_| Value::Object(Map::new()));
            let _ = args
                .bus
                .emit(
                    StreamEventType::ToolCall,
                    cap.clone(),
                    "responding",
                    call.name.clone(),
                    json!({
                        "tool_name": call.name,
                        "tool_call_id": call.id,
                        "arguments": parsed_args,
                        "trace_kind": "tool_call",
                    }),
                )
                .await;

            let output = match args.registry.get(&call.name) {
                Some(tool) => tool.execute(parsed_args, &tool_ctx).await,
                None => crate::tools::ToolOutput::err(format!(
                    "Unknown or unmounted native tool: {}",
                    call.name
                )),
            };

            if !output.sources.is_empty() {
                let added = push_unique_sources(&mut all_sources, &output.sources);
                if !added.is_empty() {
                    let _ = args
                        .bus
                        .emit(
                            StreamEventType::Sources,
                            cap.clone(),
                            "responding",
                            "",
                            json!({ "sources": added }),
                        )
                        .await;
                }
            }

            let mut result_meta = json!({
                "tool_name": call.name,
                "tool_call_id": call.id,
                "success": output.success,
                "trace_kind": "tool_result",
                "tool_metadata": output.metadata,
            });
            if let Some(ref ask_payload) = output.pause_for_user
                && let Some(obj) = result_meta.as_object_mut()
            {
                obj.insert("ask_user".to_string(), ask_payload.clone());
            }

            let _ = args
                .bus
                .emit(
                    StreamEventType::ToolResult,
                    cap.clone(),
                    "responding",
                    output.content.clone(),
                    result_meta,
                )
                .await;

            let msg_idx = args.history.len();
            args.history.push(ChatMessage::tool_result(
                call.id.clone(),
                call.name.clone(),
                output.content,
            ));

            if let Some(ask_payload) = output.pause_for_user
                && pause_state.is_none()
            {
                pause_state = Some((call.id.clone(), ask_payload, msg_idx));
            }
        }

        // If `ask_user` paused the turn, persist `waiting_input`, emit `wait_for_input`,
        // await `submit_user_reply` or cancel, then substitute the answer into role=tool!
        if let Some((pause_call_id, ask_payload, msg_idx)) = pause_state {
            let store_wait = args.store.clone();
            let tid_wait = turn_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_wait.update_turn_status(&tid_wait, "waiting_input");
            })
            .await;

            let (reply_tx, reply_rx) = oneshot::channel::<String>();
            {
                let mut guard = args.pending_reply.lock().await;
                *guard = Some(reply_tx);
            }

            let _ = args
                .bus
                .emit(
                    StreamEventType::WaitForInput,
                    cap.clone(),
                    "responding",
                    format_ask_user_prompt(&ask_payload),
                    json!({
                        "ask_user": ask_payload,
                        "tool_call_id": pause_call_id,
                    }),
                )
                .await;

            let reply = tokio::select! {
                () = args.cancel.cancelled() => {
                    args.pending_reply.lock().await.take();
                    terminal_err = Some(LlmError::Cancelled);
                    break;
                }
                res = reply_rx => res.ok(),
            };

            let store_resume = args.store.clone();
            let tid_resume = turn_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_resume.update_turn_status(&tid_resume, "running");
            })
            .await;

            match reply {
                Some(answer_text) => {
                    if let Some(tool_msg) = args.history.get_mut(msg_idx) {
                        tool_msg.content = answer_text;
                    }
                }
                None => {
                    terminal_err = Some(LlmError::Cancelled);
                    break;
                }
            }
        }
    }

    match terminal_err {
        None => {
            let _ = args
                .bus
                .emit(
                    StreamEventType::StageEnd,
                    cap.clone(),
                    "responding",
                    "",
                    json!({}),
                )
                .await;

            let store_save = args.store.clone();
            let sid_save = session_id.clone();
            let content_save = final_content.clone();
            let tid_save = turn_id.clone();
            let cap_save = cap.clone();
            let model_save = args.profile.model.clone();
            let sources_save = all_sources.clone();
            let parent_id = args.assistant_parent_id;

            let assistant_msg_id = tokio::task::spawn_blocking(move || {
                let mut meta = json!({
                    "turn_id": tid_save,
                    "model": model_save,
                    "execution_runtime": "rust-native",
                });
                if !sources_save.is_empty()
                    && let Some(obj) = meta.as_object_mut()
                {
                    obj.insert("sources".to_string(), Value::Array(sources_save));
                }
                store_save
                    .add_message(
                        &sid_save,
                        "assistant",
                        &content_save,
                        &cap_save,
                        &[],
                        &[],
                        &meta,
                        parent_id,
                        parent_id.is_none(),
                    )
                    .ok()
            })
            .await
            .ok()
            .flatten();

            let cost_summary = json!({
                "model": args.profile.model,
                "prompt_tokens": total_usage.prompt_tokens,
                "completion_tokens": total_usage.completion_tokens,
                "total_tokens": total_usage.total_tokens,
            });

            let _ = args
                .bus
                .emit(
                    StreamEventType::Result,
                    cap.clone(),
                    "responding",
                    final_content.clone(),
                    json!({
                        "capability": cap,
                        "model": args.profile.model,
                        "cost_summary": cost_summary,
                        "assistant_message_id": assistant_msg_id,
                        "sources": all_sources,
                    }),
                )
                .await;

            let store_fin = args.store.clone();
            let tid_fin = turn_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_fin.finish_turn(&tid_fin, "completed", "", assistant_msg_id);
            })
            .await;

            args.bus
                .persist_only(
                    StreamEventType::Done,
                    "orchestrator",
                    "",
                    "",
                    json!({
                        "status": "completed",
                        "turn_terminal": true,
                        "capability": cap,
                        "assistant_message_id": assistant_msg_id,
                        "cost_summary": cost_summary,
                        "execution_runtime": "rust-native",
                    }),
                )
                .await
                .ok()
        }
        Some(LlmError::Cancelled) => {
            let store_fin = args.store.clone();
            let tid_fin = turn_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_fin.finish_turn(&tid_fin, "cancelled", "Cancelled by user", None);
            })
            .await;

            args.bus
                .persist_only(
                    StreamEventType::Done,
                    "orchestrator",
                    "",
                    "",
                    json!({
                        "status": "cancelled",
                        "turn_terminal": true,
                        "capability": cap,
                    }),
                )
                .await
                .ok()
        }
        Some(err) => {
            let err_msg = err.to_string();
            let store_fin = args.store.clone();
            let tid_fin = turn_id.clone();
            let err_db = err_msg.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_fin.finish_turn_with_failure(
                    &tid_fin,
                    "failed",
                    &err_db,
                    None,
                    TurnFailureCode::ProviderError.as_str(),
                    true,
                );
            })
            .await;

            args.bus
                .persist_only(
                    StreamEventType::Error,
                    cap.clone(),
                    "responding",
                    err_msg,
                    json!({
                        "turn_terminal": true,
                        "status": "failed",
                        "failure_code": TurnFailureCode::ProviderError.as_str(),
                        "retryable": true,
                    }),
                )
                .await
                .ok()
        }
    }
}

async fn load_turn_events_after(
    db_path: std::path::PathBuf,
    turn_id: String,
    after_seq: i64,
) -> Vec<StreamEvent> {
    tokio::task::spawn_blocking(move || {
        let Ok(store) = SqliteSessionStore::open(&db_path) else {
            return Vec::new();
        };
        let Ok(records) = store.get_turn_events_after(&turn_id, after_seq) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for rec in records {
            let Some(kind) = StreamEventType::from_wire_str(&rec.event_type) else {
                continue;
            };
            out.push(StreamEvent {
                event_type: kind,
                source: rec.source,
                stage: rec.stage,
                content: rec.content,
                metadata: rec.metadata,
                session_id: rec.session_id,
                turn_id: rec.turn_id,
                seq: rec.seq,
                timestamp: rec.timestamp,
                protocol_version: PROTOCOL_VERSION.to_string(),
            });
        }
        out
    })
    .await
    .unwrap_or_default()
}

fn load_persona_prompt_snippet(
    paths: &RuntimePaths,
    user_id: &str,
    is_admin: bool,
    persona_name: &str,
) -> String {
    let clean = persona_name.trim();
    if clean.is_empty() || clean.contains('/') || clean.contains('\\') || clean.contains("..") {
        return String::new();
    }
    let own_file = paths
        .personas_dir_for_user(user_id, is_admin)
        .join(clean)
        .join("PERSONA.md");
    let admin_file = paths
        .personas_dir_for_user("local-admin", true)
        .join(clean)
        .join("PERSONA.md");
    let raw = std::fs::read_to_string(&own_file)
        .or_else(|_| std::fs::read_to_string(&admin_file))
        .unwrap_or_default();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    // Strip optional YAML frontmatter (`---\n...\n---`).
    let body = if let Some(rest) = trimmed.strip_prefix("---") {
        if let Some(end_idx) = rest.find("\n---") {
            rest[end_idx + 4..].trim()
        } else {
            trimmed
        }
    } else {
        trimmed
    };
    body.chars().take(6000).collect()
}

fn auto_title(content: &str) -> String {
    let first_line = content.lines().next().unwrap_or("").trim();
    if first_line.is_empty() {
        "New conversation".to_string()
    } else {
        first_line.chars().take(60).collect()
    }
}

/// Load a compact ground-truth mastery path snippet from `mastery.sqlite3` so
/// Guided Learning (`mastery_path`) turns know the topic name, goal, module
/// objectives, and next unmastered knowledge point.
fn load_mastery_context_snippet(
    paths: &RuntimePaths,
    user_id: &str,
    is_admin: bool,
    path_id: Option<&str>,
) -> String {
    let Some(pid) = path_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return String::new();
    };
    let db_path = paths
        .mastery_dir_for_user(user_id, is_admin)
        .join("mastery.sqlite3");
    if !db_path.is_file() {
        return format!("Mastery path ID: {pid}");
    }
    let Ok(conn) = Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
        return format!("Mastery path ID: {pid}");
    };
    let state_raw: Option<String> = conn
        .query_row(
            "SELECT state_json FROM mastery_paths WHERE path_id = ?1",
            params![pid],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten();
    let meta: Option<(String, String)> = conn
        .query_row(
            "SELECT goal, description FROM mastery_topic_meta WHERE path_id = ?1",
            params![pid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .ok()
        .flatten();

    let state: Value = state_raw
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_else(|| json!({}));

    let mut lines = Vec::new();
    let name = state
        .get("book_title")
        .or_else(|| state.get("topic_name"))
        .or_else(|| state.get("name"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(pid);
    lines.push(format!("Topic: {name} (id={pid})"));
    if let Some((goal, desc)) = meta {
        if !goal.trim().is_empty() {
            lines.push(format!("Goal: {}", goal.trim()));
        }
        if !desc.trim().is_empty() {
            lines.push(format!("Description: {}", desc.trim()));
        }
    }

    if let Some(modules) = state.get("modules").and_then(Value::as_array) {
        let mut total_kps = 0usize;
        let mut mastered_kps = 0usize;
        let mut next_kp: Option<String> = None;
        let mut outline = Vec::new();
        for m in modules {
            let m_name = m
                .get("name")
                .or_else(|| m.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("Module");
            let mut kp_summaries = Vec::new();
            if let Some(kps) = m.get("knowledge_points").and_then(Value::as_array) {
                for kp in kps {
                    total_kps += 1;
                    let kp_name = kp
                        .get("name")
                        .or_else(|| kp.get("title"))
                        .and_then(Value::as_str)
                        .unwrap_or("Objective");
                    let status = kp.get("status").and_then(Value::as_str).unwrap_or("new");
                    if status == "mastered" {
                        mastered_kps += 1;
                    } else if next_kp.is_none() {
                        next_kp = Some(format!("{m_name} -> {kp_name} ({status})"));
                    }
                    kp_summaries.push(format!("{kp_name} [{status}]"));
                }
            }
            outline.push(format!("- {m_name}: {}", kp_summaries.join(", ")));
        }
        lines.push(format!("Progress: {mastered_kps}/{total_kps} mastered"));
        if let Some(next) = next_kp {
            lines.push(format!("Next recommended objective: {next}"));
        }
        if !outline.is_empty() {
            lines.push("Curriculum map:".to_string());
            lines.extend(outline.into_iter().take(12));
        }
    }

    lines.join("\n").chars().take(1800).collect()
}

/// Load a grounded reading context snippet (manifest, outline, active viewport unit,
/// deterministic locate pre-pass hits, and annotations) for `immersive_reading` turns.
fn load_reading_context_snippet(
    paths: &RuntimePaths,
    user_id: &str,
    is_admin: bool,
    material_id: Option<&str>,
    viewport: Option<&Value>,
    user_query: &str,
) -> String {
    let Some(mid) = material_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return "No reading material is currently open in the reader.".to_string();
    };
    let reading_dir = paths.reading_dir_for_user(user_id, is_admin);
    let catalog_db = reading_dir.join("_catalog.sqlite3");
    let content_id: Option<String> = if catalog_db.is_file() {
        Connection::open_with_flags(&catalog_db, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .ok()
            .and_then(|conn| {
                conn.query_row(
                    "SELECT content_id FROM reading_materials WHERE material_id = ?1",
                    params![mid],
                    |r| r.get::<_, String>(0),
                )
                .optional()
                .ok()
                .flatten()
            })
    } else {
        None
    }
    .or_else(|| {
        reading_dir
            .join(mid)
            .join("manifest.json")
            .is_file()
            .then(|| mid.to_string())
    });

    let Some(cid) = content_id else {
        return format!("Reading material '{mid}' was not found on disk.");
    };
    let cdir = reading_dir.join(&cid);
    let manifest: Value = std::fs::read_to_string(cdir.join("manifest.json"))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| json!({}));
    let title = manifest["title"].as_str().unwrap_or(mid);
    let unit_kind = manifest["unit"].as_str().unwrap_or("section");
    let unit_count = manifest["unit_count"].as_u64().unwrap_or(1) as usize;

    let saved_pos_loc = std::fs::read_to_string(cdir.join("positions").join(format!("{mid}.json")))
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v["locator"].as_u64())
        .unwrap_or(1) as usize;
    let active_loc = viewport
        .and_then(|vp| vp.get("locator").and_then(Value::as_u64))
        .map(|n| n as usize)
        .unwrap_or(saved_pos_loc)
        .clamp(1, unit_count.max(1));

    let mut lines = vec![format!(
        "Open Material: {title} (id={mid}, {unit_count} {unit_kind}s, active {unit_kind}={active_loc})"
    )];

    if let Some(sel) = viewport
        .and_then(|vp| vp.get("selection").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let clipped: String = sel.chars().take(1200).collect();
        lines.push(format!("Selected passage:\n\"{clipped}\""));
    }

    if let Ok(raw_outline) = std::fs::read_to_string(cdir.join("outline.json"))
        && let Ok(Value::Array(items)) = serde_json::from_str::<Value>(&raw_outline)
        && !items.is_empty()
    {
        let outline_str: Vec<String> = items
            .iter()
            .take(10)
            .map(|it| {
                format!(
                    "- {unit_kind} {}: {}",
                    it["locator"].as_u64().unwrap_or(1),
                    it["title"].as_str().unwrap_or("Section")
                )
            })
            .collect();
        lines.push(format!("Outline:\n{}", outline_str.join("\n")));
    }

    if let Ok(active_text) =
        std::fs::read_to_string(cdir.join("units").join(format!("{active_loc:04}.txt")))
        && !active_text.trim().is_empty()
    {
        let clipped: String = active_text.trim().chars().take(1600).collect();
        lines.push(format!("Active {unit_kind} {active_loc} text:\n{clipped}"));
    }

    // Deterministic locate pre-pass matching query tokens across other units
    let query_terms: Vec<String> = user_query
        .split(|c: char| !c.is_alphanumeric())
        .map(|w| w.to_ascii_lowercase())
        .filter(|w| w.chars().count() >= 3)
        .take(6)
        .collect();
    if !query_terms.is_empty() && unit_count > 1 {
        let mut hits = Vec::new();
        for loc in 1..=unit_count.min(40) {
            if loc == active_loc {
                continue;
            }
            if let Ok(txt) =
                std::fs::read_to_string(cdir.join("units").join(format!("{loc:04}.txt")))
            {
                let lower = txt.to_ascii_lowercase();
                if query_terms.iter().any(|t| lower.contains(t)) {
                    let snippet: String = txt.trim().chars().take(240).collect();
                    hits.push(format!("- [{unit_kind} {loc}] {snippet}"));
                    if hits.len() >= 3 {
                        break;
                    }
                }
            }
        }
        if !hits.is_empty() {
            lines.push(format!(
                "Matching passages in material:\n{}",
                hits.join("\n")
            ));
        }
    }

    lines.join("\n\n").chars().take(4200).collect()
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::Json as AxumJson;
    use axum::response::sse::{Event, Sse};
    use axum::routing::post;
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    use super::*;

    async fn start_mock_openai_sse() -> String {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"<think>check 2+2</think>"}}]}"#,
                    )),
                    Ok(Event::default()
                        .data(r#"{"choices":[{"delta":{"content":"2 + 2 = "}}]}"#)),
                    Ok(Event::default().data(r#"{"choices":[{"delta":{"content":"4"}}]}"#)),
                    Ok(Event::default().data(
                        r#"{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":8,"total_tokens":20}}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ];
                Sse::new(futures_util::stream::iter(events))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/v1")
    }

    #[tokio::test]
    async fn executes_native_chat_turn_persists_sqlite_and_replays_events() {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let base_url = start_mock_openai_sse().await;
        let profile = ResolvedLlmProfile {
            binding: "openai".to_string(),
            api_format: "openai".to_string(),
            base_url,
            api_key: "sk-mock".to_string(),
            model: "mock-gpt".to_string(),
            extra_headers: HashMap::new(),
        };

        let coordinator = TurnCoordinator::new();
        let payload = StartTurnPayload {
            content: "What is 2+2?".to_string(),
            capability: Some("chat".to_string()),
            persist_user_message: true,
            ..Default::default()
        };

        let (sid, tid) = coordinator
            .start_native_chat_turn(paths.clone(), "local-admin".into(), true, payload, profile)
            .await
            .unwrap();

        let mut rx = coordinator
            .subscribe_turn(paths.clone(), "local-admin".into(), true, tid.clone(), 0)
            .await;

        let mut thinking = String::new();
        let mut content = String::new();
        let mut saw_done = false;
        while let Some(ev) = rx.recv().await {
            match ev.event_type {
                StreamEventType::Thinking => thinking.push_str(&ev.content),
                StreamEventType::Content => content.push_str(&ev.content),
                StreamEventType::Done => {
                    saw_done = true;
                    assert_eq!(ev.metadata["status"], "completed");
                    assert_eq!(ev.metadata["cost_summary"]["total_tokens"], 20);
                }
                _ => {}
            }
        }
        assert!(saw_done);
        assert_eq!(thinking, "check 2+2");
        assert_eq!(content, "2 + 2 = 4");

        let db_path = db_path_for_user(&paths, "local-admin", true);
        let store = SqliteSessionStore::open(&db_path).unwrap();
        let detail = store.get_session_with_messages(&sid).unwrap().unwrap();
        assert_eq!(detail.messages.len(), 2);
        assert_eq!(detail.messages[1].content, "2 + 2 = 4");

        let mut replay_rx = coordinator
            .subscribe_turn(paths, "local-admin".into(), true, tid, 2)
            .await;
        let mut replayed_seqs = Vec::new();
        while let Some(ev) = replay_rx.recv().await {
            replayed_seqs.push(ev.seq);
        }
        assert!(!replayed_seqs.is_empty());
        assert!(replayed_seqs.iter().all(|&s| s > 2));
    }

    #[tokio::test]
    async fn executes_ask_user_pause_resume_and_regenerate_sibling_branch() {
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_srv = counter.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |AxumJson(body): AxumJson<Value>| {
                let c = counter_srv.clone();
                async move {
                    let call_num = c.fetch_add(1, Ordering::SeqCst);
                    let events = if call_num == 0 {
                        // Round 1: emit ask_user tool call
                        vec![
                            Ok::<Event, Infallible>(Event::default().data(
                                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_ask_1","type":"function","function":{"name":"ask_user","arguments":"{\"questions\":[{\"id\":\"q1\",\"prompt\":\"Beginner or Advanced?\",\"options\":[{\"label\":\"Beginner\"},{\"label\":\"Advanced\"}]}]}"}}]}}]}"#,
                            )),
                            Ok(Event::default().data(
                                r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22}}"#,
                            )),
                            Ok(Event::default().data("[DONE]")),
                        ]
                    } else if call_num == 1 {
                        // Round 2: verify tool message carries user's reply and produce tailored answer
                        let msgs = body["messages"].as_array().unwrap();
                        let saw_reply = msgs.iter().any(|m| {
                            m["role"] == "tool"
                                && m["content"]
                                    .as_str()
                                    .is_some_and(|s| s.contains("Beginner"))
                        });
                        let text = if saw_reply {
                            "Here is a beginner-friendly guide!"
                        } else {
                            "Missing reply!"
                        };
                        vec![
                            Ok(Event::default().data(format!(
                                r#"{{"choices":[{{"delta":{{"content":"{text}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":15,"completion_tokens":7,"total_tokens":22}}}}"#
                            ))),
                            Ok(Event::default().data("[DONE]")),
                        ]
                    } else {
                        // Call 3 (regenerate): produce regenerated sibling answer
                        vec![
                            Ok(Event::default().data(
                                r#"{"choices":[{"delta":{"content":"Regenerated sibling reply!"},"finish_reason":"stop"}]}"#,
                            )),
                            Ok(Event::default().data("[DONE]")),
                        ]
                    };
                    Sse::new(futures_util::stream::iter(events))
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        std::fs::create_dir_all(paths.settings_dir()).unwrap();
        std::fs::write(
            paths.settings_dir().join("model_catalog.json"),
            json!({
                "services": {
                    "llm": {
                        "active_profile_id": "p1",
                        "active_model_id": "m1",
                        "profiles": [{
                            "id": "p1",
                            "binding": "openai",
                            "api_format": "openai",
                            "base_url": format!("http://{addr}/v1"),
                            "api_key": "sk-mock",
                            "models": [{"id": "m1", "model": "mock-gpt"}]
                        }]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let profile = resolve_active_llm(&paths, None).unwrap();
        let coordinator = TurnCoordinator::new();
        let payload = StartTurnPayload {
            content: "Teach me Rust lifetimes".to_string(),
            capability: Some("ask_questions".to_string()),
            persist_user_message: true,
            ..Default::default()
        };

        let (sid, tid) = coordinator
            .start_native_chat_turn(paths.clone(), "local-admin".into(), true, payload, profile)
            .await
            .unwrap();

        let mut rx = coordinator
            .subscribe_turn(paths.clone(), "local-admin".into(), true, tid.clone(), 0)
            .await;

        let mut saw_wait = false;
        let mut final_text = String::new();
        while let Some(ev) = rx.recv().await {
            match ev.event_type {
                StreamEventType::WaitForInput => {
                    saw_wait = true;
                    assert_eq!(ev.metadata["tool_call_id"], "call_ask_1");
                    // Active turn status should now be waiting_input
                    let info = coordinator
                        .check_active_turn(&paths, "local-admin", true, &sid)
                        .await;
                    assert_eq!(info.status, "waiting_input");

                    // Submit user reply and verify idempotent retry on same command_id
                    let answers = vec![UserAnswer {
                        question_id: "q1".to_string(),
                        text: "Beginner".to_string(),
                    }];
                    assert!(
                        coordinator
                            .submit_user_reply(&tid, None, Some(answers.clone()), "cmd_1")
                            .await
                    );
                    assert!(
                        coordinator
                            .submit_user_reply(&tid, None, Some(answers), "cmd_1")
                            .await
                    );
                }
                StreamEventType::Content => final_text.push_str(&ev.content),
                StreamEventType::Done => break,
                _ => {}
            }
        }
        assert!(saw_wait);
        assert_eq!(final_text, "Here is a beginner-friendly guide!");

        // Regenerate last turn -> creates a sibling assistant message sharing the same parent_message_id
        let regen = coordinator
            .regenerate_last_turn(
                paths.clone(),
                "local-admin".into(),
                true,
                sid.clone(),
                &Map::new(),
            )
            .await
            .unwrap();
        let RegenerateOutcome::Native {
            turn_id: regen_tid, ..
        } = regen
        else {
            panic!("expected native regenerate");
        };
        let mut rx2 = coordinator
            .subscribe_turn(paths.clone(), "local-admin".into(), true, regen_tid, 0)
            .await;
        let mut regen_text = String::new();
        while let Some(ev) = rx2.recv().await {
            if ev.event_type == StreamEventType::Content {
                regen_text.push_str(&ev.content);
            }
            if ev.event_type == StreamEventType::Done {
                break;
            }
        }
        assert_eq!(regen_text, "Regenerated sibling reply!");

        let db_path = db_path_for_user(&paths, "local-admin", true);
        let store = SqliteSessionStore::open(&db_path).unwrap();
        let detail = store.get_session_with_messages(&sid).unwrap().unwrap();
        assert_eq!(detail.messages.len(), 3);
        let user_id = detail.messages[0].id;
        assert_eq!(detail.messages[1].parent_message_id, Some(user_id));
        assert_eq!(detail.messages[2].parent_message_id, Some(user_id));
    }
}
