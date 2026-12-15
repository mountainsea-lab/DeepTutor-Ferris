//! Native multi-stage Capability pipelines for DeepTutor Phase 2.3:
//! - `deep_question`: custom mode (`ideation` -> `generation` -> per-question cards + `summary.results`)
//! - `deep_research`: two-stage `outline_preview` (`rephrasing` -> `decomposing`) and
//!   confirmed-outline execution (`researching` with `web_search`/`paper_search` -> `reporting`).

use deeptutor_config::RuntimePaths;
use deeptutor_store::SqliteSessionStore;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::llm_config::ResolvedLlmProfile;
use crate::protocol::{StreamEvent, StreamEventType, TurnFailureCode};
use crate::sse_client::{
    ChatMessage, LlmError, LlmStreamChunk, LlmUsage, complete_text, stream_llm_step,
};
use crate::stream_bus::StreamBus;
use crate::tools::{NativeToolRegistry, ToolContext};

pub struct CapabilityRunArgs {
    pub client: reqwest::Client,
    pub registry: NativeToolRegistry,
    pub paths: RuntimePaths,
    pub user_id: String,
    pub is_admin: bool,
    pub store: SqliteSessionStore,
    pub bus: StreamBus,
    pub capability: String,
    pub language: String,
    pub topic: String,
    pub config: Map<String, Value>,
    pub enabled_tools: Vec<String>,
    pub knowledge_bases: Vec<String>,
    pub profile: ResolvedLlmProfile,
    pub assistant_parent_id: Option<i64>,
    pub cancel: CancellationToken,
}

fn parse_first_json_value(raw: &str) -> Option<Value> {
    let trimmed = raw.trim();
    if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
        return Some(v);
    }
    // Strip markdown code fences if wrapped
    if let Some(start) = trimmed.find("```") {
        let rest = &trimmed[start + 3..];
        let body_start = rest.find('\n').map(|i| i + 1).unwrap_or(0);
        let after = &rest[body_start..];
        if let Some(end) = after.find("```")
            && let Ok(v) = serde_json::from_str::<Value>(after[..end].trim())
        {
            return Some(v);
        }
    }
    // Fallback: locate outermost {...} or [...]
    for (open, close) in [('{', '}'), ('[', ']')] {
        if let (Some(s), Some(e)) = (trimmed.find(open), trimmed.rfind(close))
            && e > s
            && let Ok(v) = serde_json::from_str::<Value>(&trimmed[s..=e])
        {
            return Some(v);
        }
    }
    None
}

async fn finish_and_persist_terminal(
    store: &SqliteSessionStore,
    bus: &StreamBus,
    capability: &str,
    assistant_msg_id: Option<i64>,
    cost_summary: Value,
    err: Option<LlmError>,
) -> Option<StreamEvent> {
    let tid = bus.turn_id().to_string();
    match err {
        None => {
            let store_fin = store.clone();
            let tid_fin = tid.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_fin.finish_turn(&tid_fin, "completed", "", assistant_msg_id);
            })
            .await;
            bus.persist_only(
                StreamEventType::Done,
                "orchestrator",
                "",
                "",
                json!({
                    "status": "completed",
                    "turn_terminal": true,
                    "capability": capability,
                    "assistant_message_id": assistant_msg_id,
                    "cost_summary": cost_summary,
                    "execution_runtime": "rust-native",
                }),
            )
            .await
            .ok()
        }
        Some(LlmError::Cancelled) => {
            let store_fin = store.clone();
            let tid_fin = tid.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_fin.finish_turn(&tid_fin, "cancelled", "Cancelled by user", None);
            })
            .await;
            bus.persist_only(
                StreamEventType::Done,
                "orchestrator",
                "",
                "",
                json!({
                    "status": "cancelled",
                    "turn_terminal": true,
                    "capability": capability,
                }),
            )
            .await
            .ok()
        }
        Some(other) => {
            let msg = other.to_string();
            let store_fin = store.clone();
            let tid_fin = tid.clone();
            let msg_db = msg.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = store_fin.finish_turn(&tid_fin, "failed", &msg_db, None);
            })
            .await;
            bus.persist_only(
                StreamEventType::Error,
                capability,
                "",
                msg,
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

// ── 1. deep_question (ideation -> generation) ───────────────────────

pub async fn run_deep_question_pipeline(args: CapabilityRunArgs) -> Option<StreamEvent> {
    let sid = args.bus.session_id().to_string();
    let tid = args.bus.turn_id().to_string();
    let topic = args
        .config
        .get("topic")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&args.topic)
        .trim()
        .to_string();

    let _ = args
        .bus
        .emit(
            StreamEventType::Session,
            "orchestrator",
            "",
            "",
            json!({
                "session_id": sid,
                "turn_id": tid,
                "execution_runtime": "rust-native",
            }),
        )
        .await;

    if topic.is_empty() {
        return finish_and_persist_terminal(
            &args.store,
            &args.bus,
            "deep_question",
            None,
            json!({}),
            Some(LlmError::ProviderStatus {
                status: 400,
                body: "Topic is required for custom question generation.".to_string(),
            }),
        )
        .await;
    }

    let num_questions = args
        .config
        .get("num_questions")
        .and_then(Value::as_u64)
        .unwrap_or(3)
        .clamp(1, 10) as usize;
    let difficulty = args
        .config
        .get("difficulty")
        .and_then(Value::as_str)
        .unwrap_or("medium")
        .trim()
        .to_string();
    let question_types: Vec<String> = args
        .config
        .get("question_types")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .filter(|v: &Vec<String>| !v.is_empty())
        .unwrap_or_else(|| vec!["choice".to_string()]);

    let mut total_usage = LlmUsage::default();

    // Stage 1: ideation
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "deep_question",
            "ideation",
            "",
            json!({ "model": args.profile.model, "num_questions": num_questions }),
        )
        .await;

    let plan_prompt = format!(
        "Design a quiz plan for topic `{topic}` in language `{}`.\n\
         Generate exactly {num_questions} question templates with difficulty `{difficulty}` and types {:?}.\n\
         Return ONLY valid JSON: {{\"analysis\": \"...\", \"templates\": [{{\"id\": \"T1\", \"question_type\": \"choice\", \"difficulty\": \"{difficulty}\", \"focus\": \"...\"}}]}}.",
        args.language, question_types
    );
    let plan_res = complete_text(
        &args.client,
        &args.profile,
        &[
            ChatMessage::system(
                "You are an expert educational assessment designer. Output strictly valid JSON.",
            ),
            ChatMessage::user(plan_prompt),
        ],
        args.cancel.clone(),
    )
    .await;

    let (plan_text, plan_usage) = match plan_res {
        Ok(pair) => pair,
        Err(err) => {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "deep_question",
                None,
                json!({}),
                Some(err),
            )
            .await;
        }
    };
    total_usage.accumulate(&plan_usage);

    let parsed_plan = parse_first_json_value(&plan_text).unwrap_or_else(|| json!({}));
    let analysis = parsed_plan
        .get("analysis")
        .and_then(Value::as_str)
        .unwrap_or("Targeted practice questions for the requested topic.")
        .to_string();
    let mut templates: Vec<Value> = parsed_plan
        .get("templates")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .take(num_questions)
        .collect();
    if templates.is_empty() {
        for i in 0..num_questions {
            let qt = &question_types[i % question_types.len()];
            templates.push(json!({
                "id": format!("T{}", i + 1),
                "question_type": qt,
                "difficulty": difficulty,
                "focus": format!("{topic} (concept {})", i + 1),
            }));
        }
    }

    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "deep_question",
            "ideation",
            "",
            json!({ "template_count": templates.len() }),
        )
        .await;

    // Stage 2: generation
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "deep_question",
            "generation",
            "",
            json!({ "total_questions": templates.len() }),
        )
        .await;

    let mut results = Vec::new();
    let mut rendered_blocks = Vec::new();
    let total_q = templates.len();

    for (idx, tmpl) in templates.iter().enumerate() {
        if args.cancel.is_cancelled() {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "deep_question",
                None,
                json!({}),
                Some(LlmError::Cancelled),
            )
            .await;
        }
        let q_type = tmpl
            .get("question_type")
            .and_then(Value::as_str)
            .unwrap_or("choice");
        let focus = tmpl.get("focus").and_then(Value::as_str).unwrap_or(&topic);
        let q_diff = tmpl
            .get("difficulty")
            .and_then(Value::as_str)
            .unwrap_or(&difficulty);

        let gen_prompt = format!(
            "Create question #{} of {total_q} on topic `{topic}` (focus: `{focus}`, type: `{q_type}`, difficulty: `{q_diff}`, language: `{}`).\n\
             Return ONLY valid JSON with keys: \
             {{\"question\": \"...\", \"question_type\": \"{q_type}\", \"options\": {{\"A\": \"...\", \"B\": \"...\", \"C\": \"...\", \"D\": \"...\"}}, \"correct_answer\": \"A\", \"explanation\": \"...\", \"difficulty\": \"{q_diff}\", \"knowledge_point\": \"{focus}\"}}.",
            idx + 1,
            args.language
        );

        let gen_res = complete_text(
            &args.client,
            &args.profile,
            &[
                ChatMessage::system(
                    "You generate clear, accurate quiz items. Output strictly valid JSON.",
                ),
                ChatMessage::user(gen_prompt),
            ],
            args.cancel.clone(),
        )
        .await;

        let (raw_q, u) = match gen_res {
            Ok(pair) => pair,
            Err(err) => {
                return finish_and_persist_terminal(
                    &args.store,
                    &args.bus,
                    "deep_question",
                    None,
                    json!({}),
                    Some(err),
                )
                .await;
            }
        };
        total_usage.accumulate(&u);

        let parsed_q = parse_first_json_value(&raw_q).unwrap_or_else(|| json!({}));
        let q_id = format!("q_{}", idx + 1);
        let question_text = parsed_q
            .get("question")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(raw_q.trim())
            .to_string();
        let options = parsed_q
            .get("options")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let correct_answer = parsed_q
            .get("correct_answer")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let explanation = parsed_q
            .get("explanation")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let kp = parsed_q
            .get("knowledge_point")
            .and_then(Value::as_str)
            .unwrap_or(focus)
            .to_string();

        let qa_pair = json!({
            "question_id": q_id,
            "question": question_text,
            "question_type": parsed_q.get("question_type").and_then(Value::as_str).unwrap_or(q_type),
            "options": options,
            "correct_answer": correct_answer,
            "explanation": explanation,
            "difficulty": parsed_q.get("difficulty").and_then(Value::as_str).unwrap_or(q_diff),
            "knowledge_point": kp,
        });

        let md_card = format!(
            "### Question {}\n\n{}\n\n**Answer:** {}\n\n{}",
            idx + 1,
            question_text,
            correct_answer,
            explanation
        );
        rendered_blocks.push(md_card.clone());

        let _ = args
            .bus
            .emit(
                StreamEventType::Content,
                "deep_question",
                "generation",
                md_card,
                json!({
                    "call_kind": "quiz_question",
                    "trace_kind": "llm_output",
                    "question_index": idx,
                    "total_questions": total_q,
                    "qa_pair": qa_pair,
                }),
            )
            .await;

        results.push(json!({
            "qa_pair": qa_pair,
            "metadata": {},
        }));
    }

    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "deep_question",
            "generation",
            "",
            json!({}),
        )
        .await;

    let response_body = format!("{analysis}\n\n{}", rendered_blocks.join("\n\n"));
    let cost_summary = json!({
        "model": args.profile.model,
        "prompt_tokens": total_usage.prompt_tokens,
        "completion_tokens": total_usage.completion_tokens,
        "total_tokens": total_usage.total_tokens,
    });
    let summary = json!({
        "success": !results.is_empty(),
        "source": "topic",
        "requested": total_q,
        "template_count": total_q,
        "completed": results.len(),
        "failed": 0,
        "templates": templates,
        "results": results,
        "analysis": analysis,
    });

    let store_save = args.store.clone();
    let sid_save = sid.clone();
    let tid_save = tid.clone();
    let body_save = response_body.clone();
    let summary_save = summary.clone();
    let model_save = args.profile.model.clone();
    let parent_id = args.assistant_parent_id;
    let assistant_msg_id = tokio::task::spawn_blocking(move || {
        store_save
            .add_message(
                &sid_save,
                "assistant",
                &body_save,
                "deep_question",
                &[],
                &[],
                &json!({
                    "turn_id": tid_save,
                    "model": model_save,
                    "execution_runtime": "rust-native",
                    "summary": summary_save,
                    "mode": "custom",
                }),
                parent_id,
                parent_id.is_none(),
            )
            .ok()
    })
    .await
    .ok()
    .flatten();

    let _ = args
        .bus
        .emit(
            StreamEventType::Result,
            "deep_question",
            "generation",
            response_body,
            json!({
                "capability": "deep_question",
                "mode": "custom",
                "summary": summary,
                "cost_summary": cost_summary,
                "assistant_message_id": assistant_msg_id,
                "execution_runtime": "rust-native",
            }),
        )
        .await;

    finish_and_persist_terminal(
        &args.store,
        &args.bus,
        "deep_question",
        assistant_msg_id,
        cost_summary,
        None,
    )
    .await
}

// ── 2. deep_research (outline_preview + researching -> reporting) ───

pub async fn run_deep_research_pipeline(args: CapabilityRunArgs) -> Option<StreamEvent> {
    let sid = args.bus.session_id().to_string();
    let tid = args.bus.turn_id().to_string();
    let mut total_usage = LlmUsage::default();

    let _ = args
        .bus
        .emit(
            StreamEventType::Session,
            "orchestrator",
            "",
            "",
            json!({
                "session_id": sid,
                "turn_id": tid,
                "execution_runtime": "rust-native",
            }),
        )
        .await;

    let confirmed_outline: Option<Vec<(String, String)>> = args
        .config
        .get("confirmed_outline")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let title = item.get("title").and_then(Value::as_str)?.trim();
                    if title.is_empty() {
                        return None;
                    }
                    let overview = item
                        .get("overview")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    Some((title.to_string(), overview))
                })
                .collect()
        });

    let mode = args
        .config
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("auto")
        .to_string();
    let depth = args
        .config
        .get("depth")
        .and_then(Value::as_str)
        .unwrap_or("standard")
        .to_string();

    // ── Two-stage Call 1: rephrasing -> decomposing -> outline_preview ──
    if confirmed_outline.is_none() {
        let _ = args
            .bus
            .emit(
                StreamEventType::StageStart,
                "deep_research",
                "rephrasing",
                "",
                json!({ "research_status_key": "rephrase_topic" }),
            )
            .await;

        let rephrase_res = complete_text(
            &args.client,
            &args.profile,
            &[
                ChatMessage::system(
                    "Rewrite the user's research request into a single crisp, scoped research topic sentence in their language. Return ONLY the refined topic.",
                ),
                ChatMessage::user(args.topic.clone()),
            ],
            args.cancel.clone(),
        )
        .await;
        let (refined_raw, u1) = match rephrase_res {
            Ok(pair) => pair,
            Err(err) => {
                return finish_and_persist_terminal(
                    &args.store,
                    &args.bus,
                    "deep_research",
                    None,
                    json!({}),
                    Some(err),
                )
                .await;
            }
        };
        total_usage.accumulate(&u1);
        let refined_topic = {
            let t = refined_raw.trim();
            if t.is_empty() {
                args.topic.trim().to_string()
            } else {
                t.to_string()
            }
        };
        let _ = args
            .bus
            .emit(
                StreamEventType::StageEnd,
                "deep_research",
                "rephrasing",
                "",
                json!({ "topic": refined_topic }),
            )
            .await;

        let _ = args
            .bus
            .emit(
                StreamEventType::StageStart,
                "deep_research",
                "decomposing",
                "",
                json!({ "research_status_key": "decompose_target" }),
            )
            .await;

        let desired_blocks = args
            .config
            .get("manual_subtopics")
            .and_then(Value::as_u64)
            .unwrap_or(4)
            .clamp(2, 8);
        let decomp_prompt = format!(
            "Decompose the research topic `{refined_topic}` into {desired_blocks} non-overlapping sub-topics in language `{}`.\n\
             Return ONLY valid JSON: {{\"sub_topics\": [{{\"title\": \"...\", \"overview\": \"...\"}}]}}.",
            args.language
        );
        let decomp_res = complete_text(
            &args.client,
            &args.profile,
            &[
                ChatMessage::system("You are a research planner. Output strictly valid JSON."),
                ChatMessage::user(decomp_prompt),
            ],
            args.cancel.clone(),
        )
        .await;
        let (decomp_raw, u2) = match decomp_res {
            Ok(pair) => pair,
            Err(err) => {
                return finish_and_persist_terminal(
                    &args.store,
                    &args.bus,
                    "deep_research",
                    None,
                    json!({}),
                    Some(err),
                )
                .await;
            }
        };
        total_usage.accumulate(&u2);

        let mut sub_topics: Vec<Value> = parse_first_json_value(&decomp_raw)
            .and_then(|v| v.get("sub_topics").and_then(Value::as_array).cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|item| {
                let title = item.get("title").and_then(Value::as_str)?.trim();
                if title.is_empty() {
                    return None;
                }
                let overview = item
                    .get("overview")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                Some(json!({ "title": title, "overview": overview }))
            })
            .collect();
        if sub_topics.is_empty() {
            sub_topics.push(json!({
                "title": refined_topic,
                "overview": "Core foundations, methods, and open challenges."
            }));
        }

        let _ = args
            .bus
            .emit(
                StreamEventType::StageEnd,
                "deep_research",
                "decomposing",
                "",
                json!({ "sub_topic_count": sub_topics.len() }),
            )
            .await;

        let cost_summary = json!({
            "model": args.profile.model,
            "prompt_tokens": total_usage.prompt_tokens,
            "completion_tokens": total_usage.completion_tokens,
            "total_tokens": total_usage.total_tokens,
        });
        let research_config = json!({ "mode": mode, "depth": depth });

        // Flat top-level keys match `event.metadata.outline_preview` expected by web/!
        let _ = args
            .bus
            .emit(
                StreamEventType::Result,
                "deep_research",
                "decomposing",
                "",
                json!({
                    "capability": "deep_research",
                    "response": "",
                    "output_dir": "",
                    "outline_preview": true,
                    "topic": refined_topic,
                    "sub_topics": sub_topics,
                    "research_config": research_config,
                    "cost_summary": cost_summary,
                    "execution_runtime": "rust-native",
                }),
            )
            .await;

        return finish_and_persist_terminal(
            &args.store,
            &args.bus,
            "deep_research",
            None,
            cost_summary,
            None,
        )
        .await;
    }

    // ── Two-stage Call 2: researching -> reporting ───────────────────────
    let outline = confirmed_outline.unwrap_or_default();
    let topic = args.topic.trim().to_string();

    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "deep_research",
            "researching",
            "",
            json!({ "block_count": outline.len() }),
        )
        .await;

    let tool_ctx = ToolContext {
        paths: args.paths.clone(),
        user_id: args.user_id.clone(),
        is_admin: args.is_admin,
        http: args.client.clone(),
        llm: args.profile.clone(),
        language: args.language.clone(),
        cancel: args.cancel.clone(),
        solve_state: None,
        knowledge_bases: Vec::new(),
    };

    let use_paper = args.enabled_tools.iter().any(|t| t == "paper_search");
    let use_web = args.enabled_tools.iter().any(|t| t == "web_search");

    let mut all_sources: Vec<Value> = Vec::new();
    let mut section_notes: Vec<String> = Vec::new();

    for (idx, (sub_title, sub_overview)) in outline.iter().enumerate() {
        if args.cancel.is_cancelled() {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "deep_research",
                None,
                json!({}),
                Some(LlmError::Cancelled),
            )
            .await;
        }
        let _ = args
            .bus
            .emit(
                StreamEventType::Progress,
                "deep_research",
                "researching",
                format!("Researching ({}/{}): {sub_title}", idx + 1, outline.len()),
                json!({ "block_index": idx, "title": sub_title }),
            )
            .await;

        let mut evidence_snippets = Vec::new();
        if use_paper && let Some(tool) = args.registry.get("paper_search") {
            let out = tool
                .execute(json!({ "query": sub_title, "max_results": 3 }), &tool_ctx)
                .await;
            if out.success && !out.content.is_empty() {
                evidence_snippets.push(format!("### Papers\n{}", out.content));
            }
            if !out.sources.is_empty() {
                all_sources.extend(out.sources.clone());
                let _ = args
                    .bus
                    .emit(
                        StreamEventType::Sources,
                        "deep_research",
                        "researching",
                        "",
                        json!({ "sources": out.sources }),
                    )
                    .await;
            }
        }
        if use_web && let Some(tool) = args.registry.get("web_search") {
            let out = tool.execute(json!({ "query": sub_title }), &tool_ctx).await;
            if out.success && !out.content.is_empty() {
                evidence_snippets.push(format!("### Web\n{}", out.content));
            }
            if !out.sources.is_empty() {
                all_sources.extend(out.sources.clone());
                let _ = args
                    .bus
                    .emit(
                        StreamEventType::Sources,
                        "deep_research",
                        "researching",
                        "",
                        json!({ "sources": out.sources }),
                    )
                    .await;
            }
        }

        let synth_prompt = format!(
            "Research sub-topic `{sub_title}` (scope: `{sub_overview}`) for overall topic `{topic}` in language `{}`.\n\
             Evidence gathered:\n{}\n\nWrite concise, factual research notes with key findings and citations.",
            args.language,
            if evidence_snippets.is_empty() {
                "(No external search tools enabled; synthesize from domain knowledge.)".to_string()
            } else {
                evidence_snippets.join("\n\n")
            }
        );
        let note_res = complete_text(
            &args.client,
            &args.profile,
            &[
                ChatMessage::system(
                    "You are an analytical research specialist writing grounded section notes.",
                ),
                ChatMessage::user(synth_prompt),
            ],
            args.cancel.clone(),
        )
        .await;
        match note_res {
            Ok((notes, u)) => {
                total_usage.accumulate(&u);
                section_notes.push(format!("## {sub_title}\n\n{notes}"));
            }
            Err(err) => {
                return finish_and_persist_terminal(
                    &args.store,
                    &args.bus,
                    "deep_research",
                    None,
                    json!({}),
                    Some(err),
                )
                .await;
            }
        }
    }

    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "deep_research",
            "researching",
            "",
            json!({}),
        )
        .await;

    // Stage 4: reporting (streamed live!)
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "deep_research",
            "reporting",
            "",
            json!({ "model": args.profile.model }),
        )
        .await;

    let report_messages = vec![
        ChatMessage::system(format!(
            "You are a research report author. Synthesize the section notes into a cohesive, well-structured Markdown research report in language `{}` with an executive summary, clear section headings, comparisons/tables where helpful, and references.",
            args.language
        )),
        ChatMessage::user(format!(
            "Overall Topic: {topic}\n\nResearch Notes:\n\n{}",
            section_notes.join("\n\n---\n\n")
        )),
    ];

    let (chunk_tx, mut chunk_rx) = mpsc::channel::<LlmStreamChunk>(128);
    let client_rep = args.client.clone();
    let profile_rep = args.profile.clone();
    let cancel_rep = args.cancel.clone();
    let rep_handle = tokio::spawn(async move {
        stream_llm_step(
            &client_rep,
            &profile_rep,
            &report_messages,
            &[],
            cancel_rep,
            chunk_tx,
        )
        .await
    });

    while let Some(chunk) = chunk_rx.recv().await {
        match chunk {
            LlmStreamChunk::Thinking(t) => {
                let _ = args
                    .bus
                    .emit(
                        StreamEventType::Thinking,
                        "deep_research",
                        "reporting",
                        t,
                        json!({}),
                    )
                    .await;
            }
            LlmStreamChunk::Content(t) => {
                let _ = args
                    .bus
                    .emit(
                        StreamEventType::Content,
                        "deep_research",
                        "reporting",
                        t,
                        json!({}),
                    )
                    .await;
            }
            LlmStreamChunk::Usage(_) | LlmStreamChunk::Done => {}
        }
    }

    let report_step = match rep_handle.await {
        Ok(Ok(step)) => step,
        Ok(Err(err)) => {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "deep_research",
                None,
                json!({}),
                Some(err),
            )
            .await;
        }
        Err(e) => {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "deep_research",
                None,
                json!({}),
                Some(LlmError::ProviderStatus {
                    status: 500,
                    body: format!("report task panicked: {e}"),
                }),
            )
            .await;
        }
    };
    total_usage.accumulate(&report_step.usage);

    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "deep_research",
            "reporting",
            "",
            json!({}),
        )
        .await;

    let report_text = report_step.content;
    let cost_summary = json!({
        "model": args.profile.model,
        "prompt_tokens": total_usage.prompt_tokens,
        "completion_tokens": total_usage.completion_tokens,
        "total_tokens": total_usage.total_tokens,
    });
    let report_meta = json!({
        "mode": "agentic_research",
        "topic": topic,
        "block_count": outline.len(),
        "citation_count": all_sources.len(),
        "partial": false,
        "failed_block_count": 0,
        "failed_block_titles": [],
    });

    let store_save = args.store.clone();
    let sid_save = sid.clone();
    let tid_save = tid.clone();
    let body_save = report_text.clone();
    let meta_save = report_meta.clone();
    let sources_save = all_sources.clone();
    let model_save = args.profile.model.clone();
    let parent_id = args.assistant_parent_id;
    let assistant_msg_id = tokio::task::spawn_blocking(move || {
        store_save
            .add_message(
                &sid_save,
                "assistant",
                &body_save,
                "deep_research",
                &[],
                &[],
                &json!({
                    "turn_id": tid_save,
                    "model": model_save,
                    "execution_runtime": "rust-native",
                    "research": meta_save,
                    "sources": sources_save,
                }),
                parent_id,
                parent_id.is_none(),
            )
            .ok()
    })
    .await
    .ok()
    .flatten();

    let _ = args
        .bus
        .emit(
            StreamEventType::Result,
            "deep_research",
            "reporting",
            report_text,
            json!({
                "capability": "deep_research",
                "output_dir": "",
                "metadata": report_meta,
                "sources": all_sources,
                "cost_summary": cost_summary,
                "assistant_message_id": assistant_msg_id,
                "execution_runtime": "rust-native",
            }),
        )
        .await;

    finish_and_persist_terminal(
        &args.store,
        &args.bus,
        "deep_research",
        assistant_msg_id,
        cost_summary,
        None,
    )
    .await
}

// ── Phase 3.6 Native `visualize` Capability (SVG / Chart.js / Mermaid / HTML) ─

fn extract_fenced_block(raw: &str) -> Option<(String, String)> {
    let start = raw.find("```")?;
    let rest = &raw[start + 3..];
    let nl = rest.find('\n')?;
    let lang = rest[..nl].trim().to_ascii_lowercase();
    let after = &rest[nl + 1..];
    let end = after.find("```")?;
    Some((lang, after[..end].trim().to_string()))
}

fn validate_visualizer_payload(
    render_type: &str,
    raw_payload: &str,
) -> Result<(Value, &'static str, &'static str), String> {
    let trimmed = raw_payload.trim();
    if trimmed.is_empty() {
        return Err("Empty visualization payload".to_string());
    }
    match render_type {
        "svg" => {
            if !trimmed.to_ascii_lowercase().contains("<svg") {
                return Err("SVG payload must contain an <svg> element".to_string());
            }
            Ok((Value::String(trimmed.to_string()), "svg", "svg"))
        }
        "mermaid" => Ok((Value::String(trimmed.to_string()), "mermaid", "mermaid")),
        "chartjs" => {
            let parsed: Value = serde_json::from_str(trimmed)
                .map_err(|e| format!("Chart.js payload must be valid JSON: {e}"))?;
            if !parsed.is_object() {
                return Err("Chart.js payload must be a JSON object".to_string());
            }
            Ok((parsed, "json", "chartjs"))
        }
        "html" => Ok((Value::String(trimmed.to_string()), "html", "html")),
        other => Err(format!("Unsupported native render_type: {other}")),
    }
}

/// Native `visualize` pipeline (`analyzing` -> `generating` -> `reviewing`) supporting
/// `svg`, `chartjs`, `mermaid`, `html`, and `auto` (Manim routes to B-01 Python boundary).
pub async fn run_visualize_pipeline(args: CapabilityRunArgs) -> Option<StreamEvent> {
    let requested = args
        .config
        .get("render_mode")
        .or_else(|| args.config.get("render_type"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "auto".to_string());

    // Stage 1: analyzing
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "visualize",
            "analyzing",
            "Analyzing visualization requirements...",
            json!({ "requested_type": requested }),
        )
        .await;
    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "visualize",
            "analyzing",
            "",
            json!({}),
        )
        .await;

    // Stage 2: generating
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "visualize",
            "generating",
            "Generating validated visualization payload...",
            json!({}),
        )
        .await;

    let type_hint = if requested == "auto" {
        "Choose the clearest format from: svg, mermaid, chartjs, html."
    } else {
        "You MUST use the exact requested render_type."
    };
    let sys_prompt = format!(
        "You are DeepTutor's Visualization Designer. Reply in language '{}'. {type_hint}\n\
         Return ONLY a JSON object with keys:\n\
         {{\"render_type\": \"svg\"|\"mermaid\"|\"chartjs\"|\"html\", \"title\": \"short title\", \
         \"description\": \"one sentence explanation\", \"alt_text\": \"accessible description\", \
         \"payload\": \"complete raw payload string (for chartjs, JSON string or object)\"}}",
        args.language
    );
    let user_prompt = format!(
        "Requested render_type: {requested}\nTopic / request:\n{}",
        args.topic
    );

    let (raw_reply, usage) = match complete_text(
        &args.client,
        &args.profile,
        &[
            ChatMessage::system(sys_prompt),
            ChatMessage::user(user_prompt),
        ],
        args.cancel.clone(),
    )
    .await
    {
        Ok(res) => res,
        Err(err) => {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "visualize",
                None,
                json!({}),
                Some(err),
            )
            .await;
        }
    };

    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "visualize",
            "generating",
            "",
            json!({}),
        )
        .await;

    // Stage 3: reviewing & validating envelope
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "visualize",
            "reviewing",
            "Validating visualization canvas payload...",
            json!({}),
        )
        .await;

    let mut render_type = if requested == "auto" {
        "svg".to_string()
    } else {
        requested.clone()
    };
    let mut title = args.topic.chars().take(120).collect::<String>();
    let mut description = String::new();
    let mut alt_text = title.clone();
    let mut payload_str = String::new();

    if let Some(parsed) = parse_first_json_value(&raw_reply)
        && parsed.is_object()
    {
        if let Some(rt) = parsed.get("render_type").and_then(Value::as_str) {
            let clean_rt = rt.trim().to_ascii_lowercase();
            if matches!(clean_rt.as_str(), "svg" | "mermaid" | "chartjs" | "html")
                && (requested == "auto" || clean_rt == requested)
            {
                render_type = clean_rt;
            }
        }
        if let Some(t) = parsed.get("title").and_then(Value::as_str)
            && !t.trim().is_empty()
        {
            title = t.trim().chars().take(160).collect();
        }
        if let Some(d) = parsed.get("description").and_then(Value::as_str) {
            description = d.trim().chars().take(1000).collect();
        }
        if let Some(a) = parsed.get("alt_text").and_then(Value::as_str)
            && !a.trim().is_empty()
        {
            alt_text = a.trim().chars().take(2000).collect();
        }
        if let Some(pv) = parsed.get("payload") {
            payload_str = match pv {
                Value::String(s) => s.clone(),
                other => serde_json::to_string_pretty(other).unwrap_or_default(),
            };
        }
    } else if let Some((lang, code)) = extract_fenced_block(&raw_reply) {
        if requested == "auto" {
            render_type = match lang.as_str() {
                "mermaid" => "mermaid".to_string(),
                "json" | "chartjs" => "chartjs".to_string(),
                "html" => "html".to_string(),
                _ => "svg".to_string(),
            };
        }
        payload_str = code;
    } else {
        payload_str = raw_reply.trim().to_string();
    }

    let (validated_data, language_tag, native_renderer) =
        match validate_visualizer_payload(&render_type, &payload_str) {
            Ok(v) => v,
            Err(err_msg) => {
                return finish_and_persist_terminal(
                    &args.store,
                    &args.bus,
                    "visualize",
                    None,
                    json!({}),
                    Some(LlmError::ProviderStatus {
                        status: 422,
                        body: err_msg,
                    }),
                )
                .await;
            }
        };

    let serialized = match &validated_data {
        Value::String(s) => s.clone(),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    };
    let content_md = format!("```{language_tag}\n{serialized}\n```");
    let _ = args
        .bus
        .emit(
            StreamEventType::Content,
            "visualize",
            "reviewing",
            content_md.clone(),
            json!({}),
        )
        .await;
    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "visualize",
            "reviewing",
            "",
            json!({}),
        )
        .await;

    let cost_summary = json!({
        "model": args.profile.model,
        "input_tokens": usage.prompt_tokens,
        "output_tokens": usage.completion_tokens,
        "total_tokens": usage.total_tokens,
    });
    let envelope = json!({
        "schema_version": "deeptutor.visualization/v1",
        "render_type": render_type,
        "renderer": {
            "id": render_type,
            "version": "1.0.0",
            "target": "native",
            "native_renderer": native_renderer,
            "entry_url": "",
        },
        "payload": {
            "format": language_tag,
            "data": validated_data,
        },
        "presentation": {
            "title": title,
            "description": description,
            "alt_text": alt_text,
        },
        "interaction": { "events": [] },
        "fallback": if render_type != "svg" { json!({ "renderer": "svg" }) } else { json!({}) },
        "response": content_md,
        "code": { "language": language_tag, "content": serialized },
        "analysis": {
            "render_type": render_type,
            "description": description,
            "engine": "rust_visualize",
            "requested_type": requested,
        },
        "review": {
            "changed": false,
            "review_notes": "Validated by native Rust visualizer pipeline.",
        },
        "engine": "rust_visualize",
        "capability": "visualize",
        "cost_summary": cost_summary,
        "execution_runtime": "rust-native",
    });

    let store_save = args.store.clone();
    let sid_save = args.bus.session_id().to_string();
    let tid_save = args.bus.turn_id().to_string();
    let model_save = args.profile.model.clone();
    let body_save = content_md.clone();
    let env_save = envelope.clone();
    let parent_id = args.assistant_parent_id;
    let assistant_msg_id = tokio::task::spawn_blocking(move || {
        store_save
            .add_message(
                &sid_save,
                "assistant",
                &body_save,
                "visualize",
                &[],
                &[],
                &json!({
                    "turn_id": tid_save,
                    "model": model_save,
                    "execution_runtime": "rust-native",
                    "visualization": env_save,
                }),
                parent_id,
                parent_id.is_none(),
            )
            .ok()
    })
    .await
    .ok()
    .flatten();

    let mut result_meta = envelope;
    if let Some(obj) = result_meta.as_object_mut() {
        obj.insert("assistant_message_id".into(), json!(assistant_msg_id));
    }
    let _ = args
        .bus
        .emit(
            StreamEventType::Result,
            "visualize",
            "reviewing",
            content_md,
            result_meta,
        )
        .await;

    finish_and_persist_terminal(
        &args.store,
        &args.bus,
        "visualize",
        assistant_msg_id,
        cost_summary,
        None,
    )
    .await
}

/// Phase 5B native `audio_overview` capability:
/// `retrieving` -> `script_writing` -> `voice_generation` -> `publishing`.
/// Grounded in attached knowledge base(s) via `deeptutor-rag::HybridRagIndex`,
/// writes two-voice MP3 + Markdown transcript to `<user_root>/outputs/audio_overview/`.
pub async fn run_audio_overview_pipeline(args: CapabilityRunArgs) -> Option<StreamEvent> {
    let kb_name = args.knowledge_bases.first().cloned().unwrap_or_default();
    let topic = args
        .config
        .get("topic")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            if args.topic.trim().is_empty() {
                "Knowledge base overview".to_string()
            } else {
                args.topic.trim().to_string()
            }
        });
    let max_chunks = args
        .config
        .get("max_context_chunks")
        .and_then(Value::as_u64)
        .unwrap_or(6)
        .clamp(1, 12) as usize;
    let target_minutes = args
        .config
        .get("target_minutes")
        .and_then(Value::as_u64)
        .unwrap_or(5)
        .clamp(1, 20);

    // ── Stage 1: retrieving ─────────────────────────────────────────
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "audio_overview",
            "retrieving",
            format!("Retrieving context from '{kb_name}'..."),
            json!({ "kb_name": kb_name }),
        )
        .await;

    let kb_root = args
        .paths
        .knowledge_bases_dir_for_user(&args.user_id, args.is_admin);
    let kb_dir = kb_root.join(&kb_name);
    let embedder = deeptutor_rag::embedder::resolve_active_embedding(&args.paths);
    let mut retrieved_snippets = Vec::new();
    let mut citations = Vec::new();
    if let Ok(index) = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) {
        let _ = index
            .sync_kb_directory(&kb_dir, &args.client, embedder.as_ref())
            .await;
        if let Ok(res) = index
            .search(
                &kb_name,
                &topic,
                "hybrid",
                max_chunks,
                &args.client,
                embedder.as_ref(),
            )
            .await
        {
            for (idx, hit) in res.hits.into_iter().enumerate() {
                let sid = format!("src-{}", idx + 1);
                retrieved_snippets.push(format!("[{sid}] ({}): {}", hit.filename, hit.snippet));
                citations.push(json!({
                    "type": "rag",
                    "kb_name": kb_name,
                    "source_id": sid,
                    "title": hit.filename,
                    "locator": hit.filename,
                    "snippet": hit.snippet.chars().take(400).collect::<String>(),
                }));
            }
        }
    }

    if !citations.is_empty() {
        let _ = args
            .bus
            .emit(
                StreamEventType::Sources,
                "audio_overview",
                "retrieving",
                String::new(),
                json!({ "sources": citations }),
            )
            .await;
    }
    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "audio_overview",
            "retrieving",
            "",
            json!({}),
        )
        .await;

    // ── Stage 2: script_writing ─────────────────────────────────────
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "audio_overview",
            "script_writing",
            "Writing two-voice podcast script...",
            json!({}),
        )
        .await;

    let context_block = if retrieved_snippets.is_empty() {
        format!("Topic: {topic}")
    } else {
        retrieved_snippets.join("\n\n")
    };
    let sys_prompt = format!(
        "You are a podcast scriptwriter creating an engaging two-voice audio overview (~{target_minutes} min) \
         between `host` and `expert` in language '{}'. Return ONLY valid JSON with shape:\n\
         {{\"title\": \"...\", \"segments\": [{{\"speaker\": \"host\", \"text\": \"...\"}}, {{\"speaker\": \"expert\", \"text\": \"...\"}}]}}",
        args.language
    );
    let user_prompt = format!(
        "Topic: {topic}\n\nSource material:\n{context_block}\n\nGenerate 4-8 concise, natural dialogue turns grounded in the source material."
    );
    let script_messages = vec![
        ChatMessage::system(sys_prompt),
        ChatMessage::user(user_prompt),
    ];
    let mut usage = LlmUsage::default();
    let script_raw = match complete_text(
        &args.client,
        &args.profile,
        &script_messages,
        args.cancel.clone(),
    )
    .await
    {
        Ok((txt, u)) => {
            usage.accumulate(&u);
            txt
        }
        Err(err) => {
            return finish_and_persist_terminal(
                &args.store,
                &args.bus,
                "audio_overview",
                None,
                json!({}),
                Some(err),
            )
            .await;
        }
    };
    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "audio_overview",
            "script_writing",
            "",
            json!({}),
        )
        .await;

    let parsed = parse_first_json_value(&script_raw).unwrap_or_else(|| {
        json!({
            "title": format!("Audio Overview: {topic}"),
            "segments": [
                { "speaker": "host", "text": format!("Welcome! Today we are exploring {topic}.") },
                { "speaker": "expert", "text": script_raw.trim() }
            ]
        })
    });
    let title = parsed
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&topic)
        .to_string();
    let segments: Vec<Value> = parsed
        .get("segments")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .cloned()
        .unwrap_or_else(|| {
            vec![json!({
                "speaker": "host",
                "text": script_raw.trim(),
            })]
        });

    // ── Stage 3: voice_generation ───────────────────────────────────
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "audio_overview",
            "voice_generation",
            "Synthesizing two-voice narration...",
            json!({ "segment_count": segments.len() }),
        )
        .await;

    let is_zh = args.language.to_ascii_lowercase().starts_with("zh");
    let host_voice = args
        .config
        .get("host_voice")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(if is_zh {
            "zh-CN-XiaoxiaoNeural"
        } else {
            "en-US-AriaNeural"
        })
        .to_string();
    let expert_voice = args
        .config
        .get("expert_voice")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(if is_zh {
            "zh-CN-YunxiNeural"
        } else {
            "en-US-GuyNeural"
        })
        .to_string();

    let mock_audio = args
        .config
        .get("mock_tts")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || std::env::var("DEEPTUTOR_AUDIO_OVERVIEW_SYNTH_MOCK")
            .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "yes"));
    let mut audio_bytes: Vec<u8> = Vec::new();
    let mut transcript_lines = vec![format!("# {title}\n")];
    for seg in &segments {
        let speaker = seg.get("speaker").and_then(Value::as_str).unwrap_or("host");
        let text = seg.get("text").and_then(Value::as_str).unwrap_or("").trim();
        if text.is_empty() {
            continue;
        }
        let label = if speaker == "expert" {
            "Expert"
        } else {
            "Host"
        };
        transcript_lines.push(format!("**{label}:** {text}\n"));
        if mock_audio {
            audio_bytes.extend_from_slice(b"ID3\x03\x00\x00\x00\x00\x00\x00\xFF\xFB\x90\x00");
        } else {
            let voice = if speaker == "expert" {
                &expert_voice
            } else {
                &host_voice
            };
            if let Ok((chunk, _mime)) = deeptutor_media::edge_tts::synthesize_edge_mp3(
                text,
                Some(voice.as_str()),
                Some(1.0),
            )
            .await
            {
                audio_bytes.extend_from_slice(&chunk);
            }
        }
    }
    let transcript = transcript_lines.join("\n");
    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "audio_overview",
            "voice_generation",
            "",
            json!({}),
        )
        .await;

    // ── Stage 4: publishing ─────────────────────────────────────────
    let _ = args
        .bus
        .emit(
            StreamEventType::StageStart,
            "audio_overview",
            "publishing",
            "Publishing audio overview and transcript...",
            json!({}),
        )
        .await;

    let turn_id = args.bus.turn_id().to_string();
    let audio_filename = format!("{turn_id}.mp3");
    let transcript_filename = format!("{turn_id}.md");
    let out_dir = args
        .paths
        .user_workspace_root(&args.user_id, args.is_admin)
        .join("user")
        .join("outputs")
        .join("audio_overview");
    let audio_rel = format!("audio_overview/{audio_filename}");
    let transcript_rel = format!("audio_overview/{transcript_filename}");
    let out_dir_clone = out_dir.clone();
    let audio_bytes_clone = audio_bytes.clone();
    let transcript_clone = transcript.clone();
    let af = audio_filename.clone();
    let tf = transcript_filename.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if std::fs::create_dir_all(&out_dir_clone).is_ok() {
            let _ = std::fs::write(out_dir_clone.join(&af), &audio_bytes_clone);
            let _ = std::fs::write(out_dir_clone.join(&tf), &transcript_clone);
        }
    })
    .await;

    let workspace_items = vec![
        json!({
            "type": "workspace_item",
            "kind": "audio",
            "title": format!("{title}.mp3"),
            "url": format!("/files/outputs/{audio_rel}"),
            "path": audio_rel,
            "size_bytes": audio_bytes.len(),
        }),
        json!({
            "type": "workspace_item",
            "kind": "transcript",
            "title": format!("{title}.md"),
            "url": format!("/files/outputs/{transcript_rel}"),
            "path": transcript_rel,
            "size_bytes": transcript.len(),
        }),
    ];
    let _ = args
        .bus
        .emit(
            StreamEventType::Sources,
            "audio_overview",
            "publishing",
            String::new(),
            json!({ "sources": workspace_items }),
        )
        .await;

    let cost_summary = json!({
        "model": args.profile.model,
        "input_tokens": usage.prompt_tokens,
        "output_tokens": usage.completion_tokens,
        "total_tokens": usage.total_tokens,
    });
    let _ = args
        .bus
        .emit(
            StreamEventType::StageEnd,
            "audio_overview",
            "publishing",
            "",
            json!({}),
        )
        .await;
    let result_payload = json!({
        "response": transcript,
        "title": title,
        "kb_name": kb_name,
        "selected_kbs": args.knowledge_bases,
        "citations": citations,
        "segments": segments,
        "audio_path": audio_filename,
        "transcript_path": transcript_filename,
        "audio_url": format!("/files/outputs/{audio_rel}"),
        "transcript_url": format!("/files/outputs/{transcript_rel}"),
        "workspace_items": workspace_items,
    });

    let store_save = args.store.clone();
    let sid_save = args.bus.session_id().to_string();
    let tid_save = turn_id.clone();
    let model_save = args.profile.model.clone();
    let body_save = transcript.clone();
    let meta_save = result_payload.clone();
    let parent_id = args.assistant_parent_id;
    let assistant_msg_id = tokio::task::spawn_blocking(move || {
        store_save
            .add_message(
                &sid_save,
                "assistant",
                &body_save,
                "audio_overview",
                &[],
                &[],
                &json!({
                    "turn_id": tid_save,
                    "model": model_save,
                    "execution_runtime": "rust-native",
                    "audio_overview": meta_save,
                }),
                parent_id,
                parent_id.is_none(),
            )
            .ok()
    })
    .await
    .ok()
    .flatten();

    let mut result_meta = result_payload;
    if let Some(obj) = result_meta.as_object_mut() {
        obj.insert("assistant_message_id".into(), json!(assistant_msg_id));
    }
    let _ = args
        .bus
        .emit(
            StreamEventType::Result,
            "audio_overview",
            "publishing",
            transcript,
            result_meta,
        )
        .await;

    finish_and_persist_terminal(
        &args.store,
        &args.bus,
        "audio_overview",
        assistant_msg_id,
        cost_summary,
        None,
    )
    .await
}
