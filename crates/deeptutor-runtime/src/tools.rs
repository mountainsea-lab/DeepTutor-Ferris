//! Native Rust ToolRegistry and built-in Level-1 tools for DeepTutor.
//!
//! Implemented natively in Phase 2.2:
//! - `ask_user`: structured clarifying-question card (`pause_for_user` matching `deeptutor/tools/ask_user.py`)
//! - `brainstorm`: breadth-first idea exploration via dedicated LLM call
//! - `reason`: deep step-by-step reasoning via dedicated LLM call
//! - `paper_search`: native arXiv Atom API search + XML parser (`sources: [{type: "paper", ...}]`)
//! - `web_search`: native HTTP web search (Tavily / Serper / Brave / DuckDuckGo fallback)

use std::collections::HashSet;
use std::fs;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use deeptutor_config::RuntimePaths;
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::llm_config::ResolvedLlmProfile;
use crate::sse_client::{ChatMessage, ToolSchema, complete_text};

pub const NATIVE_TOOL_NAMES: &[&str] = &[
    "ask_user",
    "brainstorm",
    "reason",
    "paper_search",
    "web_search",
    "web_fetch",
    "rag",
    "read_memory",
    "write_memory",
    "solve_plan",
    "solve_finish_step",
    "solve_replan",
    "zotero_search",
    "geogebra_analysis",
    "imagegen",
    "videogen",
    "exec",
    "read_skill",
    "mcp_call",
];

pub fn is_native_tool_name(name: &str) -> bool {
    let normalized = name.trim().to_ascii_lowercase();
    NATIVE_TOOL_NAMES.contains(&normalized.as_str())
}

#[derive(Debug, Clone)]
pub struct ToolOutput {
    pub content: String,
    pub sources: Vec<Value>,
    pub metadata: Value,
    pub success: bool,
    /// When `Some`, the agentic loop pauses, persists `waiting_input`, emits `wait_for_input`
    /// with this `ask_user` payload, and resumes once `submit_user_reply` arrives.
    pub pause_for_user: Option<Value>,
}

impl ToolOutput {
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            sources: Vec::new(),
            metadata: json!({}),
            success: true,
            pause_for_user: None,
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        Self {
            content: message.into(),
            sources: Vec::new(),
            metadata: json!({}),
            success: false,
            pause_for_user: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SolveStep {
    pub id: String,
    pub goal: String,
    pub done: bool,
    pub summary: String,
}

#[derive(Debug, Clone, Default)]
pub struct SolvePlanState {
    pub analysis: String,
    pub steps: Vec<SolveStep>,
    pub replan_count: usize,
}

impl SolvePlanState {
    pub fn next_step(&self) -> Option<&SolveStep> {
        self.steps.iter().find(|s| !s.done)
    }

    pub fn to_steps_json(&self) -> Vec<Value> {
        self.steps
            .iter()
            .map(|s| {
                json!({
                    "id": s.id,
                    "goal": s.goal,
                    "status": if s.done { "done" } else { "pending" },
                    "summary": s.summary,
                })
            })
            .collect()
    }
}

#[derive(Clone)]
pub struct ToolContext {
    pub paths: RuntimePaths,
    pub user_id: String,
    pub is_admin: bool,
    pub http: reqwest::Client,
    pub llm: ResolvedLlmProfile,
    pub language: String,
    pub cancel: CancellationToken,
    pub solve_state: Option<Arc<Mutex<SolvePlanState>>>,
    pub knowledge_bases: Vec<String>,
}

pub type BoxToolFuture<'a> = Pin<Box<dyn Future<Output = ToolOutput> + Send + 'a>>;

pub trait NativeTool: Send + Sync {
    fn schema(&self) -> ToolSchema;
    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a>;
}

#[derive(Clone)]
pub struct NativeToolRegistry {
    tools: Vec<Arc<dyn NativeTool>>,
}

impl NativeToolRegistry {
    pub fn builtin() -> Self {
        Self {
            tools: vec![
                Arc::new(AskUserTool),
                Arc::new(BrainstormTool),
                Arc::new(ReasonTool),
                Arc::new(PaperSearchTool),
                Arc::new(WebSearchTool),
                Arc::new(WebFetchTool),
                Arc::new(RagTool),
                Arc::new(ReadMemoryTool),
                Arc::new(WriteMemoryTool),
                Arc::new(SolvePlanTool),
                Arc::new(SolveFinishStepTool),
                Arc::new(SolveReplanTool),
                Arc::new(ZoteroSearchTool),
                Arc::new(GeoGebraAnalysisTool),
                Arc::new(ImageGenTool),
                Arc::new(VideoGenTool),
                Arc::new(ExecTool),
                Arc::new(ReadSkillTool),
                Arc::new(McpCallTool),
            ],
        }
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn NativeTool>> {
        let lower = name.trim().to_ascii_lowercase();
        self.tools
            .iter()
            .find(|t| t.schema().name == lower)
            .cloned()
    }

    pub fn schemas_for(&self, names: &[String]) -> Vec<ToolSchema> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for name in names {
            let lower = name.trim().to_ascii_lowercase();
            if seen.insert(lower.clone())
                && let Some(tool) = self.get(&lower)
            {
                out.push(tool.schema());
            }
        }
        out
    }
}

// ── 1. ask_user (exact parity with deeptutor/tools/ask_user.py) ─────

const MAX_QUESTIONS: usize = 4;
const MAX_OPTIONS: usize = 8;
const MAX_OPTION_CHARS: usize = 120;
const MAX_OPTION_DESC_CHARS: usize = 200;
const MAX_HEADER_CHARS: usize = 16;
const MAX_QUESTION_CHARS: usize = 800;
const MAX_INTRO_CHARS: usize = 400;
const MAX_PLACEHOLDER_CHARS: usize = 120;

fn truncate_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let head: String = s.chars().take(max).collect();
        format!("{}…", head.trim_end())
    }
}

fn is_redundant_other_label(label: &str) -> bool {
    matches!(
        label.trim().to_ascii_lowercase().as_str(),
        "other" | "其他" | "其它"
    )
}

/// Validate and normalize `ask_user` arguments matching `deeptutor/tools/ask_user.py::build_ask_user_payload`.
pub fn build_ask_user_payload(args: &Value) -> Result<Value, String> {
    let raw_questions: Vec<Value> = if let Some(q_val) = args.get("questions") {
        let Some(arr) = q_val.as_array() else {
            return Err("`questions` must be an array.".to_string());
        };
        arr.clone()
    } else if let Some(legacy_q) = args.get("question") {
        vec![json!({
            "prompt": legacy_q,
            "options": args.get("options").cloned().unwrap_or(Value::Null),
        })]
    } else {
        Vec::new()
    };

    if raw_questions.is_empty() {
        return Err("`questions` must contain at least one question.".to_string());
    }

    let mut normalized = Vec::new();
    let mut used_ids = HashSet::new();

    for (idx, raw) in raw_questions.into_iter().take(MAX_QUESTIONS).enumerate() {
        let Some(obj) = raw.as_object() else {
            return Err(format!("Question #{} must be an object.", idx + 1));
        };
        let prompt_raw = obj
            .get("prompt")
            .or_else(|| obj.get("question"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if prompt_raw.is_empty() {
            return Err(format!(
                "Question #{} is missing a non-empty `prompt`.",
                idx + 1
            ));
        }
        let prompt = truncate_chars(prompt_raw, MAX_QUESTION_CHARS);

        let mut qid = obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("q{}", idx + 1));
        while used_ids.contains(&qid) {
            qid.push('_');
        }
        used_ids.insert(qid.clone());

        let header = obj
            .get("header")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(s, MAX_HEADER_CHARS));

        let multi_select = obj
            .get("multi_select")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let allow_free_text = obj
            .get("allow_free_text")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let placeholder = obj
            .get("placeholder")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate_chars(s, MAX_PLACEHOLDER_CHARS));

        let mut options = Vec::new();
        if let Some(opt_arr) = obj.get("options").and_then(Value::as_array) {
            for opt in opt_arr.iter().take(MAX_OPTIONS) {
                let (label_raw, desc_raw) = match opt {
                    Value::String(s) => (s.trim(), None),
                    Value::Object(m) => {
                        let lbl = m
                            .get("label")
                            .or_else(|| m.get("text"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim();
                        let desc = m
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        (lbl, desc)
                    }
                    _ => continue,
                };
                if label_raw.is_empty() || is_redundant_other_label(label_raw) {
                    continue;
                }
                options.push(json!({
                    "label": truncate_chars(label_raw, MAX_OPTION_CHARS),
                    "description": desc_raw.map(|d| truncate_chars(d, MAX_OPTION_DESC_CHARS)),
                }));
            }
        }

        normalized.push(json!({
            "id": qid,
            "prompt": prompt,
            "header": header,
            "multi_select": multi_select,
            "options": options,
            "allow_free_text": allow_free_text,
            "placeholder": placeholder,
        }));
    }

    let intro = args
        .get("intro")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| truncate_chars(s, MAX_INTRO_CHARS));

    Ok(json!({
        "intro": intro,
        "questions": normalized,
    }))
}

pub fn format_ask_user_prompt(ask_user: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(intro) = ask_user.get("intro").and_then(Value::as_str)
        && !intro.trim().is_empty()
    {
        lines.push(intro.trim().to_string());
    }
    if let Some(questions) = ask_user.get("questions").and_then(Value::as_array) {
        for q in questions {
            if let Some(prompt) = q.get("prompt").and_then(Value::as_str) {
                lines.push(prompt.to_string());
            }
        }
    }
    lines.join("\n")
}

struct AskUserTool;

impl NativeTool for AskUserTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "ask_user".to_string(),
            description: "Pause the conversation to ask the user 1-4 clarifying questions in one batch, rendered as a card with clickable options. Use only when blocked on a genuine user preference; after the user replies, resume and complete the request.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "questions": {
                        "type": "array",
                        "description": "1-4 structured questions to ask in one card.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                                "prompt": { "type": "string" },
                                "header": { "type": "string" },
                                "multi_select": { "type": "boolean" },
                                "allow_free_text": { "type": "boolean" },
                                "placeholder": { "type": "string" },
                                "options": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "label": { "type": "string" },
                                            "description": { "type": "string" }
                                        },
                                        "required": ["label"]
                                    }
                                }
                            },
                            "required": ["prompt"]
                        }
                    },
                    "intro": { "type": "string" }
                },
                "required": ["questions"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, _ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            match build_ask_user_payload(&args) {
                Ok(payload) => {
                    let summary = format_ask_user_prompt(&payload);
                    ToolOutput {
                        content: format!("Waiting for user reply: {summary}"),
                        sources: Vec::new(),
                        metadata: json!({ "ask_user": payload }),
                        success: true,
                        pause_for_user: Some(payload),
                    }
                }
                Err(err) => ToolOutput::err(err),
            }
        })
    }
}

// ── 2. brainstorm ───────────────────────────────────────────────────

struct BrainstormTool;

impl NativeTool for BrainstormTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "brainstorm".to_string(),
            description: "Broadly explore multiple possibilities for a topic and give a short rationale for each. Use for alternative angles or early-stage options before committing to a solution.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "topic": { "type": "string", "description": "The topic, goal, or problem to brainstorm about." },
                    "context": { "type": "string", "description": "Optional supporting context, constraints, or background." }
                },
                "required": ["topic"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let topic = args
                .get("topic")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if topic.is_empty() {
                return ToolOutput::err("brainstorm requires a non-empty `topic`.");
            }
            let context = args
                .get("context")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let user_msg = if context.is_empty() {
                format!("Topic: {topic}")
            } else {
                format!("Topic: {topic}\n\nContext:\n{context}")
            };
            let messages = vec![
                ChatMessage::system(format!(
                    "You are a creative brainstorming specialist. Generate 4-6 distinct, actionable angles or approaches with a brief rationale and trade-off for each. Respond in language code `{}`.",
                    ctx.language
                )),
                ChatMessage::user(user_msg),
            ];
            match complete_text(&ctx.http, &ctx.llm, &messages, ctx.cancel.clone()).await {
                Ok((answer, usage)) => ToolOutput {
                    content: answer.clone(),
                    sources: Vec::new(),
                    metadata: json!({
                        "answer": answer,
                        "model": ctx.llm.model,
                        "total_tokens": usage.total_tokens,
                    }),
                    success: true,
                    pause_for_user: None,
                },
                Err(err) => ToolOutput::err(format!("brainstorm failed: {err}")),
            }
        })
    }
}

// ── 3. reason ───────────────────────────────────────────────────────

struct ReasonTool;

impl NativeTool for ReasonTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "reason".to_string(),
            description: "Perform deep reasoning on a complex sub-problem using a dedicated LLM call. Use when several steps must be synthesized or a hard sub-problem needs deeper analysis.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "One focused sub-problem to reason about." },
                    "context": { "type": "string", "description": "Only the supporting context this sub-problem needs." }
                },
                "required": ["query"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if query.is_empty() {
                return ToolOutput::err("reason requires a non-empty `query`.");
            }
            let context = args
                .get("context")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let user_msg = if context.is_empty() {
                query.to_string()
            } else {
                format!("Problem:\n{query}\n\nSupporting context:\n{context}")
            };
            let messages = vec![
                ChatMessage::system(format!(
                    "You are a rigorous analytical reasoning engine. Derive the answer step by step, verify edge cases and assumptions, and present a clear conclusion. Respond in language code `{}`.",
                    ctx.language
                )),
                ChatMessage::user(user_msg),
            ];
            match complete_text(&ctx.http, &ctx.llm, &messages, ctx.cancel.clone()).await {
                Ok((answer, usage)) => ToolOutput {
                    content: answer.clone(),
                    sources: Vec::new(),
                    metadata: json!({
                        "answer": answer,
                        "model": ctx.llm.model,
                        "total_tokens": usage.total_tokens,
                    }),
                    success: true,
                    pause_for_user: None,
                },
                Err(err) => ToolOutput::err(format!("reason failed: {err}")),
            }
        })
    }
}

// ── 4. paper_search (native arXiv Atom API) ─────────────────────────

struct PaperSearchTool;

impl NativeTool for PaperSearchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "paper_search".to_string(),
            description: "Search arXiv preprints and return normalized paper metadata (title, authors, year, abstract, URL).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Academic search keywords or topic." },
                    "max_results": { "type": "integer", "description": "Maximum papers to return (1-20).", "default": 3 },
                    "years_limit": { "type": "integer", "description": "Only include preprints from the last N years.", "default": 3 },
                    "sort_by": { "type": "string", "description": "Sort by `relevance` or `date`.", "default": "relevance" }
                },
                "required": ["query"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if query.is_empty() {
                return ToolOutput::err("paper_search requires a non-empty `query`.");
            }
            let max_results = args
                .get("max_results")
                .and_then(Value::as_u64)
                .unwrap_or(3)
                .clamp(1, 20) as usize;
            let sort_by = args
                .get("sort_by")
                .and_then(Value::as_str)
                .unwrap_or("relevance");
            let sort_param = if sort_by.eq_ignore_ascii_case("date") {
                "submittedDate"
            } else {
                "relevance"
            };
            let base = std::env::var("DEEPTUTOR_ARXIV_API_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "https://export.arxiv.org/api/query".to_string());

            let resp = tokio::select! {
                () = ctx.cancel.cancelled() => return ToolOutput::err("paper_search cancelled"),
                res = ctx.http.get(&base)
                    .query(&[
                        ("search_query", format!("all:{query}")),
                        ("start", "0".to_string()),
                        ("max_results", max_results.to_string()),
                        ("sortBy", sort_param.to_string()),
                        ("sortOrder", "descending".to_string()),
                    ])
                    .header("User-Agent", "DeepTutor-Rust/2.0")
                    .send() => res,
            };
            let xml = match resp {
                Ok(r) if r.status().is_success() => r.text().await.unwrap_or_default(),
                Ok(r) => {
                    return ToolOutput::err(format!("arXiv returned HTTP {}", r.status()));
                }
                Err(err) => return ToolOutput::err(format!("arXiv request failed: {err}")),
            };

            let papers = parse_arxiv_atom(&xml, max_results);
            if papers.is_empty() {
                return ToolOutput {
                    content: format!("No arXiv papers found for query: {query}"),
                    sources: Vec::new(),
                    metadata: json!({ "papers": [] }),
                    success: true,
                    pause_for_user: None,
                };
            }

            let mut md = String::new();
            let mut sources = Vec::new();
            for (i, p) in papers.iter().enumerate() {
                let title = p.get("title").and_then(Value::as_str).unwrap_or("");
                let url = p.get("url").and_then(Value::as_str).unwrap_or("");
                let year = p.get("year").and_then(Value::as_str).unwrap_or("");
                let abstract_text = p.get("abstract").and_then(Value::as_str).unwrap_or("");
                let authors: Vec<&str> = p
                    .get("authors")
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                md.push_str(&format!(
                    "{}. **{}** ({})\n   Authors: {}\n   URL: {}\n   Abstract: {}\n\n",
                    i + 1,
                    title,
                    year,
                    authors.join(", "),
                    url,
                    truncate_chars(abstract_text, 400),
                ));
                let mut src = Map::new();
                src.insert("type".to_string(), json!("paper"));
                src.insert("title".to_string(), json!(title));
                src.insert("url".to_string(), json!(url));
                src.insert("year".to_string(), json!(year));
                src.insert("authors".to_string(), json!(authors));
                sources.push(Value::Object(src));
            }

            ToolOutput {
                content: md.trim().to_string(),
                sources,
                metadata: json!({ "papers": papers }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

fn extract_xml_tag<'a>(block: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let start = block.find(&open)?;
    let after_open = &block[start + open.len()..];
    let gt = after_open.find('>')?;
    let body_start = start + open.len() + gt + 1;
    let end = block[body_start..].find(&close)?;
    Some(&block[body_start..body_start + end])
}

fn clean_xml_text(raw: &str) -> String {
    let decoded = raw
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'");
    decoded.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn parse_arxiv_atom(xml: &str, max_results: usize) -> Vec<Value> {
    let mut out = Vec::new();
    let mut rest = xml;
    while out.len() < max_results {
        let Some(entry_start) = rest.find("<entry>") else {
            break;
        };
        let after = &rest[entry_start + 7..];
        let Some(entry_end) = after.find("</entry>") else {
            break;
        };
        let block = &after[..entry_end];
        rest = &after[entry_end + 8..];

        let title = extract_xml_tag(block, "title")
            .map(clean_xml_text)
            .unwrap_or_default();
        if title.is_empty() {
            continue;
        }
        let url = extract_xml_tag(block, "id")
            .map(clean_xml_text)
            .unwrap_or_default();
        let summary = extract_xml_tag(block, "summary")
            .map(clean_xml_text)
            .unwrap_or_default();
        let published = extract_xml_tag(block, "published")
            .map(clean_xml_text)
            .unwrap_or_default();
        let year = published.chars().take(4).collect::<String>();
        let arxiv_id = url.rsplit('/').next().unwrap_or_default().to_string();

        let mut authors = Vec::new();
        let mut a_rest = block;
        while let Some(a_start) = a_rest.find("<author>") {
            let a_after = &a_rest[a_start + 8..];
            let Some(a_end) = a_after.find("</author>") else {
                break;
            };
            if let Some(name) = extract_xml_tag(&a_after[..a_end], "name") {
                let cleaned = clean_xml_text(name);
                if !cleaned.is_empty() {
                    authors.push(cleaned);
                }
            }
            a_rest = &a_after[a_end + 9..];
        }

        out.push(json!({
            "title": title,
            "authors": authors,
            "year": year,
            "abstract": summary,
            "url": url,
            "arxiv_id": arxiv_id,
            "published": published,
        }));
    }
    out
}

// ── 5. web_search (Tavily / Serper / Brave / Mock / DDG fallback) ───

struct WebSearchTool;

impl NativeTool for WebSearchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "web_search".to_string(),
            description: "Search the web and return summarised results with citations. Use when recent events, real-world examples, or external references are needed.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Natural-language search query." }
                },
                "required": ["query"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if query.is_empty() {
                return ToolOutput::err("web_search requires a non-empty `query`.");
            }

            // Optional deterministic test endpoint
            if let Ok(mock_url) = std::env::var("DEEPTUTOR_WEB_SEARCH_MOCK_URL")
                && !mock_url.trim().is_empty()
            {
                return run_json_search_endpoint(&ctx.http, mock_url.trim(), query, &ctx.cancel)
                    .await;
            }

            let (provider, search_key) = resolve_search_credentials(&ctx.paths);
            if !search_key.is_empty() && matches!(provider.as_str(), "" | "tavily") {
                return run_tavily_search(&ctx.http, &search_key, query, &ctx.cancel).await;
            }
            if !search_key.is_empty() && provider == "serper" {
                return run_serper_search(&ctx.http, &search_key, query, &ctx.cancel).await;
            }

            run_ddg_instant_search(&ctx.http, query, &ctx.cancel).await
        })
    }
}

fn resolve_search_credentials(paths: &RuntimePaths) -> (String, String) {
    if let Ok(key) = std::env::var("TAVILY_API_KEY")
        && !key.trim().is_empty()
    {
        return ("tavily".to_string(), key.trim().to_string());
    }
    if let Ok(key) = std::env::var("SERPER_API_KEY")
        && !key.trim().is_empty()
    {
        return ("serper".to_string(), key.trim().to_string());
    }
    let catalog_path = paths.settings_dir().join("model_catalog.json");
    if let Ok(raw) = std::fs::read_to_string(&catalog_path)
        && let Ok(root) = serde_json::from_str::<Value>(&raw)
        && let Some(search) = root.get("services").and_then(|s| s.get("search"))
    {
        let active_id = search
            .get("active_profile_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        if let Some(profile) = search
            .get("profiles")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|p| p.get("id").and_then(Value::as_str) == Some(active_id))
                    .or_else(|| arr.first())
            })
        {
            let provider = profile
                .get("binding")
                .or_else(|| profile.get("provider"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let key = profile
                .get("api_key")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if !key.is_empty() {
                return (provider, key);
            }
        }
    }
    (String::new(), String::new())
}

async fn run_json_search_endpoint(
    http: &reqwest::Client,
    url: &str,
    query: &str,
    cancel: &CancellationToken,
) -> ToolOutput {
    let resp = tokio::select! {
        () = cancel.cancelled() => return ToolOutput::err("web_search cancelled"),
        res = http.post(url).json(&json!({ "query": query })).send() => res,
    };
    let val: Value = match resp {
        Ok(r) if r.status().is_success() => r.json().await.unwrap_or_else(|_| json!({})),
        Ok(r) => return ToolOutput::err(format!("web_search HTTP {}", r.status())),
        Err(e) => return ToolOutput::err(format!("web_search failed: {e}")),
    };
    let answer = val
        .get("answer")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let citations = val
        .get("citations")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let sources = citations
        .iter()
        .map(|c| {
            json!({
                "type": "web",
                "url": c.get("url").and_then(Value::as_str).unwrap_or(""),
                "title": c.get("title").and_then(Value::as_str).unwrap_or(""),
            })
        })
        .collect();
    ToolOutput {
        content: answer,
        sources,
        metadata: val,
        success: true,
        pause_for_user: None,
    }
}

async fn run_tavily_search(
    http: &reqwest::Client,
    api_key: &str,
    query: &str,
    cancel: &CancellationToken,
) -> ToolOutput {
    let resp = tokio::select! {
        () = cancel.cancelled() => return ToolOutput::err("web_search cancelled"),
        res = http
            .post("https://api.tavily.com/search")
            .json(&json!({
                "api_key": api_key,
                "query": query,
                "search_depth": "basic",
                "include_answer": true,
                "max_results": 5
            }))
            .send() => res,
    };
    let val: Value = match resp {
        Ok(r) if r.status().is_success() => r.json().await.unwrap_or_else(|_| json!({})),
        Ok(r) => return ToolOutput::err(format!("Tavily returned HTTP {}", r.status())),
        Err(e) => return ToolOutput::err(format!("Tavily request failed: {e}")),
    };
    let mut text = val
        .get("answer")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut sources = Vec::new();
    if let Some(results) = val.get("results").and_then(Value::as_array) {
        for r in results {
            let title = r.get("title").and_then(Value::as_str).unwrap_or("");
            let url = r.get("url").and_then(Value::as_str).unwrap_or("");
            let snippet = r.get("content").and_then(Value::as_str).unwrap_or("");
            if !url.is_empty() {
                sources.push(json!({ "type": "web", "url": url, "title": title }));
            }
            if text.is_empty() || results.len() <= 5 {
                text.push_str(&format!(
                    "\n- [{title}]({url}): {}",
                    truncate_chars(snippet, 260)
                ));
            }
        }
    }
    ToolOutput {
        content: text.trim().to_string(),
        sources,
        metadata: val,
        success: true,
        pause_for_user: None,
    }
}

async fn run_serper_search(
    http: &reqwest::Client,
    api_key: &str,
    query: &str,
    cancel: &CancellationToken,
) -> ToolOutput {
    let resp = tokio::select! {
        () = cancel.cancelled() => return ToolOutput::err("web_search cancelled"),
        res = http
            .post("https://google.serper.dev/search")
            .header("X-API-KEY", api_key)
            .json(&json!({ "q": query, "num": 5 }))
            .send() => res,
    };
    let val: Value = match resp {
        Ok(r) if r.status().is_success() => r.json().await.unwrap_or_else(|_| json!({})),
        Ok(r) => return ToolOutput::err(format!("Serper returned HTTP {}", r.status())),
        Err(e) => return ToolOutput::err(format!("Serper request failed: {e}")),
    };
    let mut lines = Vec::new();
    let mut sources = Vec::new();
    if let Some(organic) = val.get("organic").and_then(Value::as_array) {
        for r in organic.iter().take(5) {
            let title = r.get("title").and_then(Value::as_str).unwrap_or("");
            let url = r.get("link").and_then(Value::as_str).unwrap_or("");
            let snippet = r.get("snippet").and_then(Value::as_str).unwrap_or("");
            lines.push(format!("- [{title}]({url}): {snippet}"));
            if !url.is_empty() {
                sources.push(json!({ "type": "web", "url": url, "title": title }));
            }
        }
    }
    ToolOutput {
        content: lines.join("\n"),
        sources,
        metadata: val,
        success: true,
        pause_for_user: None,
    }
}

async fn run_ddg_instant_search(
    http: &reqwest::Client,
    query: &str,
    cancel: &CancellationToken,
) -> ToolOutput {
    // Prefer native M-13 DuckDuckGo HTML ranked web search first.
    let html_res = tokio::select! {
        () = cancel.cancelled() => return ToolOutput::err("web_search cancelled"),
        res = deeptutor_fetch::ddg::search_duckduckgo_html(http, query, 5) => res,
    };
    if let Ok(hits) = html_res
        && !hits.is_empty()
    {
        let mut lines = Vec::with_capacity(hits.len());
        let mut sources = Vec::with_capacity(hits.len());
        for (idx, h) in hits.iter().enumerate() {
            lines.push(format!(
                "[{}] [{}]({}): {}",
                idx + 1,
                h.title,
                h.url,
                truncate_chars(&h.snippet, 260)
            ));
            sources.push(json!({
                "type": "web",
                "url": h.url,
                "title": h.title,
                "snippet": h.snippet,
                "source": h.source,
            }));
        }
        return ToolOutput {
            content: lines.join("\n"),
            sources,
            metadata: json!({
                "provider": "duckduckgo_html",
                "results": hits,
            }),
            success: true,
            pause_for_user: None,
        };
    }

    let resp = tokio::select! {
        () = cancel.cancelled() => return ToolOutput::err("web_search cancelled"),
        res = http
            .get("https://api.duckduckgo.com/")
            .query(&[("q", query), ("format", "json"), ("no_html", "1"), ("skip_disambig", "1")])
            .header("User-Agent", "DeepTutor-Rust/2.0")
            .send() => res,
    };
    let val: Value = match resp {
        Ok(r) if r.status().is_success() => r.json().await.unwrap_or_else(|_| json!({})),
        Ok(r) => return ToolOutput::err(format!("DuckDuckGo returned HTTP {}", r.status())),
        Err(e) => return ToolOutput::err(format!("DuckDuckGo request failed: {e}")),
    };
    let mut lines = Vec::new();
    let mut sources = Vec::new();
    if let Some(abs) = val.get("AbstractText").and_then(Value::as_str)
        && !abs.trim().is_empty()
    {
        lines.push(abs.trim().to_string());
        if let Some(url) = val.get("AbstractURL").and_then(Value::as_str)
            && !url.is_empty()
        {
            let title = val.get("Heading").and_then(Value::as_str).unwrap_or(url);
            sources.push(json!({ "type": "web", "url": url, "title": title }));
        }
    }
    if let Some(topics) = val.get("RelatedTopics").and_then(Value::as_array) {
        for item in topics.iter().take(5) {
            if let Some(text) = item.get("Text").and_then(Value::as_str) {
                let url = item.get("FirstURL").and_then(Value::as_str).unwrap_or("");
                lines.push(format!("- {text} ({url})"));
                if !url.is_empty() {
                    sources.push(
                        json!({ "type": "web", "url": url, "title": truncate_chars(text, 80) }),
                    );
                }
            }
        }
    }
    if lines.is_empty() {
        lines.push(format!(
            "No web results found for `{query}`. Configure a Tavily or Serper API key in Integrations settings for extended web search."
        ));
    }
    ToolOutput {
        content: lines.join("\n"),
        sources,
        metadata: val,
        success: true,
        pause_for_user: None,
    }
}

// ── 5b. web_fetch (native M-13 SSRF-hardened Markdown extractor) ────

struct WebFetchTool;

impl NativeTool for WebFetchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "web_fetch".to_string(),
            description: "Fetch a public HTTP/HTTPS web page with SSRF protection and extract readable Markdown text.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "url": { "type": "string", "description": "Public http:// or https:// URL to fetch." },
                    "max_chars": { "type": "integer", "description": "Maximum characters to return (default 20000).", "default": 20000 }
                },
                "required": ["url"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let url = args.get("url").and_then(Value::as_str).unwrap_or("").trim();
            if url.is_empty() {
                return ToolOutput::err("web_fetch requires a non-empty `url`.");
            }
            let max_chars = args
                .get("max_chars")
                .and_then(Value::as_u64)
                .unwrap_or(20_000)
                .clamp(500, 50_000) as usize;
            let opts = deeptutor_fetch::extractor::FetchOptions {
                max_chars,
                allow_private_hosts: false,
                ..Default::default()
            };
            let outcome = tokio::select! {
                () = ctx.cancel.cancelled() => return ToolOutput::err("web_fetch cancelled"),
                res = deeptutor_fetch::extractor::fetch_url_as_markdown_with_options(url, opts) => res,
            };
            if !outcome.ok {
                return ToolOutput::err(outcome.error);
            }
            let title = if outcome.title.is_empty() {
                outcome.url.clone()
            } else {
                outcome.title.clone()
            };
            ToolOutput {
                content: outcome.markdown,
                sources: vec![json!({
                    "type": "web",
                    "url": outcome.url,
                    "title": title,
                })],
                metadata: json!({
                    "url": outcome.url,
                    "title": outcome.title,
                    "truncated": outcome.truncated,
                }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

// ── 5c. rag (native M-01 Hybrid BM25 + Vector RRF knowledge-base retrieval) ─

struct RagTool;

impl NativeTool for RagTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "rag".to_string(),
            description: "Retrieve relevant passages from an attached knowledge base using native hybrid BM25 + dense vector RRF search.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Focused search query or concept to look up in the knowledge base." },
                    "kb_name": { "type": "string", "description": "Target knowledge base name (defaults to the first attached KB)." },
                    "top_k": { "type": "integer", "description": "Number of passages to retrieve (1-15).", "default": 5 },
                    "mode": { "type": "string", "description": "Retrieval mode: hybrid, bm25, or vector.", "default": "hybrid" }
                },
                "required": ["query"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if query.is_empty() {
                return ToolOutput::err("rag requires a non-empty `query`.");
            }
            let raw_kb_name = args
                .get("kb_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| ctx.knowledge_bases.first().cloned())
                .unwrap_or_default();
            let kb_name = deeptutor_rag::index::normalize_kb_ref_name(&raw_kb_name);
            if kb_name.is_empty() {
                return ToolOutput::err("rag requires an explicit or attached `kb_name`.");
            }
            if !ctx.knowledge_bases.is_empty()
                && !ctx
                    .knowledge_bases
                    .iter()
                    .any(|k| deeptutor_rag::index::normalize_kb_ref_name(k) == kb_name)
            {
                return ToolOutput::err(format!(
                    "Knowledge base '{kb_name}' is not attached to this turn."
                ));
            }

            let top_k = args
                .get("top_k")
                .and_then(Value::as_u64)
                .unwrap_or(5)
                .clamp(1, 15) as usize;
            let mode = args.get("mode").and_then(Value::as_str).unwrap_or("hybrid");

            let kb_dir = ctx
                .paths
                .knowledge_bases_dir_for_user(&ctx.user_id, ctx.is_admin)
                .join(&kb_name);
            if !kb_dir.is_dir() {
                return ToolOutput::err(format!("Knowledge base '{kb_name}' does not exist."));
            }

            let index = match deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) {
                Ok(i) => i,
                Err(e) => return ToolOutput::err(format!("Failed opening KB index: {e}")),
            };
            let embedder = deeptutor_rag::embedder::resolve_active_embedding(&ctx.paths);
            if index.chunk_count().unwrap_or(0) == 0 {
                let _ = tokio::select! {
                    () = ctx.cancel.cancelled() => return ToolOutput::err("rag cancelled"),
                    res = index.sync_kb_directory(&kb_dir, &ctx.http, embedder.as_ref()) => res,
                };
            }
            let search = tokio::select! {
                () = ctx.cancel.cancelled() => return ToolOutput::err("rag cancelled"),
                res = index.search(&kb_name, &query, mode, top_k, &ctx.http, embedder.as_ref()) => res,
            };
            match search {
                Ok(res) => {
                    if res.hits.is_empty() {
                        let docs = index.list_indexed_documents().unwrap_or_default();
                        let doc_summary = if docs.is_empty() {
                            let raw_files = deeptutor_rag::index::list_kb_raw_filenames(&kb_dir);
                            if raw_files.is_empty() {
                                "The knowledge base currently has no uploaded files.".to_string()
                            } else {
                                format!(
                                    "Files in KB (not yet indexed into text chunks): {}",
                                    raw_files.join(", ")
                                )
                            }
                        } else {
                            let names: Vec<String> = docs
                                .iter()
                                .map(|d| format!("{} ({} chunks)", d.filename, d.chunk_count))
                                .collect();
                            format!(
                                "Indexed documents in KB '{}' ({} total): {}",
                                kb_name,
                                docs.len(),
                                names.join("; ")
                            )
                        };
                        return ToolOutput {
                            content: format!(
                                "No matching passages found in KB '{kb_name}' for query: {query}\n{doc_summary}"
                            ),
                            sources: Vec::new(),
                            metadata: json!({
                                "kb_name": kb_name,
                                "provider": res.provider,
                                "mode": res.mode,
                                "hits": 0,
                                "indexed_documents": docs.len(),
                            }),
                            success: true,
                            pause_for_user: None,
                        };
                    }
                    let mut lines = Vec::with_capacity(res.hits.len());
                    let mut sources = Vec::with_capacity(res.hits.len());
                    for (idx, h) in res.hits.iter().enumerate() {
                        lines.push(format!(
                            "[{}] [{} #{}] (score={:.4})\n{}",
                            idx + 1,
                            h.filename,
                            h.chunk_index,
                            h.score,
                            h.snippet
                        ));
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
                    ToolOutput {
                        content: lines.join("\n\n"),
                        sources,
                        metadata: json!({
                            "kb_name": kb_name,
                            "provider": res.provider,
                            "mode": res.mode,
                            "used_vectors": res.used_vectors,
                            "hits": res.hits.len(),
                        }),
                        success: true,
                        pause_for_user: None,
                    }
                }
                Err(e) => ToolOutput::err(format!("rag search failed: {e}")),
            }
        })
    }
}

// ── 6. read_memory & write_memory (L3 user memory tools) ────────────

const MEMORY_L3_SLOTS: &[&str] = &["recent", "profile", "scope", "preferences"];

/// Read concatenated L3 memory markdown for prompt injection or `read_memory` tool.
pub fn load_l3_memory_concat(paths: &RuntimePaths, user_id: &str, is_admin: bool) -> String {
    let mem_dir = paths.memory_dir_for_user(user_id, is_admin).join("L3");
    let mut parts = Vec::new();
    for &slot in MEMORY_L3_SLOTS {
        let p = mem_dir.join(format!("{slot}.md"));
        if let Ok(raw) = fs::read_to_string(&p) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_string());
            }
        }
    }
    parts.join("\n\n---\n\n")
}

/// Concise system-prompt memory block (preferences + profile, capped at 2,000 chars).
pub fn load_memory_prompt_snippet(paths: &RuntimePaths, user_id: &str, is_admin: bool) -> String {
    let mem_dir = paths.memory_dir_for_user(user_id, is_admin).join("L3");
    let mut parts = Vec::new();
    for slot in ["preferences", "profile"] {
        let p = mem_dir.join(format!("{slot}.md"));
        if let Ok(raw) = fs::read_to_string(&p) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_string());
            }
        }
    }
    if parts.is_empty() {
        return String::new();
    }
    truncate_chars(&parts.join("\n\n"), 2000)
}

fn new_ulid_anchor() -> String {
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let rand_bytes = *Uuid::new_v4().as_bytes();
    let mut ulid = [0u8; 16];
    ulid[0] = ((millis >> 40) & 0xFF) as u8;
    ulid[1] = ((millis >> 32) & 0xFF) as u8;
    ulid[2] = ((millis >> 24) & 0xFF) as u8;
    ulid[3] = ((millis >> 16) & 0xFF) as u8;
    ulid[4] = ((millis >> 8) & 0xFF) as u8;
    ulid[5] = (millis & 0xFF) as u8;
    ulid[6..16].copy_from_slice(&rand_bytes[6..16]);
    let v = u128::from_be_bytes(ulid);
    let mut chars = [b'0'; 26];
    for (i, ch) in chars.iter_mut().enumerate() {
        let shift = (25 - i) * 5;
        *ch = CROCKFORD[((v >> shift) & 0x1F) as usize];
    }
    format!(
        "m_{}",
        std::str::from_utf8(&chars).unwrap_or("00000000000000000000000000")
    )
}

struct ReadMemoryTool;

impl NativeTool for ReadMemoryTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "read_memory".to_string(),
            description: "Read the learner's persistent L3 memory (preferences, profile, knowledge scope, and recent summary).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {}
            }),
        }
    }

    fn execute<'a>(&'a self, _args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let text = load_l3_memory_concat(&ctx.paths, &ctx.user_id, ctx.is_admin);
            if text.is_empty() {
                ToolOutput::ok(
                    "(No memory available — interact with DeepTutor and update from the Memory page to build one.)",
                )
            } else {
                ToolOutput::ok(text)
            }
        })
    }
}

struct WriteMemoryTool;

impl NativeTool for WriteMemoryTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "write_memory".to_string(),
            description: "Record a durable learner preference into L3/preferences.md (idempotent; skips exact duplicates).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "text": { "type": "string", "description": "Concise preference statement to remember." }
                },
                "required": ["text"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let text = args
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if text.is_empty() {
                return ToolOutput::err("write_memory requires a non-empty `text`.");
            }
            let pref_path = ctx
                .paths
                .memory_dir_for_user(&ctx.user_id, ctx.is_admin)
                .join("L3")
                .join("preferences.md");
            if let Some(parent) = pref_path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            let mut existing = fs::read_to_string(&pref_path)
                .unwrap_or_else(|_| "# Preferences\n\n## Preferences\n".to_string());
            let norm_new = text
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_ascii_lowercase();
            let duplicate = existing.lines().any(|line| {
                let cleaned = line
                    .trim()
                    .trim_start_matches("- ")
                    .split("<!--")
                    .next()
                    .unwrap_or("")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_ascii_lowercase();
                cleaned == norm_new
            });
            if duplicate {
                return ToolOutput::ok("Preference already recorded (no duplicate added).");
            }
            if !existing.contains("## Preferences") {
                if !existing.ends_with('\n') && !existing.is_empty() {
                    existing.push('\n');
                }
                existing.push_str("\n## Preferences\n");
            }
            if !existing.ends_with('\n') {
                existing.push('\n');
            }
            let eid = new_ulid_anchor();
            existing.push_str(&format!("- {text} <!--{eid}-->\n"));
            match fs::write(&pref_path, existing.as_bytes()) {
                Ok(()) => ToolOutput {
                    content: format!("Saved preference ({eid}): {text}"),
                    sources: Vec::new(),
                    metadata: json!({ "entry_id": eid, "saved": true }),
                    success: true,
                    pause_for_user: None,
                },
                Err(e) => ToolOutput::err(format!("Failed to write preferences.md: {e}")),
            }
        })
    }
}

// ── 7. deep_solve spine tools (solve_plan / solve_finish_step / solve_replan)

struct SolvePlanTool;

impl NativeTool for SolvePlanTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "solve_plan".to_string(),
            description: "Lay out your plan for solving the problem: a short analysis plus an ordered list of 2-6 steps. Call FIRST before solving.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "analysis": { "type": "string", "description": "What the problem asks and your approach." },
                    "steps": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": { "goal": { "type": "string" } },
                            "required": ["goal"]
                        }
                    }
                },
                "required": ["analysis", "steps"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let Some(ref state_lock) = ctx.solve_state else {
                return ToolOutput::err("No solve session is active on this turn.");
            };
            let analysis = args
                .get("analysis")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let raw_steps = args
                .get("steps")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut steps = Vec::new();
            for item in raw_steps {
                let goal = item
                    .get("goal")
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str())
                    .unwrap_or("")
                    .trim();
                if !goal.is_empty() {
                    steps.push(SolveStep {
                        id: format!("S{}", steps.len() + 1),
                        goal: goal.to_string(),
                        done: false,
                        summary: String::new(),
                    });
                }
            }
            if steps.is_empty() {
                return ToolOutput::err(
                    "solve_plan needs a non-empty 'steps' array, each with a 'goal'.",
                );
            }
            let mut state = state_lock.lock().await;
            if !state.steps.is_empty() {
                return ToolOutput::err(
                    "A plan is already set. Continue it or call solve_replan if needed.",
                );
            }
            state.analysis = analysis.clone();
            state.steps = steps;
            let next = state
                .next_step()
                .map(|s| json!({ "id": s.id, "goal": s.goal }));
            let payload = json!({
                "status": "planned",
                "analysis": analysis,
                "steps": state.to_steps_json(),
                "next": next,
            });
            ToolOutput {
                content: payload.to_string(),
                sources: Vec::new(),
                metadata: json!({ "solve_plan": payload }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

struct SolveFinishStepTool;

impl NativeTool for SolveFinishStepTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "solve_finish_step".to_string(),
            description: "Mark the current solve step as completed with a concise result summary and advance to the next step.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "step_id": { "type": "string", "description": "Step id such as S1." },
                    "summary": { "type": "string", "description": "Short summary of the step's verified result." }
                },
                "required": ["step_id", "summary"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let Some(ref state_lock) = ctx.solve_state else {
                return ToolOutput::err("No solve session is active on this turn.");
            };
            let step_id = args
                .get("step_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let summary = args
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();

            let mut state = state_lock.lock().await;
            let target = if !step_id.is_empty() {
                state
                    .steps
                    .iter_mut()
                    .find(|s| s.id.eq_ignore_ascii_case(&step_id))
            } else {
                state.steps.iter_mut().find(|s| !s.done)
            };
            let Some(step) = target else {
                return ToolOutput::err(format!("Unknown solve step_id: {step_id}"));
            };
            step.done = true;
            step.summary = summary.clone();
            let finished_id = step.id.clone();

            let next = state
                .next_step()
                .map(|s| json!({ "id": s.id, "goal": s.goal }));
            let status = if next.is_some() {
                "advanced"
            } else {
                "all_done"
            };
            let payload = json!({
                "status": status,
                "finished_step": finished_id,
                "summary": summary,
                "steps": state.to_steps_json(),
                "next": next,
            });
            ToolOutput {
                content: payload.to_string(),
                sources: Vec::new(),
                metadata: json!({ "solve_finish_step": payload }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

struct SolveReplanTool;

impl NativeTool for SolveReplanTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "solve_replan".to_string(),
            description: "Replace remaining unfinished steps when the current approach hits a dead end (max 2 replans).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "reason": { "type": "string" },
                    "steps": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": { "goal": { "type": "string" } },
                            "required": ["goal"]
                        }
                    }
                },
                "required": ["reason", "steps"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let Some(ref state_lock) = ctx.solve_state else {
                return ToolOutput::err("No solve session is active on this turn.");
            };
            let reason = args
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let raw_steps = args
                .get("steps")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();

            let mut state = state_lock.lock().await;
            if state.replan_count >= 2 {
                return ToolOutput::err("Replan budget exhausted (max 2 replans).");
            }
            state.steps.retain(|s| s.done);
            let mut next_num = state.steps.len() + 1;
            let mut added = 0;
            for item in raw_steps {
                let goal = item
                    .get("goal")
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str())
                    .unwrap_or("")
                    .trim();
                if !goal.is_empty() {
                    state.steps.push(SolveStep {
                        id: format!("S{next_num}"),
                        goal: goal.to_string(),
                        done: false,
                        summary: String::new(),
                    });
                    next_num += 1;
                    added += 1;
                }
            }
            if added == 0 {
                return ToolOutput::err("solve_replan requires at least one new step.");
            }
            state.replan_count += 1;
            let next = state
                .next_step()
                .map(|s| json!({ "id": s.id, "goal": s.goal }));
            let payload = json!({
                "status": "replanned",
                "reason": reason,
                "steps": state.to_steps_json(),
                "next": next,
            });
            ToolOutput {
                content: payload.to_string(),
                sources: Vec::new(),
                metadata: json!({ "solve_replan": payload }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

// ── 13. zotero_search (Phase 6B) ────────────────────────────────────

struct ZoteroSearchTool;

impl NativeTool for ZoteroSearchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "zotero_search".to_string(),
            description: "Search a configured Zotero reference library via Zotero Web API v3."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Search query for Zotero items" },
                    "max_results": { "type": "integer", "default": 5 }
                },
                "required": ["query"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if query.is_empty() {
                return ToolOutput::err("zotero_search requires a non-empty `query`.");
            }
            let max_results = args
                .get("max_results")
                .and_then(Value::as_u64)
                .unwrap_or(5)
                .clamp(1, 20);

            let integrations: Value =
                fs::read_to_string(ctx.paths.settings_dir().join("integrations.json"))
                    .ok()
                    .and_then(|raw| serde_json::from_str(&raw).ok())
                    .unwrap_or_else(|| json!({}));
            let zcfg = integrations.get("zotero").cloned().unwrap_or(json!({}));
            let api_base = std::env::var("DEEPTUTOR_ZOTERO_API_BASE")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    zcfg.get("api_base")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map(String::from)
                })
                .unwrap_or_else(|| "https://api.zotero.org".to_string());
            let api_key = std::env::var("ZOTERO_API_KEY")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    zcfg.get("api_key")
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .unwrap_or_default();
            let library_id = std::env::var("ZOTERO_LIBRARY_ID")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    zcfg.get("library_id")
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .unwrap_or_default();
            let library_type = std::env::var("ZOTERO_LIBRARY_TYPE")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    zcfg.get("library_type")
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .unwrap_or_else(|| "user".to_string());

            if library_id.trim().is_empty() {
                return ToolOutput::err(
                    "Zotero is not configured (set `zotero.library_id` and `zotero.api_key` in integrations.json).",
                );
            }
            let prefix = if library_type.eq_ignore_ascii_case("group") {
                "groups"
            } else {
                "users"
            };
            let url = format!(
                "{}/{prefix}/{}/items",
                api_base.trim_end_matches('/'),
                library_id.trim()
            );
            let mut req = ctx.http.get(&url).query(&[
                ("q", query.as_str()),
                ("limit", &max_results.to_string()),
                ("format", "json"),
            ]);
            if !api_key.trim().is_empty() {
                req = req.header("Zotero-API-Key", api_key.trim());
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(err) => return ToolOutput::err(format!("Zotero request failed: {err}")),
            };
            if !resp.status().is_success() {
                return ToolOutput::err(format!("Zotero API HTTP {}", resp.status().as_u16()));
            }
            let items: Vec<Value> = resp.json().await.unwrap_or_default();
            if items.is_empty() {
                return ToolOutput::ok(format!("No Zotero items found for '{query}'."));
            }
            let mut lines = Vec::new();
            let mut sources = Vec::new();
            for (idx, item) in items.iter().enumerate() {
                let data = item.get("data").unwrap_or(item);
                let title = data
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or("Untitled");
                let year = data
                    .get("date")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .chars()
                    .take(4)
                    .collect::<String>();
                let url_val = data.get("url").and_then(Value::as_str).unwrap_or("");
                let key = item
                    .get("key")
                    .or_else(|| data.get("key"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let creators: Vec<String> = data
                    .get("creators")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|c| {
                                let last = c.get("lastName").and_then(Value::as_str).unwrap_or("");
                                let first =
                                    c.get("firstName").and_then(Value::as_str).unwrap_or("");
                                let full = format!("{first} {last}").trim().to_string();
                                if full.is_empty() { None } else { Some(full) }
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let abstract_note = data
                    .get("abstractNote")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                lines.push(format!(
                    "{}. **{}** ({}) — {}\n   {}",
                    idx + 1,
                    title,
                    year,
                    creators.join(", "),
                    truncate_chars(abstract_note, 220)
                ));
                sources.push(json!({
                    "type": "zotero",
                    "item_key": key,
                    "title": title,
                    "authors": creators,
                    "year": year,
                    "url": url_val,
                }));
            }
            ToolOutput {
                content: lines.join("\n"),
                sources,
                metadata: json!({ "query": query }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

// ── 14. geogebra_analysis (Phase 6B) ────────────────────────────────

struct GeoGebraAnalysisTool;

impl NativeTool for GeoGebraAnalysisTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "geogebra_analysis".to_string(),
            description:
                "Translate a mathematical or geometric problem into executable GeoGebra Classic commands."
                    .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "problem": { "type": "string", "description": "Geometry or algebra problem description" }
                },
                "required": ["problem"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let problem = args
                .get("problem")
                .or_else(|| args.get("query"))
                .or_else(|| args.get("prompt"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if problem.is_empty() {
                return ToolOutput::err("geogebra_analysis requires a non-empty `problem`.");
            }
            let messages = vec![
                ChatMessage::system(
                    "You are a GeoGebra Classic expert. Output valid GeoGebra commands as a JSON object \
                     {\"commands\": [\"...\"], \"explanation\": \"...\"} with no extra prose.",
                ),
                ChatMessage::user(problem.clone()),
            ];
            let raw = match complete_text(&ctx.http, &ctx.llm, &messages, ctx.cancel.clone()).await
            {
                Ok((text, _usage)) => text,
                Err(err) => return ToolOutput::err(format!("geogebra_analysis LLM error: {err}")),
            };
            let parsed = serde_json::from_str::<Value>(raw.trim()).ok();
            let commands = parsed
                .as_ref()
                .and_then(|v| v.get("commands"))
                .cloned()
                .unwrap_or_else(|| json!([]));
            ToolOutput {
                content: raw,
                sources: Vec::new(),
                metadata: json!({ "geogebra_commands": commands, "problem": problem }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

// ── 15. imagegen (Phase 6B) ─────────────────────────────────────────

fn resolve_media_service_endpoint(
    paths: &RuntimePaths,
    service: &str,
    env_override: &str,
    fallback_llm: &ResolvedLlmProfile,
) -> (String, String, String) {
    if let Ok(env_url) = std::env::var(env_override)
        && !env_url.trim().is_empty()
    {
        return (
            env_url.trim().trim_end_matches('/').to_string(),
            fallback_llm.api_key.clone(),
            if service == "imagegen" {
                "gpt-image-1".to_string()
            } else {
                "sora-2".to_string()
            },
        );
    }
    let catalog: Value = fs::read_to_string(paths.settings_dir().join("model_catalog.json"))
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_else(|| json!({}));
    let active_pid = catalog
        .pointer(&format!("/services/{service}/active_profile_id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let active_mid = catalog
        .pointer(&format!("/services/{service}/active_model_id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if let Some(prof) = catalog
        .pointer(&format!("/services/{service}/profiles"))
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .find(|p| p.get("id").and_then(Value::as_str) == Some(active_pid))
                .or_else(|| arr.first())
        })
    {
        let base = prof
            .get("base_url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .trim_end_matches('/')
            .to_string();
        let key = prof
            .get("api_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let model = prof
            .get("models")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|m| m.get("id").and_then(Value::as_str) == Some(active_mid))
                    .or_else(|| arr.first())
            })
            .and_then(|m| m.get("model").or_else(|| m.get("id")))
            .and_then(Value::as_str)
            .unwrap_or(if service == "imagegen" {
                "gpt-image-1"
            } else {
                "sora-2"
            })
            .to_string();
        if !base.is_empty() {
            return (base, key, model);
        }
    }
    (
        fallback_llm.base_url.trim_end_matches('/').to_string(),
        fallback_llm.api_key.clone(),
        if service == "imagegen" {
            "gpt-image-1".to_string()
        } else {
            "sora-2".to_string()
        },
    )
}

struct ImageGenTool;

impl NativeTool for ImageGenTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "imagegen".to_string(),
            description: "Generate an educational image/diagram via an OpenAI-compatible image generation endpoint."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "prompt": { "type": "string", "description": "Visual description of the image to generate" },
                    "size": { "type": "string", "default": "1024x1024" }
                },
                "required": ["prompt"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let prompt = args
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if prompt.is_empty() {
                return ToolOutput::err("imagegen requires a non-empty `prompt`.");
            }
            let size = args
                .get("size")
                .and_then(Value::as_str)
                .unwrap_or("1024x1024");
            let (base_url, api_key, model) = resolve_media_service_endpoint(
                &ctx.paths,
                "imagegen",
                "DEEPTUTOR_IMAGEGEN_BASE_URL",
                &ctx.llm,
            );
            if base_url.is_empty() {
                return ToolOutput::err("No imagegen provider base_url configured.");
            }
            let mut req = ctx
                .http
                .post(format!("{base_url}/images/generations"))
                .json(&json!({
                    "model": model,
                    "prompt": prompt,
                    "size": size,
                    "n": 1,
                    "response_format": "b64_json",
                }));
            if !api_key.is_empty() {
                req = req.bearer_auth(&api_key);
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(err) => return ToolOutput::err(format!("imagegen request failed: {err}")),
            };
            if !resp.status().is_success() {
                return ToolOutput::err(format!("imagegen HTTP {}", resp.status().as_u16()));
            }
            let body: Value = resp.json().await.unwrap_or(json!({}));
            let first = body.pointer("/data/0").cloned().unwrap_or(json!({}));
            let bytes = if let Some(b64) = first.get("b64_json").and_then(Value::as_str) {
                match base64::engine::general_purpose::STANDARD.decode(b64.trim()) {
                    Ok(b) => b,
                    Err(err) => return ToolOutput::err(format!("Invalid image base64: {err}")),
                }
            } else if let Some(img_url) = first.get("url").and_then(Value::as_str) {
                match ctx.http.get(img_url).send().await {
                    Ok(r) if r.status().is_success() => {
                        r.bytes().await.unwrap_or_default().to_vec()
                    }
                    Ok(r) => {
                        return ToolOutput::err(format!(
                            "Failed downloading generated image (HTTP {})",
                            r.status().as_u16()
                        ));
                    }
                    Err(err) => return ToolOutput::err(format!("Image download error: {err}")),
                }
            } else {
                return ToolOutput::err("Image provider returned neither `b64_json` nor `url`.");
            };

            let id = &Uuid::new_v4().simple().to_string()[..12];
            let fname = format!("img_{id}.png");
            let out_dir = ctx
                .paths
                .user_workspace_root(&ctx.user_id, ctx.is_admin)
                .join("user")
                .join("outputs")
                .join("images");
            if let Err(err) = fs::create_dir_all(&out_dir) {
                return ToolOutput::err(format!("Could not create outputs/images dir: {err}"));
            }
            if let Err(err) = fs::write(out_dir.join(&fname), &bytes) {
                return ToolOutput::err(format!("Could not save generated image: {err}"));
            }
            let rel_url = format!("/files/outputs/images/{fname}");
            ToolOutput {
                content: format!("Generated image saved at `{rel_url}`.\n\n![{prompt}]({rel_url})"),
                sources: Vec::new(),
                metadata: json!({
                    "artifacts": [{
                        "type": "image",
                        "filename": fname,
                        "url": rel_url,
                        "bytes": bytes.len(),
                    }]
                }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

// ── 16. videogen (Phase 6B) ─────────────────────────────────────────

struct VideoGenTool;

impl NativeTool for VideoGenTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "videogen".to_string(),
            description:
                "Generate a short educational video via a configured video generation endpoint."
                    .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "prompt": { "type": "string", "description": "Description of the video to generate" },
                    "duration_seconds": { "type": "integer", "default": 5 }
                },
                "required": ["prompt"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let prompt = args
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if prompt.is_empty() {
                return ToolOutput::err("videogen requires a non-empty `prompt`.");
            }
            let duration = args
                .get("duration_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(5)
                .clamp(2, 30);
            let (base_url, api_key, model) = resolve_media_service_endpoint(
                &ctx.paths,
                "videogen",
                "DEEPTUTOR_VIDEOGEN_BASE_URL",
                &ctx.llm,
            );
            if base_url.is_empty() {
                return ToolOutput::err("No videogen provider base_url configured.");
            }
            let mut req = ctx
                .http
                .post(format!("{base_url}/videos/generations"))
                .json(&json!({
                    "model": model,
                    "prompt": prompt,
                    "duration": duration,
                }));
            if !api_key.is_empty() {
                req = req.bearer_auth(&api_key);
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(err) => return ToolOutput::err(format!("videogen request failed: {err}")),
            };
            if !resp.status().is_success() {
                return ToolOutput::err(format!("videogen HTTP {}", resp.status().as_u16()));
            }
            let body: Value = resp.json().await.unwrap_or(json!({}));
            if let Some(vid_url) = body
                .pointer("/data/0/url")
                .or_else(|| body.get("url"))
                .and_then(Value::as_str)
            {
                return ToolOutput {
                    content: format!("Generated video ready: {vid_url}"),
                    sources: Vec::new(),
                    metadata: json!({
                        "artifacts": [{ "type": "video", "url": vid_url, "prompt": prompt }]
                    }),
                    success: true,
                    pause_for_user: None,
                };
            }
            let job_id = body
                .get("id")
                .or_else(|| body.get("job_id"))
                .and_then(Value::as_str)
                .unwrap_or("queued");
            ToolOutput {
                content: format!("Video generation job `{job_id}` submitted."),
                sources: Vec::new(),
                metadata: json!({ "job_id": job_id, "response": body }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

// ── 17. exec (Policy-Gated, Timeout-Bounded Shell Tool — Phase 6B) ──

struct ExecTool;

impl NativeTool for ExecTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "exec".to_string(),
            description:
                "Run a short, timeout-bounded command in the workspace (admin/policy-gated)."
                    .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command to execute" },
                    "timeout_seconds": { "type": "integer", "default": 10 }
                },
                "required": ["command"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let allowed = ctx.is_admin
                || std::env::var("DEEPTUTOR_ENABLE_EXEC").is_ok_and(|v| v.trim() == "1");
            if !allowed {
                return ToolOutput::err("`exec` tool is disabled for non-admin accounts.");
            }
            let command = args
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if command.is_empty() {
                return ToolOutput::err("exec requires a non-empty `command`.");
            }
            let timeout_secs = args
                .get("timeout_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(10)
                .clamp(1, 15);
            let mut cmd = if cfg!(windows) {
                let mut c = tokio::process::Command::new("powershell");
                c.args(["-NoProfile", "-NonInteractive", "-Command", &command]);
                c
            } else {
                let mut c = tokio::process::Command::new("sh");
                c.args(["-c", &command]);
                c
            };
            cmd.current_dir(&ctx.paths.home);
            let run = tokio::time::timeout(Duration::from_secs(timeout_secs), cmd.output()).await;
            match run {
                Ok(Ok(out)) => {
                    let code = out.status.code().unwrap_or(-1);
                    let stdout = truncate_chars(&String::from_utf8_lossy(&out.stdout), 12_000);
                    let stderr = truncate_chars(&String::from_utf8_lossy(&out.stderr), 4_000);
                    let content = if stderr.is_empty() {
                        format!("exit_code={code}\n{stdout}")
                    } else {
                        format!("exit_code={code}\nstdout:\n{stdout}\nstderr:\n{stderr}")
                    };
                    ToolOutput {
                        content,
                        sources: Vec::new(),
                        metadata: json!({ "exit_code": code }),
                        success: out.status.success(),
                        pause_for_user: None,
                    }
                }
                Ok(Err(err)) => ToolOutput::err(format!("exec spawn error: {err}")),
                Err(_) => ToolOutput::err(format!("exec timed out after {timeout_secs}s")),
            }
        })
    }
}

// ── 18. read_skill (Dynamic SKILL.md Loader — Phase 6B) ─────────────

struct ReadSkillTool;

impl NativeTool for ReadSkillTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "read_skill".to_string(),
            description: "Load the full SKILL.md instructions for an installed skill by name."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Skill slug name" }
                },
                "required": ["name"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let name = args
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if name.is_empty() || name.contains('/') || name.contains('\\') || name.contains("..") {
                return ToolOutput::err("Invalid skill name.");
            }
            let candidates = [
                ctx.paths
                    .skills_dir_for_user(&ctx.user_id, ctx.is_admin)
                    .join(&name)
                    .join("SKILL.md"),
                ctx.paths
                    .skills_dir_for_user("local-admin", true)
                    .join(&name)
                    .join("SKILL.md"),
                ctx.paths
                    .runtime_state_dir_for_user(&ctx.user_id, ctx.is_admin)
                    .join("skills")
                    .join(&name)
                    .join("SKILL.md"),
            ];
            for path in candidates {
                if path.is_file()
                    && let Ok(text) = fs::read_to_string(&path)
                {
                    return ToolOutput {
                        content: truncate_chars(&text, 24_000),
                        sources: Vec::new(),
                        metadata: json!({ "skill": name, "path": path.display().to_string() }),
                        success: true,
                        pause_for_user: None,
                    };
                }
            }
            ToolOutput::err(format!("Skill `{name}` not found."))
        })
    }
}

// ── 19. mcp_call (Streamable-HTTP MCP tools/list & tools/call — Phase 6B) ──

struct McpCallTool;

fn resolve_mcp_server(
    paths: &RuntimePaths,
    user_id: &str,
    is_admin: bool,
    server_name: &str,
) -> Option<Value> {
    let files = [
        paths
            .runtime_state_dir_for_user(user_id, is_admin)
            .join("space_mcp")
            .join("servers.json"),
        paths.mcp_config_file(),
        paths.settings_dir().join("mcp.json"),
    ];
    for file in files {
        let Ok(raw) = fs::read_to_string(&file) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let servers = val
            .get("servers")
            .or_else(|| val.get("mcpServers"))
            .unwrap_or(&val);
        if let Some(cfg) = servers.get(server_name).filter(|v| v.is_object()) {
            return Some(cfg.clone());
        }
    }
    None
}

impl NativeTool for McpCallTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "mcp_call".to_string(),
            description:
                "List or invoke tools on a configured remote Streamable-HTTP MCP server via JSON-RPC 2.0."
                    .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string", "description": "Configured MCP server name" },
                    "tool_name": { "type": "string", "description": "Remote MCP tool name (omit to run tools/list)" },
                    "arguments": { "type": "object", "description": "JSON arguments for tools/call" }
                },
                "required": ["server"]
            }),
        }
    }

    fn execute<'a>(&'a self, args: Value, ctx: &'a ToolContext) -> BoxToolFuture<'a> {
        Box::pin(async move {
            let server = args
                .get("server")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if server.is_empty() {
                return ToolOutput::err("mcp_call requires a non-empty `server` name.");
            }
            let Some(cfg) = resolve_mcp_server(&ctx.paths, &ctx.user_id, ctx.is_admin, &server)
            else {
                return ToolOutput::err(format!("MCP server `{server}` is not configured."));
            };
            let url = cfg
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if url.is_empty() {
                return ToolOutput::err(format!(
                    "MCP server `{server}` has no HTTP `url` configured."
                ));
            }
            let tool_name = args
                .get("tool_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let rpc_body = if tool_name.is_empty() {
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/list",
                    "params": {}
                })
            } else {
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": tool_name,
                        "arguments": args.get("arguments").cloned().unwrap_or_else(|| json!({}))
                    }
                })
            };
            let mut req = ctx.http.post(&url).json(&rpc_body);
            if let Some(headers) = cfg.get("headers").and_then(Value::as_object) {
                for (k, v) in headers {
                    if let Some(val_str) = v.as_str() {
                        req = req.header(k.as_str(), val_str);
                    }
                }
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(err) => return ToolOutput::err(format!("MCP server `{server}` error: {err}")),
            };
            if !resp.status().is_success() {
                return ToolOutput::err(format!(
                    "MCP server `{server}` returned HTTP {}",
                    resp.status().as_u16()
                ));
            }
            let val: Value = resp.json().await.unwrap_or(json!({}));
            if let Some(err) = val.get("error") {
                return ToolOutput::err(format!("MCP JSON-RPC error: {err}"));
            }
            let result = val.get("result").cloned().unwrap_or(val);
            ToolOutput {
                content: serde_json::to_string_pretty(&result).unwrap_or_default(),
                sources: Vec::new(),
                metadata: json!({ "mcp_server": server, "tool_name": tool_name }),
                success: true,
                pause_for_user: None,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_ask_user_legacy_and_strips_redundant_other() {
        let payload = build_ask_user_payload(&json!({
            "question": "Which level should we target?",
            "options": [
                {"label": "Beginner (Recommended)", "description": "Intuition first"},
                "Graduate",
                {"label": "Other"},
                "其他"
            ]
        }))
        .unwrap();
        let questions = payload["questions"].as_array().unwrap();
        assert_eq!(questions.len(), 1);
        assert_eq!(questions[0]["id"], "q1");
        let opts = questions[0]["options"].as_array().unwrap();
        assert_eq!(opts.len(), 2);
        assert_eq!(opts[0]["label"], "Beginner (Recommended)");
        assert_eq!(opts[1]["label"], "Graduate");
    }

    #[test]
    fn parses_arxiv_atom_feed_entries() {
        let sample = r#"<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <id>http://arxiv.org/abs/1706.03762v7</id>
            <published>2017-06-12T17:57:34Z</published>
            <title>Attention Is All
              You Need</title>
            <summary>We propose the Transformer architecture.</summary>
            <author><name>Ashish Vaswani</name></author>
            <author><name>Noam Shazeer</name></author>
          </entry>
        </feed>"#;
        let papers = parse_arxiv_atom(sample, 3);
        assert_eq!(papers.len(), 1);
        assert_eq!(papers[0]["title"], "Attention Is All You Need");
        assert_eq!(papers[0]["year"], "2017");
        assert_eq!(papers[0]["arxiv_id"], "1706.03762v7");
        assert_eq!(papers[0]["authors"].as_array().unwrap().len(), 2);
    }
}
