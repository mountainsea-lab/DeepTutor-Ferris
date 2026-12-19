//! Native Rust CLI for DeepTutor (`deeptutor-cli`).
//!
//! Covers Phase 3.1 - 3.5 native CLI parity without starting Python:
//! - `deeptutor status`
//! - `deeptutor module list [--json]`
//! - `deeptutor memory show`
//! - `deeptutor session list [--limit N] [--json]`
//! - `deeptutor partner list [--json]`
//! - `deeptutor run <capability> <prompt> [--session ID] [--kb a,b] [--tools a,b] [--language LANG]`
//! - `deeptutor kb list | create | index | search [--provider ...] [--rerank]`
//! - `deeptutor tts <text> --output <file.mp3> [--voice NAME] [--speed 1.0]`
//! - `deeptutor transcript <video_url_or_id> [--lang en,zh] [--json]`
//! - `deeptutor search <query>` / `deeptutor fetch <url>`
//! - `deeptutor parse <file>` / `deeptutor docx-export <in.md> -o <out.docx>`

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use deeptutor_auth::{AuthService, LOCAL_ADMIN_ID};
use deeptutor_config::{ModuleCatalog, ModuleStatus, RuntimePaths, RuntimeSettingsService};
use deeptutor_media::edge_tts::{EDGE_DEFAULT_VOICE, synthesize_edge_mp3};
use deeptutor_media::youtube_transcript::fetch_youtube_transcript;
use deeptutor_runtime::TurnCoordinator;
use deeptutor_runtime::llm_config::resolve_active_llm;
use deeptutor_runtime::protocol::{StartTurnPayload, StreamEventType};
use deeptutor_runtime::tools::load_l3_memory_concat;
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use serde_json::{Value, json};

#[derive(Debug, Parser)]
#[command(
    name = "deeptutor",
    version,
    about = "DeepTutor native Rust CLI (Phase 3.6)"
)]
struct Cli {
    /// Override DEEPTUTOR_HOME runtime directory.
    #[arg(long, global = true)]
    home: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Print runtime home, active LLM profile, auth status, and module summary.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Inspect module manifests and enabled states.
    Module {
        #[command(subcommand)]
        action: ModuleAction,
    },
    /// Inspect persisted learner memory (L3 memory files).
    Memory {
        #[command(subcommand)]
        action: MemoryAction,
    },
    /// Inspect local SQLite chat sessions.
    Session {
        #[command(subcommand)]
        action: SessionAction,
    },
    /// Run a native Rust capability turn (`chat`, `ask_questions`, `deep_solve`, `deep_question`, `deep_research`, `visualize`).
    Run {
        /// Capability name (`chat`, `ask_questions`, `deep_solve`, `deep_question`, `deep_research`, `visualize`).
        capability: String,
        /// User prompt to execute.
        prompt: String,
        /// Optional existing session id to continue.
        #[arg(long)]
        session: Option<String>,
        /// Comma-separated list of native tools to mount (e.g. `brainstorm,reason,paper_search`).
        #[arg(long, value_delimiter = ',')]
        tools: Option<Vec<String>>,
        /// Comma-separated list of local knowledge bases to attach (native M-01 `rag` tool).
        #[arg(long, value_delimiter = ',')]
        kb: Vec<String>,
        /// Preferred reply language (`en`, `zh`, etc.).
        #[arg(long, default_value = "en")]
        language: String,
    },
    /// Manage and query local knowledge bases with native M-01/M-02/M-03/M-04 RAG engines.
    Kb {
        #[command(subcommand)]
        action: KbAction,
    },
    /// Inspect configured IM-connected study partners (native M-11).
    Partner {
        #[command(subcommand)]
        action: PartnerAction,
    },
    /// Synthesize speech into an MP3 file using native M-12 Edge TTS WSS.
    Tts {
        /// Text to synthesize.
        text: String,
        /// Output `.mp3` path.
        #[arg(short, long)]
        output: PathBuf,
        /// Edge neural voice name (defaults to `zh-CN-XiaoxiaoNeural`).
        #[arg(long)]
        voice: Option<String>,
        /// Speed multiplier between 0.5 and 2.0.
        #[arg(long)]
        speed: Option<f64>,
    },
    /// Fetch normalized transcript cues from a YouTube URL or 11-char video id (native M-12).
    Transcript {
        /// YouTube video URL or 11-character video id.
        video: String,
        /// Comma-separated preferred language codes (default: `en,zh`).
        #[arg(long, value_delimiter = ',')]
        lang: Vec<String>,
        /// Output full JSON payload instead of timestamped lines.
        #[arg(long)]
        json: bool,
    },
    /// Keyless DuckDuckGo web search (native M-13).
    Search {
        /// Search query.
        query: String,
        /// Maximum results (1-20).
        #[arg(long, default_value_t = 5)]
        max_results: usize,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Fetch a public web page with SSRF protection and extract readable Markdown (native M-13).
    Fetch {
        /// Target `http://` or `https://` URL.
        url: String,
        /// Maximum output characters.
        #[arg(long, default_value_t = 20_000)]
        max_chars: usize,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Parse a local document (PDF, DOCX, PPTX, XLSX/ODS, EPUB, .marginpkg, text) via native M-05/M-06/M-08 or external M-07 HTTP parser.
    Parse {
        /// Path to local document file.
        file: PathBuf,
        /// Maximum extracted characters.
        #[arg(long, default_value_t = 200_000)]
        max_chars: usize,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Export a Markdown file to an OOXML `.docx` document (native M-06).
    DocxExport {
        /// Input Markdown file.
        input: PathBuf,
        /// Output `.docx` file path.
        #[arg(short, long)]
        output: PathBuf,
        /// Optional document title heading.
        #[arg(long)]
        title: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ModuleAction {
    /// List all discovered DeepTutor modules.
    List {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum MemoryAction {
    /// Print concatenated L3 learner memory markdown.
    Show,
}

#[derive(Debug, Subcommand)]
enum SessionAction {
    /// List recent chat sessions from `chat_history.db`.
    List {
        /// Maximum number of sessions to show.
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum PartnerAction {
    /// List configured study partners from `data/partners/`.
    List {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum KbAction {
    /// List local knowledge bases under `data/knowledge_bases/`.
    List {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Create a local knowledge base and optionally ingest initial documents.
    Create {
        /// Knowledge base folder name.
        kb_name: String,
        /// Optional document path(s) to copy into `<kb>/raw/` and index.
        #[arg(long)]
        doc: Vec<PathBuf>,
    },
    /// Incrementally index a local knowledge base directory into `rust_rag_index.db`.
    Index {
        /// Knowledge base folder name under `data/knowledge_bases/`.
        kb_name: String,
        /// Also build/refresh the native LLM + community Knowledge Graph (`rust_knowledge_graph.json`).
        #[arg(long)]
        graph: bool,
        /// Output machine-readable JSON stats.
        #[arg(long)]
        json: bool,
    },
    /// Search a local knowledge base (`rust_hybrid`, `lightrag`, `edgequake`, `graphrag`, or `pageindex`) with optional rerank.
    Search {
        /// Knowledge base folder name under `data/knowledge_bases/`.
        kb_name: String,
        /// Search query text.
        query: String,
        /// Engine (`rust_hybrid`, `lightrag`, `edgequake`, `graphrag`, or `pageindex`).
        #[arg(long, default_value = "rust_hybrid")]
        provider: String,
        /// Retrieval mode (`hybrid`, `bm25`, `vector`, `local`, `global`).
        #[arg(long, default_value = "hybrid")]
        mode: String,
        /// Maximum number of chunks to return.
        #[arg(long, default_value_t = 5)]
        top_k: usize,
        /// Apply native M-04 reranker to top candidates.
        #[arg(long)]
        rerank: bool,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

fn resolve_paths(home: Option<PathBuf>) -> RuntimePaths {
    match home {
        Some(h) => RuntimePaths::with_home(h),
        None => RuntimePaths::from_env(),
    }
}

fn load_module_statuses(paths: &RuntimePaths) -> Result<Vec<ModuleStatus>, String> {
    let catalog = ModuleCatalog::load(paths).map_err(|e| e.to_string())?;
    Ok(catalog.module_statuses(&paths.modules_state_file(), false))
}

fn build_status_payload(paths: &RuntimePaths) -> Value {
    let settings = RuntimeSettingsService::new(paths.settings_dir());
    let auth = AuthService::new(paths.clone(), settings);
    let llm = resolve_active_llm(paths, None);
    let modules = load_module_statuses(paths).unwrap_or_default();
    let enabled_modules = modules.iter().filter(|m| m.enabled).count();

    json!({
        "runtime_home": paths.home.display().to_string(),
        "data_root": paths.data_root().display().to_string(),
        "auth_enabled": auth.auth_enabled(),
        "pocketbase_enabled": auth.pocketbase_enabled(),
        "modules_total": modules.len(),
        "modules_enabled": enabled_modules,
        "active_llm": llm.map(|p| json!({
            "binding": p.binding,
            "model": p.model,
            "base_url": p.base_url,
            "wire_protocol": p.wire_protocol(),
        })),
    })
}

async fn run_cli(cli: Cli) -> Result<(), String> {
    let paths = resolve_paths(cli.home);

    match cli.command {
        Commands::Status { json: as_json } => {
            let payload = build_status_payload(&paths);
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".to_string())
                );
            } else {
                println!("DeepTutor Native Rust CLI");
                println!(
                    "  Home:        {}",
                    payload["runtime_home"].as_str().unwrap_or("")
                );
                println!(
                    "  Auth:        {}",
                    if payload["auth_enabled"].as_bool().unwrap_or(false) {
                        "enabled"
                    } else {
                        "disabled (local-admin)"
                    }
                );
                println!(
                    "  Modules:     {}/{} enabled",
                    payload["modules_enabled"].as_u64().unwrap_or(0),
                    payload["modules_total"].as_u64().unwrap_or(0)
                );
                if let Some(llm) = payload["active_llm"].as_object() {
                    println!(
                        "  Active LLM:  {} / {} ({})",
                        llm.get("binding").and_then(Value::as_str).unwrap_or("-"),
                        llm.get("model").and_then(Value::as_str).unwrap_or("-"),
                        llm.get("wire_protocol")
                            .and_then(Value::as_str)
                            .unwrap_or("unsupported"),
                    );
                } else {
                    println!("  Active LLM:  <not configured>");
                }
            }
            Ok(())
        }
        Commands::Module {
            action: ModuleAction::List { json: as_json },
        } => {
            let statuses = load_module_statuses(&paths)?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({ "modules": statuses }))
                        .map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "{:<20} {:<10} {:<10} CAPABILITIES",
                    "MODULE", "ENABLED", "INSTALLED"
                );
                for m in &statuses {
                    let caps = if m.capabilities.is_empty() {
                        "-".to_string()
                    } else {
                        m.capabilities.join(", ")
                    };
                    println!(
                        "{:<20} {:<10} {:<10} {}",
                        m.id, m.enabled, m.installed, caps
                    );
                }
            }
            Ok(())
        }
        Commands::Memory {
            action: MemoryAction::Show,
        } => {
            let text = load_l3_memory_concat(&paths, LOCAL_ADMIN_ID, true);
            if text.trim().is_empty() {
                println!("(no L3 memory recorded yet)");
            } else {
                println!("{text}");
            }
            Ok(())
        }
        Commands::Session {
            action:
                SessionAction::List {
                    limit,
                    json: as_json,
                },
        } => {
            let db_path = db_path_for_user(&paths, LOCAL_ADMIN_ID, true);
            if !db_path.is_file() {
                if as_json {
                    println!("{{\"sessions\": []}}");
                } else {
                    println!("(no sessions yet)");
                }
                return Ok(());
            }
            let store = SqliteSessionStore::open(db_path).map_err(|e| e.to_string())?;
            let sessions = store
                .list_sessions(limit.clamp(1, 500), 0, None)
                .map_err(|e| e.to_string())?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({ "sessions": sessions }))
                        .map_err(|e| e.to_string())?
                );
            } else if sessions.is_empty() {
                println!("(no sessions yet)");
            } else {
                println!("{:<38} {:<6} TITLE", "SESSION_ID", "MSGS");
                for s in &sessions {
                    println!("{:<38} {:<6} {}", s.id, s.message_count, s.title);
                }
            }
            Ok(())
        }
        Commands::Run {
            capability,
            prompt,
            session,
            tools,
            kb,
            language,
        } => {
            let cap = capability.trim().to_string();
            if !matches!(
                cap.as_str(),
                "chat"
                    | "ask_questions"
                    | "deep_solve"
                    | "deep_question"
                    | "deep_research"
                    | "visualize"
            ) {
                return Err(format!(
                    "Capability '{cap}' is not yet native in Rust CLI. Supported: chat, ask_questions, deep_solve, deep_question, deep_research, visualize."
                ));
            }
            let profile = resolve_active_llm(&paths, None).ok_or_else(|| {
                "No active LLM profile configured (set DEEPTUTOR_LLM_BASE_URL + DEEPTUTOR_LLM_MODEL or configure model_catalog.json).".to_string()
            })?;
            if profile.wire_protocol().is_none() {
                return Err(format!(
                    "Active LLM binding '{}' uses a wire protocol not yet native in Rust.",
                    profile.binding
                ));
            }

            let payload = StartTurnPayload {
                content: prompt,
                capability: Some(cap),
                session_id: session,
                tools,
                knowledge_bases: kb,
                language: Some(language),
                persist_user_message: true,
                ..StartTurnPayload::default()
            };

            let coordinator = TurnCoordinator::new();
            let (session_id, turn_id) = coordinator
                .start_native_chat_turn(
                    paths.clone(),
                    LOCAL_ADMIN_ID.to_string(),
                    true,
                    payload,
                    profile,
                )
                .await?;
            eprintln!("[session={session_id} turn={turn_id}]");

            let mut rx = coordinator
                .subscribe_turn(paths, LOCAL_ADMIN_ID.to_string(), true, turn_id, 0)
                .await;
            let mut stdout = io::stdout();
            let mut printed_content = false;
            while let Some(ev) = rx.recv().await {
                match ev.event_type {
                    StreamEventType::Content => {
                        if !ev.content.is_empty() {
                            let _ = write!(stdout, "{}", ev.content);
                            let _ = stdout.flush();
                            printed_content = true;
                        }
                    }
                    StreamEventType::StageStart => {
                        if !ev.stage.is_empty() {
                            eprintln!("[stage: {}]", ev.stage);
                        }
                    }
                    StreamEventType::ToolCall => {
                        let name = if !ev.content.is_empty() {
                            ev.content.as_str()
                        } else {
                            ev.metadata
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                        };
                        eprintln!("[tool_call: {name}]");
                    }
                    StreamEventType::WaitForInput => {
                        eprintln!("\n[waiting_input] {}", ev.content);
                        break;
                    }
                    StreamEventType::Error => {
                        let msg = if ev.content.is_empty() {
                            "Turn failed".to_string()
                        } else {
                            ev.content
                        };
                        return Err(msg);
                    }
                    StreamEventType::Done => {
                        if printed_content {
                            println!();
                        }
                        break;
                    }
                    _ => {}
                }
            }
            Ok(())
        }
        Commands::Partner {
            action: PartnerAction::List { json: as_json },
        } => {
            let store = deeptutor_partners::config::PartnerStore::new(&paths);
            let mut items = Vec::new();
            for pid in store.list_partner_ids() {
                if let Ok(Some(cfg)) = store.load_config(&pid) {
                    items.push(cfg.to_list_item(&pid, true));
                }
            }
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&items).map_err(|e| e.to_string())?
                );
            } else if items.is_empty() {
                println!("(no partners configured yet)");
            } else {
                println!("{:<24} {:<24} CHANNELS", "PARTNER_ID", "NAME");
                for it in &items {
                    let chs = it["channels"]
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "-".to_string());
                    println!(
                        "{:<24} {:<24} {}",
                        it["partner_id"].as_str().unwrap_or(""),
                        it["name"].as_str().unwrap_or(""),
                        chs
                    );
                }
            }
            Ok(())
        }
        Commands::Kb { action } => match action {
            KbAction::List { json: as_json } => {
                let base_dir = paths.knowledge_bases_dir_for_user(LOCAL_ADMIN_ID, true);
                let mut names = Vec::new();
                if let Ok(rd) = fs::read_dir(&base_dir) {
                    for e in rd.flatten() {
                        if e.path().is_dir() {
                            let n = e.file_name().to_string_lossy().into_owned();
                            if !n.starts_with('.') {
                                names.push(n);
                            }
                        }
                    }
                }
                names.sort();
                if as_json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&json!({ "knowledge_bases": names }))
                            .map_err(|e| e.to_string())?
                    );
                } else if names.is_empty() {
                    println!("(no knowledge bases yet)");
                } else {
                    for n in &names {
                        println!("{n}");
                    }
                }
                Ok(())
            }
            KbAction::Create { kb_name, doc } => {
                if kb_name.trim().is_empty()
                    || kb_name.contains('/')
                    || kb_name.contains('\\')
                    || kb_name.contains("..")
                {
                    return Err("Invalid knowledge base name".to_string());
                }
                let kb_dir = paths
                    .knowledge_bases_dir_for_user(LOCAL_ADMIN_ID, true)
                    .join(&kb_name);
                let raw_dir = kb_dir.join("raw");
                fs::create_dir_all(&raw_dir).map_err(|e| e.to_string())?;
                for src in &doc {
                    let fname = src
                        .file_name()
                        .ok_or_else(|| format!("Invalid file path: {}", src.display()))?;
                    fs::copy(src, raw_dir.join(fname)).map_err(|e| e.to_string())?;
                }
                let index = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
                    .map_err(|e| e.to_string())?;
                let client = reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(15))
                    .build()
                    .map_err(|e| e.to_string())?;
                let embedder = deeptutor_rag::embedder::resolve_active_embedding(&paths);
                let stats = index
                    .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "Created KB '{kb_name}' at {} (docs={}, chunks={})",
                    kb_dir.display(),
                    stats.indexed_docs,
                    stats.total_chunks
                );
                Ok(())
            }
            KbAction::Index {
                kb_name,
                graph: build_graph_flag,
                json: as_json,
            } => {
                if kb_name.trim().is_empty()
                    || kb_name.contains('/')
                    || kb_name.contains('\\')
                    || kb_name.contains("..")
                {
                    return Err("Invalid knowledge base name".to_string());
                }
                let kb_dir = paths
                    .knowledge_bases_dir_for_user(LOCAL_ADMIN_ID, true)
                    .join(&kb_name);
                if !kb_dir.is_dir() {
                    return Err(format!(
                        "Knowledge base '{kb_name}' not found at {}",
                        kb_dir.display()
                    ));
                }
                let index = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
                    .map_err(|e| e.to_string())?;
                let client = reqwest::Client::builder()
                    .no_proxy()
                    .connect_timeout(std::time::Duration::from_secs(15))
                    .build()
                    .map_err(|e| e.to_string())?;
                let parse_cfg =
                    deeptutor_docs::pipeline::DocumentParsingConfig::load_from_settings_dir(
                        &paths.settings_dir(),
                    );
                if parse_cfg.engine != "rust_builtin" && kb_dir.join("raw").is_dir() {
                    let raw_dir = kb_dir.join("raw");
                    if let Ok(rd) = fs::read_dir(&raw_dir) {
                        for ent in rd.flatten() {
                            let p = ent.path();
                            if p.is_file()
                                && let Ok(bytes) = fs::read(&p)
                                && let Ok(rel) = p.strip_prefix(&raw_dir)
                            {
                                let rel_posix = rel.to_string_lossy().replace('\\', "/");
                                let _ = deeptutor_docs::pipeline::parse_and_cache_kb_file(
                                    &client, &parse_cfg, &kb_dir, &rel_posix, &bytes,
                                )
                                .await;
                            }
                        }
                    }
                }
                let embedder = deeptutor_rag::embedder::resolve_active_embedding(&paths);
                let stats = index
                    .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
                    .await
                    .map_err(|e| e.to_string())?;
                let graph_summary = if build_graph_flag {
                    let raw_chunks = index.load_all_chunks().unwrap_or_default();
                    let text_chunks: Vec<deeptutor_rag::chunk::TextChunk> = raw_chunks
                        .into_iter()
                        .enumerate()
                        .map(|(i, (cid, _, fname, _, text))| {
                            let len = text.len();
                            let mut tc = deeptutor_rag::chunk::TextChunk::new(
                                text, i, &kb_name, &fname, 0, len,
                            );
                            tc.id = cid;
                            tc
                        })
                        .collect();
                    let graph = deeptutor_rag::llm_graph::build_knowledge_graph_hybrid(
                        &text_chunks,
                        &paths.settings_dir(),
                        &client,
                        embedder.as_ref(),
                        &deeptutor_rag::llm_graph::LlmGraphBuildOptions::default(),
                    )
                    .await;
                    let _ = graph.save_to_kb(&kb_dir);
                    Some(json!({
                        "engine": graph.build_engine(),
                        "entities": graph.entity_count(),
                        "relationships": graph.relationship_count(),
                        "communities": graph.communities().len(),
                    }))
                } else {
                    None
                };
                if as_json {
                    let mut out = serde_json::to_value(&stats).unwrap_or_else(|_| json!({}));
                    if let (Some(obj), Some(gs)) = (out.as_object_mut(), graph_summary) {
                        obj.insert("graph".to_string(), gs);
                    }
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                    );
                } else {
                    println!(
                        "Indexed KB '{kb_name}': scanned={} indexed={} skipped={} chunks={} embedded={}",
                        stats.scanned_files,
                        stats.indexed_docs,
                        stats.skipped_unchanged,
                        stats.total_chunks,
                        stats.embedded_chunks,
                    );
                    if let Some(gs) = graph_summary {
                        println!(
                            "Knowledge Graph ({}): entities={} relationships={} communities={}",
                            gs["engine"].as_str().unwrap_or("petgraph"),
                            gs["entities"],
                            gs["relationships"],
                            gs["communities"],
                        );
                    }
                }
                Ok(())
            }
            KbAction::Search {
                kb_name,
                query,
                provider,
                mode,
                top_k,
                rerank,
                json: as_json,
            } => {
                if kb_name.trim().is_empty()
                    || kb_name.contains('/')
                    || kb_name.contains('\\')
                    || kb_name.contains("..")
                {
                    return Err("Invalid knowledge base name".to_string());
                }
                let kb_dir = paths
                    .knowledge_bases_dir_for_user(LOCAL_ADMIN_ID, true)
                    .join(&kb_name);
                if !kb_dir.is_dir() {
                    return Err(format!(
                        "Knowledge base '{kb_name}' not found at {}",
                        kb_dir.display()
                    ));
                }
                let client = reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(15))
                    .build()
                    .map_err(|e| e.to_string())?;
                let embedder = deeptutor_rag::embedder::resolve_active_embedding(&paths);
                let rerank_prof = deeptutor_rag::rerank::resolve_active_rerank(&paths);
                let prov = provider.trim().to_ascii_lowercase();
                let fetch_k = if rerank {
                    (top_k * 3).max(top_k)
                } else {
                    top_k
                };

                let (mut hits, label) = match prov.as_str() {
                    "lightrag" | "lightrag_server" | "lightrag-server" | "edgequake" => {
                        let eng = deeptutor_rag::lightrag::DualModeLightRag::from_env_and_settings(
                            &paths.settings_dir(),
                            Some(&kb_dir),
                            Some(prov.as_str()),
                        );
                        let res = eng
                            .search(
                                &kb_dir,
                                &kb_name,
                                &query,
                                &mode,
                                fetch_k,
                                &client,
                                embedder.as_ref(),
                            )
                            .await
                            .map_err(|e| e.to_string())?;
                        let prefix = if prov == "edgequake" || res.engine == "edgequake" {
                            "edgequake"
                        } else {
                            "lightrag"
                        };
                        (res.hits, format!("{prefix}/{}", res.engine))
                    }
                    "pageindex" => {
                        let res = deeptutor_rag::pageindex::search_pageindex(
                            &kb_dir, &kb_name, &query, fetch_k,
                        )
                        .map_err(|e| e.to_string())?;
                        (res.hits, "pageindex".to_string())
                    }
                    _ => {
                        let index = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
                            .map_err(|e| e.to_string())?;
                        index
                            .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
                            .await
                            .map_err(|e| e.to_string())?;
                        let res = index
                            .search(&kb_name, &query, &mode, fetch_k, &client, embedder.as_ref())
                            .await
                            .map_err(|e| e.to_string())?;
                        (res.hits, format!("rust_hybrid/{}", res.mode))
                    }
                };
                if rerank {
                    let (r_hits, _) = deeptutor_rag::rerank::rerank_hits(
                        &query,
                        hits,
                        top_k,
                        &client,
                        rerank_prof.as_ref(),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    hits = r_hits;
                }
                if as_json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&json!({
                            "kb_name": kb_name,
                            "query": query,
                            "provider": label,
                            "rerank": rerank,
                            "hits": hits,
                        }))
                        .map_err(|e| e.to_string())?
                    );
                } else if hits.is_empty() {
                    println!("(no matching chunks in KB '{kb_name}')");
                } else {
                    println!("# KB '{kb_name}' search ({label}, rerank={rerank})");
                    for (idx, h) in hits.iter().enumerate() {
                        println!(
                            "{}. [{}#{} score={:.4}] {}",
                            idx + 1,
                            h.filename,
                            h.chunk_index,
                            h.score,
                            h.snippet
                        );
                    }
                }
                Ok(())
            }
        },
        Commands::Tts {
            text,
            output,
            voice,
            speed,
        } => {
            let resolved_voice = voice.as_deref().unwrap_or(EDGE_DEFAULT_VOICE);
            let (audio, mime) = synthesize_edge_mp3(&text, Some(resolved_voice), speed)
                .await
                .map_err(|e| e.to_string())?;
            if let Some(parent) = output.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            fs::write(&output, &audio).map_err(|e| e.to_string())?;
            println!(
                "Wrote {} bytes ({mime}) to {} (voice={resolved_voice})",
                audio.len(),
                output.display()
            );
            Ok(())
        }
        Commands::Transcript {
            video,
            lang,
            json: as_json,
        } => {
            let client = reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(15))
                .build()
                .map_err(|e| e.to_string())?;
            let result = fetch_youtube_transcript(&client, &video, &lang)
                .await
                .map_err(|e| e.to_string())?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&result).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "# YouTube {} ({}, auto={})",
                    result.video_id, result.language, result.is_auto_generated
                );
                for cue in &result.cues {
                    println!("[{:>7.2}s] {}", cue.start, cue.text);
                }
            }
            Ok(())
        }
        Commands::Search {
            query,
            max_results,
            json: as_json,
        } => {
            let client = reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(15))
                .build()
                .map_err(|e| e.to_string())?;
            let hits = deeptutor_fetch::ddg::search_duckduckgo_html(&client, &query, max_results)
                .await
                .map_err(|e| e.to_string())?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&hits).map_err(|e| e.to_string())?
                );
            } else if hits.is_empty() {
                println!("(no results)");
            } else {
                for (idx, h) in hits.iter().enumerate() {
                    println!("{}. {} — {}", idx + 1, h.title, h.url);
                    if !h.snippet.is_empty() {
                        println!("   {}", h.snippet);
                    }
                }
            }
            Ok(())
        }
        Commands::Fetch {
            url,
            max_chars,
            json: as_json,
        } => {
            let opts = deeptutor_fetch::extractor::FetchOptions {
                max_chars,
                allow_private_hosts: false,
                ..Default::default()
            };
            let outcome =
                deeptutor_fetch::extractor::fetch_url_as_markdown_with_options(&url, opts).await;
            if !outcome.ok {
                return Err(outcome.error);
            }
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&outcome).map_err(|e| e.to_string())?
                );
            } else {
                if !outcome.title.is_empty() {
                    println!("# {}\n", outcome.title);
                }
                println!("{}", outcome.markdown);
            }
            Ok(())
        }
        Commands::Parse {
            file,
            max_chars,
            json: as_json,
        } => {
            let bytes = fs::read(&file).map_err(|e| e.to_string())?;
            let filename = file
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("document.bin");
            let client = reqwest::Client::builder()
                .no_proxy()
                .connect_timeout(std::time::Duration::from_secs(15))
                .build()
                .map_err(|e| e.to_string())?;
            let cfg = deeptutor_docs::pipeline::DocumentParsingConfig::load_from_settings_dir(
                &paths.settings_dir(),
            );
            let parsed = deeptutor_docs::pipeline::parse_document_with_config(
                &client, &cfg, filename, &bytes, max_chars,
            )
            .await
            .map_err(|e| e.to_string())?;
            let doc = parsed.document;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "title": doc.title,
                        "format": doc.format,
                        "engine": doc.engine,
                        "truncated": doc.truncated,
                        "text": doc.text,
                        "pages": doc.pages,
                        "outline": doc.outline,
                        "pdf_inspection": parsed.pdf_inspection,
                        "fallback_warning": parsed.fallback_warning,
                    }))
                    .map_err(|e| e.to_string())?
                );
            } else {
                if !doc.title.is_empty() {
                    println!("# {} ({}, engine={})\n", doc.title, doc.format, doc.engine);
                }
                if let Some(warn) = parsed.fallback_warning {
                    eprintln!("warning: {warn}");
                }
                println!("{}", doc.text);
            }
            Ok(())
        }
        Commands::DocxExport {
            input,
            output,
            title,
        } => {
            let md = fs::read_to_string(&input).map_err(|e| e.to_string())?;
            let docx = deeptutor_docs::office::markdown_to_docx_bytes(&md, title.as_deref())
                .map_err(|e| e.to_string())?;
            if let Some(parent) = output.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            fs::write(&output, &docx).map_err(|e| e.to_string())?;
            println!("Wrote {} bytes to {}", docx.len(), output.display());
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run_cli(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cli_subcommands_cleanly() {
        let cli = Cli::try_parse_from(["deeptutor", "module", "list", "--json"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::Module {
                action: ModuleAction::List { json: true }
            }
        ));

        let run = Cli::try_parse_from([
            "deeptutor",
            "run",
            "deep_solve",
            "Prove sqrt(2) is irrational",
            "--tools",
            "brainstorm,reason",
            "--language",
            "zh",
        ])
        .unwrap();
        match run.command {
            Commands::Run {
                capability,
                prompt,
                tools,
                language,
                ..
            } => {
                assert_eq!(capability, "deep_solve");
                assert_eq!(prompt, "Prove sqrt(2) is irrational");
                assert_eq!(
                    tools,
                    Some(vec!["brainstorm".to_string(), "reason".to_string()])
                );
                assert_eq!(language, "zh");
            }
            other => panic!("unexpected parsed command: {other:?}"),
        }

        let tts = Cli::try_parse_from([
            "deeptutor",
            "tts",
            "Hello DeepTutor",
            "--output",
            "out.mp3",
            "--speed",
            "1.25",
        ])
        .unwrap();
        assert!(matches!(tts.command, Commands::Tts { .. }));

        let kb = Cli::try_parse_from([
            "deeptutor",
            "kb",
            "search",
            "signals",
            "Fourier transform",
            "--provider",
            "lightrag",
            "--mode",
            "hybrid",
            "--top-k",
            "3",
            "--rerank",
            "--json",
        ])
        .unwrap();
        assert!(matches!(
            kb.command,
            Commands::Kb {
                action: KbAction::Search {
                    top_k: 3,
                    rerank: true,
                    json: true,
                    ..
                }
            }
        ));

        let partner = Cli::try_parse_from(["deeptutor", "partner", "list", "--json"]).unwrap();
        assert!(matches!(
            partner.command,
            Commands::Partner {
                action: PartnerAction::List { json: true }
            }
        ));
    }

    #[test]
    fn builds_status_and_loads_25_module_manifests() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::with_home(tmp.path());
        let statuses = load_module_statuses(&paths).unwrap();
        assert_eq!(statuses.len(), 25);
        assert!(statuses.iter().any(|m| m.id == "core" && m.enabled));

        let payload = build_status_payload(&paths);
        assert_eq!(payload["modules_total"], 25);
        assert_eq!(payload["auth_enabled"], false);
    }
}
