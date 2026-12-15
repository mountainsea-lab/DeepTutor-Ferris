//! Explicit architecture boundaries and dual-mode compatibility ports.
//!
//! Encodes the confirmed boundary decisions from the Rust migration blueprint:
//! - Permanent external runtimes (`B-01` ~ `B-04`): always out-of-process behind traits.
//! - Replaceable technical modules (`M-01` ~ `M-15`): currently backed by the Python
//!   fallback / capability worker and scheduled for incremental Rust replacement.
//! - Dual-mode compatible modules (`M-03` GraphRAG, `M-07` Docling/MinerU parsing):
//!   explicitly support both built-in engines and third-party external HTTP services.

use std::future::Future;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BoundaryCategory {
    PermanentExternal,
    ReplaceableBacklog,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    Permanent,
    P1,
    P2,
    P3,
    P4,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PortExecutionMode {
    /// Permanently executed as an isolated external process (e.g. Manim, Remotion, Sandbox).
    PermanentExternalProcess { env_override: &'static str },
    /// Currently delegated to the Python server / capability worker via Strangler proxy.
    PythonWorkerFallback,
    /// Dual-mode compatible: built-in engine (Python worker now, Rust later) OR external HTTP service.
    DualModeCompatible {
        active: DualModeActive,
        external_http_env: &'static str,
    },
    /// Fully replaced by a native Rust implementation.
    NativeRust,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DualModeActive {
    BuiltInFallback,
    BuiltInRust,
    ExternalHttp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundaryDescriptor {
    pub id: &'static str,
    pub name: &'static str,
    pub category: BoundaryCategory,
    pub priority: Priority,
    pub supports_external_http: bool,
    pub python_origin: &'static str,
    pub planned_rust_stack: &'static str,
    pub execution: PortExecutionMode,
}

/// Configuration for dual-mode providers (`M-03` GraphRAG and `M-07` Docling/MinerU parsing):
/// allows choosing either the built-in implementation or any compatible third-party HTTP endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "provider_mode", rename_all = "snake_case")]
pub enum DualModeProviderConfig {
    BuiltIn {
        engine: String,
    },
    ExternalHttp {
        base_url: String,
        #[serde(default)]
        api_key_env: Option<String>,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
}

/// Trait boundary for RAG pipelines (`M-01` ~ `M-04`), supporting built-in and external HTTP modes.
pub trait RagPipelinePort: Send + Sync {
    fn pipeline_id(&self) -> &str;
    fn query<'a>(
        &'a self,
        kb_name: &'a str,
        query: &'a str,
        options: Value,
    ) -> BoxFuture<'a, Result<Value, String>>;
    fn ingest<'a>(
        &'a self,
        kb_name: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, String>>;
}

/// Trait boundary for document parsing (`M-05` ~ `M-08`), supporting built-in and external HTTP modes.
pub trait DocumentParserPort: Send + Sync {
    fn engine_id(&self) -> &str;
    fn parse_bytes<'a>(
        &'a self,
        filename: &'a str,
        bytes: &'a [u8],
        options: Value,
    ) -> BoxFuture<'a, Result<Value, String>>;
}

/// Trait boundary for IM Partner channels (`M-09` ~ `M-11`).
pub trait PartnerChannelPort: Send + Sync {
    fn channel_kind(&self) -> &str;
    fn send_message<'a>(
        &'a self,
        target: &'a str,
        payload: Value,
    ) -> BoxFuture<'a, Result<Value, String>>;
}

/// Trait boundary for permanently external renderers (`B-01` Manim, `B-02` Remotion).
pub trait ExternalRendererPort: Send + Sync {
    fn renderer_id(&self) -> &str;
    fn probe_ready<'a>(&'a self) -> BoxFuture<'a, Result<bool, String>>;
    fn render<'a>(&'a self, job: Value) -> BoxFuture<'a, Result<Value, String>>;
}

fn dual_mode_active(env_key: &str, has_rust_builtin: bool) -> DualModeActive {
    if std::env::var(env_key).is_ok_and(|v| !v.trim().is_empty()) {
        DualModeActive::ExternalHttp
    } else if has_rust_builtin {
        DualModeActive::BuiltInRust
    } else {
        DualModeActive::BuiltInFallback
    }
}

/// Authoritative Phase 0 manifest of all permanent boundaries (`B-01`~`B-04`)
/// and replaceable technical modules (`M-01`~`M-15`).
pub fn boundary_registry() -> Vec<BoundaryDescriptor> {
    vec![
        // Permanent external execution boundaries
        BoundaryDescriptor {
            id: "B-01",
            name: "Manim Math Animator Renderer",
            category: BoundaryCategory::PermanentExternal,
            priority: Priority::Permanent,
            supports_external_http: false,
            python_origin: "deeptutor/agents/math_animator/",
            planned_rust_stack: "Out-of-process runner via DEEPTUTOR_MANIM_PYTHON",
            execution: PortExecutionMode::PermanentExternalProcess {
                env_override: "DEEPTUTOR_MANIM_PYTHON",
            },
        },
        BoundaryDescriptor {
            id: "B-02",
            name: "Remotion Video Lesson Renderer",
            category: BoundaryCategory::PermanentExternal,
            priority: Priority::Permanent,
            supports_external_http: false,
            python_origin: "deeptutor/agents/video_lesson/",
            planned_rust_stack: "Rust orchestration + external Node/Remotion runner",
            execution: PortExecutionMode::PermanentExternalProcess {
                env_override: "DEEPTUTOR_NODE_EXECUTABLE",
            },
        },
        BoundaryDescriptor {
            id: "B-03",
            name: "Isolated Code Execution Sandbox",
            category: BoundaryCategory::PermanentExternal,
            priority: Priority::Permanent,
            supports_external_http: true,
            python_origin: "deeptutor/services/sandbox/",
            planned_rust_stack: "Rust control plane + external container/runner process",
            execution: PortExecutionMode::PermanentExternalProcess {
                env_override: "DEEPTUTOR_SANDBOX_RUNNER_URL",
            },
        },
        BoundaryDescriptor {
            id: "B-04",
            name: "Third-Party Python Plugins & EduHub Scripts",
            category: BoundaryCategory::PermanentExternal,
            priority: Priority::Permanent,
            supports_external_http: false,
            python_origin: "plugins/, eduhub/skills/",
            planned_rust_stack: "Optional external plugin runner + MCP/WASM plugin API",
            execution: PortExecutionMode::PermanentExternalProcess {
                env_override: "DEEPTUTOR_PLUGIN_PYTHON",
            },
        },
        // Replaceable technical modules backlog (M-01 ~ M-15)
        BoundaryDescriptor {
            id: "M-01",
            name: "Hybrid BM25 + Dense Vector RRF Knowledge Base Engine",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P2,
            supports_external_http: false,
            python_origin: "deeptutor/services/rag/pipelines/llamaindex/",
            planned_rust_stack: "SQLite persistent hybrid index + Okapi BM25 + cosine vector RRF + HTTP embedder (deeptutor-rag)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-02",
            name: "LightRAG Dual-Level Graph Retrieval",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P3,
            supports_external_http: true,
            python_origin: "deeptutor/services/rag/pipelines/lightrag/",
            planned_rust_stack: "Dual-mode LIVE (deeptutor-rag::lightrag): built-in Rust entity/relation dual-level graph OR external lightrag-server HTTP",
            execution: PortExecutionMode::DualModeCompatible {
                active: dual_mode_active("DEEPTUTOR_LIGHTRAG_URL", true),
                external_http_env: "DEEPTUTOR_LIGHTRAG_URL",
            },
        },
        BoundaryDescriptor {
            id: "M-03",
            name: "GraphRAG Knowledge Graph Pipeline",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P4,
            supports_external_http: true,
            python_origin: "deeptutor/services/rag/pipelines/graphrag/",
            planned_rust_stack: "Dual-mode LIVE (deeptutor-docs::dual_mode): built-in Rust BM25+entity graph OR external GraphRAG HTTP service",
            execution: PortExecutionMode::DualModeCompatible {
                active: dual_mode_active("DEEPTUTOR_GRAPHRAG_HTTP_URL", true),
                external_http_env: "DEEPTUTOR_GRAPHRAG_HTTP_URL",
            },
        },
        BoundaryDescriptor {
            id: "M-04",
            name: "Local Rerank Inference & PageIndex",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P3,
            supports_external_http: true,
            python_origin: "deeptutor/services/rag/pipelines/llamaindex/rerank.py, pageindex/",
            planned_rust_stack: "Pure-Rust hierarchical PageIndex tree search + dual-mode HTTP/local Reranker (deeptutor-rag::{pageindex,rerank})",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-05",
            name: "PDF Text/Outline Extraction & Metadata Parser",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P1,
            supports_external_http: false,
            python_origin: "deeptutor/utils/document_extractor.py, reading/page_render.py",
            planned_rust_stack: "lopdf pure-Rust PDF text/metadata/outline extractor (deeptutor-docs::pdf)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-06",
            name: "Office & EPUB Read/Write (DOCX/XLSX/PPTX/EPUB)",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P2,
            supports_external_http: false,
            python_origin: "deeptutor/co_writer/docx_converter.py, utils/document_extractor.py",
            planned_rust_stack: "zip + quick-xml + calamine + pure-Rust DOCX generator (deeptutor-docs::office)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-07",
            name: "Deep Layout/OCR Document Parsing (Docling/MinerU/MarkItDown/LiteParse)",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P4,
            supports_external_http: true,
            python_origin: "deeptutor/services/parsing/engines/",
            planned_rust_stack: "Dual-mode LIVE (deeptutor-docs::dual_mode): built-in Rust deeptutor-docs OR external Docling/MinerU HTTP service",
            execution: PortExecutionMode::DualModeCompatible {
                active: dual_mode_active("DEEPTUTOR_PARSER_HTTP_URL", true),
                external_http_env: "DEEPTUTOR_PARSER_HTTP_URL",
            },
        },
        BoundaryDescriptor {
            id: "M-08",
            name: "MarginNote 4 Bridge, Sync Store & .marginpkg Importer",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P1,
            supports_external_http: false,
            python_origin: "deeptutor/api/routers/marginnote4.py, capabilities/marginnote4/",
            planned_rust_stack: "rusqlite + zip + SHA-256 device-token bridge & .marginpkg reader (deeptutor-docs::marginnote4)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-09",
            name: "Domestic IM Channels (Feishu/DingTalk/WeCom/QQ/Weixin)",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P3,
            supports_external_http: false,
            python_origin: "deeptutor/partners/channels/{feishu,dingtalk,wecom,qq,weixin}.py",
            planned_rust_stack: "Native Rust Feishu/DingTalk/WeCom/QQ HTTP+signing clients & Weixin QR state machine (deeptutor-partners::domestic)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-10",
            name: "Matrix Channel with E2EE",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P3,
            supports_external_http: false,
            python_origin: "deeptutor/partners/channels/matrix.py",
            planned_rust_stack: "Native Rust Matrix Client-Server v3 sync/send + HTML XSS sanitizer + E2EE sidecar hook (deeptutor-partners::matrix)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-11",
            name: "International & Community IM Channels (10 Channels)",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P2,
            supports_external_http: false,
            python_origin: "deeptutor/partners/channels/{telegram,discord,slack,zulip,...}.py",
            planned_rust_stack: "Native Rust 10-channel catalog, YAML/soul store & Telegram/Discord/Slack/Zulip/Mattermost/Webhook adapters (deeptutor-partners)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-12",
            name: "Edge TTS & YouTube Transcript Fetcher",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P1,
            supports_external_http: false,
            python_origin: "deeptutor/services/voice/adapters/edge.py, video_learning/service.py",
            planned_rust_stack: "tokio-tungstenite Edge WSS protocol + reqwest Innertube parser (deeptutor-media)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-13",
            name: "Keyless Search & Web Extraction (DDGS / WebRouter)",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P1,
            supports_external_http: false,
            python_origin: "deeptutor/services/search/providers/duckduckgo.py, fetch/providers/webrouter.py",
            planned_rust_stack: "reqwest + scraper HTML-to-Markdown + SSRF gate (deeptutor-fetch)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-14",
            name: "Subagent CLI Connectors, Streaming-JSON Runner & VT100 Scrubber",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P2,
            supports_external_http: false,
            python_origin: "deeptutor/services/subagent/, api/routers/subagents.py",
            planned_rust_stack: "Pure-Rust VT100 scrubber + tokio::process streaming-json runner + 12-backend registry (deeptutor-subagent)",
            execution: PortExecutionMode::NativeRust,
        },
        BoundaryDescriptor {
            id: "M-15",
            name: "WAF Guard Middleware, PocketBase HTTP & Redis Coordinator",
            category: BoundaryCategory::ReplaceableBacklog,
            priority: Priority::P1,
            supports_external_http: false,
            python_origin: "deeptutor/api/security_guard.py, services/pocketbase_client.py, runtime/coordination/redis.py",
            planned_rust_stack: "Native Axum WAF/CIDR/rate-limit middleware + PocketBase HTTP client w/ TTL cache + pure-Rust RESP2 Redis coordinator (deeptutor-store)",
            execution: PortExecutionMode::NativeRust,
        },
    ]
}
