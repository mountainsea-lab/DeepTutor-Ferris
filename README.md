# DeepTutor (Standalone Rust Edition)

Pure-Rust backend and native CLI implementation of DeepTutor, compatible with the untouched Next.js frontend (`web/`).

## Highlights

- **Zero Python Backend Required**: `deeptutor-server` automatically runs in standalone Rust mode when no Python source tree is present (`DEEPTUTOR_STANDALONE_RUST=1` by default).
- **Documentation**:
  - Local Run Guide (Chinese): [docs/LOCAL_RUN_GUIDE.md](docs/LOCAL_RUN_GUIDE.md)
  - Remaining Online Channels / OAuth / External Engines TODOs: [docs/TODO_REMAINING_ITEMS.md](docs/TODO_REMAINING_ITEMS.md)
- **13-Crate Modular Workspace**:
  - `app/` (`deeptutor-server`): **752 / 752 OpenAPI HTTP operations (100%) + all 9 / 9 native WebSockets (`WS /ws`, `WS /ws/questions/judge`, `WS /ws/questions/mimic`, `WS /ws/questions/generate`, `WS /ws/books`, `WS /ws/knowledge-bases/{kb_name}/progress`, `WS /ws/partners/{partner_id}`, `WS /ws/partner-groups/{group_id}`, `WS /ws/mastery-paths`)**, CORS parity, and native WAF/CIDR/rate-limit `security_guard`.
  - `crates/deeptutor-config/`: Runtime home (`DEEPTUTOR_HOME`), atomic settings (`data/user/settings/*.json`), and all **25 vendored module manifests** compiled into the binary.
  - `crates/deeptutor-auth/`: HS256 JWT, bcrypt, first-admin bootstrap, cookie & Bearer extractors.
  - `crates/deeptutor-store/`: SQLite WAL session/turn/event & Question Notebook store, PocketBase client, and pure-Rust RESP2 Redis coordinator.
  - `crates/deeptutor-rag/`: Hybrid BM25+vector RRF (`M-01`), semantic/fixed CJK-safe chunking (`chunk.rs`), `petgraph` `KnowledgeGraph` (`graph.rs`), zero-API-key 3-way BM25+TF-IDF+Graph `hybrid_search` (`retrieval.rs`), dual-mode LightRAG (`M-02`), hierarchical PageIndex (`M-04`), and dual-mode Reranker.
  - `crates/deeptutor-docs/`: Native PDF (`M-05`), Office/EPUB + Markdown-to-DOCX (`M-06`), MarginNote 4 SQLite & `.marginpkg` (`M-08`), plus dual-mode GraphRAG (`M-03`) & Docling/MinerU parser (`M-07`).
  - `crates/deeptutor-partners/`: All 16 IM channel schemas (`M-09` domestic IM, `M-10` Matrix v3, `M-11` international/community IM) + YAML Partner/Soul store.
  - `crates/deeptutor-media/`: Microsoft Edge Read-Aloud WSS TTS & YouTube transcript fetcher (`M-12`).
  - `crates/deeptutor-fetch/`: Keyless DuckDuckGo HTML search & SSRF-hardened HTML-to-Markdown fetcher (`M-13`).
  - `crates/deeptutor-subagent/`: 12-backend CLI detector, VT100 terminal scrubber, and streaming-JSON runner (`M-14`).
  - `crates/deeptutor-runtime/`: Multi-provider SSE (OpenAI / Anthropic / Gemini), **19 native tools** (including dynamic `read_skill` & remote `mcp_call`), and **all 11 / 11 native capabilities** (`chat`, `ask_questions`, `deep_solve`, `deep_question`, `deep_research`, `visualize`, `mastery_path`, `audio_overview`, `immersive_reading`, `math_animator`, `video_lesson`).
  - `crates/deeptutor-core-routes/`: Complete native HTTP handler suite covering all 49 backend router modules (Workbench + Plugins Lifecycle & Pages + Skills Hub, Space MCP, Space CLI Apps, Dashboard, Task Board, Calendar + RFC 5545 ICS, Files/Library/Creations/Office PDF Preview/Render Storage, Users/Multi-User, KB 84 routes + `petgraph` Graph & 3-Way Hybrid Search, Notebooks, Question Notebook + SM-2 Practice, Memory v3 Consolidator & Snapshots, Co-Writer AI/Suggestions/Backlinks/Review/Threads, Mastery Path full CRUD/Strategies/Board, Immersive Reading 56 routes + Extensions, Book Studio 41 HTTP + WS, Video Learning 25 routes + WebVTT, Visualizers Lifecycle + ZIP Import, Voice TTS/STT, Partners Runtime 52 routes + Partner Groups 21 routes, Subagents, MarginNote 4, Settings + Live Probes).
  - `crates/deeptutor-cli/`: Native `deeptutor` CLI.

## Quick Start

### 1. Build & Test

```bash
cargo test --workspace
cargo build --release -p deeptutor-server -p deeptutor-cli
```

### 2. Run Pure-Rust Server (Port 8001)

```bash
PORT=8001 ./target/release/deeptutor-server
```

On Windows PowerShell:

```powershell
$env:PORT = "8001"
.\target\release\deeptutor-server.exe
```

Inspect runtime health & status:

- `GET http://127.0.0.1:8001/health/ready`
- `GET http://127.0.0.1:8001/_front_door/status`
- `GET http://127.0.0.1:8001/_front_door/boundaries`

### 3. Optional: Run Untouched Next.js Frontend (`web/`)

```bash
cd web
npm ci --legacy-peer-deps
npm run dev
```

### 4. Docker

```bash
docker compose up --build
```

## Optional External HTTP Services (Dual-Mode Compatibility)

Built-in Rust engines run by default. To delegate heavy parsing or graph engines to external HTTP sidecars:

| Environment Variable | Module | Behavior |
| :--- | :--- | :--- |
| `DEEPTUTOR_LIGHTRAG_URL` | `M-02` LightRAG | Routes LightRAG retrieval to an external `lightrag-server` |
| `DEEPTUTOR_GRAPHRAG_URL` | `M-03` GraphRAG | Routes GraphRAG queries to an external HTTP graph service |
| `DEEPTUTOR_DOC_PARSER_URL` | `M-07` Docling / MinerU | Routes heavy OCR/PDF layout parsing to an external HTTP parser |
| `DEEPTUTOR_MANIM_PYTHON` | `B-01` Manim | Optional external Python runtime for Manim video rendering |
