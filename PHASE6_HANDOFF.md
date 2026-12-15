# DeepTutor Pure-Rust Rewrite — Phase 6 Handoff & Execution Plan

> **Last Verified State**: Phase 5E complete (`d:\opensource\DeepTutor-Rust` commit `26ae119`, **0 `.py` files**, untouched `web/`).
> - **Verified OpenAPI HTTP Coverage**: **650 / 752** (`86.4%`) in `web/contracts/schema/openapi.json` (644 active route entries in Rust routers + root/HEAD/parameterized matches).
> - **Verified WebSockets**: **9 / 9 (`100%`)** (`/ws`, `/ws/questions/{judge,mimic,generate}`, `/ws/books`, `/ws/knowledge-bases/{kb_name}/progress`, `/ws/partners/{partner_id}`, `/ws/partner-groups/{group_id}`, `/ws/mastery-paths`).
> - **Verified Capabilities**: **11 / 11 (`100%`)** (`chat`, `ask_questions`, `deep_solve`, `deep_question`, `deep_research`, `visualize`, `mastery_path`, `audio_overview`, `immersive_reading`, `math_animator`, `video_lesson`).
> - **Tests & Lint**: **115 / 115 passing** (`cargo test --workspace`), **`cargo clippy --workspace --all-targets -- -D warnings` = 0 warnings**, `git status --short web/` = 0 changes.

## Hard Constraints (Always Preserve)

1. **Zero changes to `web/`**: Never modify any file under `web/`. All Rust handlers must match exact frontend/OpenAPI contracts.
2. **Sync standalone repo after every verified phase**: Copy modified/new Rust files from `d:\opensource\DeepTutor\rust` to `d:\opensource\DeepTutor-Rust`, verify `cargo check --workspace --all-targets` and `0 .py files`, and commit on `main`.
3. **Environment**: Windows PowerShell 5.1 (no `&&`/`||` chaining; use `; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }`), Rust edition 2024 (`gen` is a reserved keyword!), `rusqlite = "0.34"`, Axum 0.8 (`matchit` forbids registering the exact same path twice OR registering a literal sibling alongside a `{*catch_all}` under the same prefix).
4. **Honest audit**: Always verify route coverage by running the PowerShell diff against `web/contracts/schema/openapi.json`.

---

## User-Confirmed Execution Order: 1 → 2 → 3

### Step 1 — Phase 6A: Close All 102 Remaining OpenAPI HTTP Operations (650 → 752 / 752 = 100%)

Target: Zero `MISSING` operations when diffing `web/contracts/schema/openapi.json` against Rust routers (also ensure trailing-slash aliases `/files/library/`, `HEAD` entries, and parameterized pipeline routes reconcile cleanly in the audit).

#### Group 6A-1: Settings Draft / Profile / Presets / Apply / Connectivity Tests / Voice / Document Parsing & MinerU / Provider OAuth (~52 operations)
- **Settings Core & Draft/Apply**:
  - `GET /api/settings`
  - `GET /api/settings/draft`, `PUT /api/settings/draft`, `DELETE /api/settings/draft`
  - `GET /api/settings/profile`, `POST /api/settings/profile/diff`
  - `GET /api/settings/presets`, `POST /api/settings/presets/{preset_id}/draft`
  - `POST /api/settings/apply`, `POST /api/settings/apply/provider`, `POST /api/settings/apply/registry`, `POST /api/settings/apply/service`
  - `POST /api/settings/model-capabilities`
  - `POST /api/settings/services/{service}/preview`
  - `POST /api/settings/tests/{service}/start`, `GET /api/settings/tests/{service}/{run_id}/events` (SSE), `POST /api/settings/tests/{service}/{run_id}/cancel`
  - `POST /api/settings/voice/voices`, `POST /api/settings/voice/preview`
  - `POST /api/settings/mcp/test`
- **Document Parsing & MinerU (`M-07` Dual-Mode Settings)**:
  - `GET /api/settings/document-parsing`, `PUT /api/settings/document-parsing`
  - `POST /api/settings/document-parsing/install`, `/test`, `/docling/test`, `/tika/test`, `/models/download`, `/job/cancel`, `GET /api/settings/document-parsing/job/status`
  - `GET /api/settings/mineru`, `PUT /api/settings/mineru`, `POST /api/settings/mineru/test`, `/models/download`, `/models/download/cancel`, `GET /api/settings/mineru/models/download/status`
- **Provider OAuth Device Flows (OpenAI Codex / GitHub Copilot / CodeBuddy)**:
  - `GET /api/auth/openai-codex/callback`
  - `GET /api/settings/providers/openai-codex/oauth/status`, `POST .../oauth/{start,complete,cancel,logout}`, `POST .../models/{refresh,reasoning-effort}`
  - `GET /api/settings/providers/github-copilot/auth/status`, `POST .../auth/{start,cancel,logout}`
  - `GET /api/settings/providers/codebuddy/auth/status`, `POST .../auth/{start,cancel,logout}`

#### Group 6A-2: Workspace Data Migration / Export / Recovery & Registrations (10 operations)
- `GET /api/settings/workspace/data/discover`
- `POST /api/settings/workspace/data/preview`
- `POST /api/settings/workspace/data/export`, `GET /api/settings/workspace/data/exports/{operation_id}`
- `POST /api/settings/workspace/data/migrate`
- `GET /api/settings/workspace/data/operations`, `POST /api/settings/workspace/data/operations/{operation_id}/recover`
- `POST /api/settings/workspace/knowledge-bases/preview-move`, `POST /api/settings/workspace/knowledge-bases/move`
- `GET /api/settings/workspace/registrations/system-snapshot`, `POST /api/settings/workspace/registrations/system-snapshot`, `POST /api/settings/workspace/registrations/migrate-root`, `POST /api/settings/workspace/registrations/{workspace_id}/migrate`

#### Group 6A-3: Auth Device Credentials, Session Handoff & Bulk User Import (8 operations)
- `GET /api/auth/devices`, `POST /api/auth/devices`, `DELETE /api/auth/devices/{device_credential_id}`
- `POST /api/auth/device/heartbeat`, `POST /api/auth/device-login`
- `POST /api/auth/session-handoff`, `POST /api/auth/session-handoff/complete`, `POST /api/auth/session-handoff/exchange`
- `POST /api/auth/users/import`

#### Group 6A-4: Multi-User Guardian & Learner Management (7 operations)
- `GET /api/multi-user/learners/{learner_user_id}/guardian-report`
- `GET /api/multi-user/learners/{learner_user_id}/materials`, `PUT /api/multi-user/learners/{learner_user_id}/materials`
- `GET /api/multi-user/learners/{learner_user_id}/restrictions`, `PUT /api/multi-user/learners/{learner_user_id}/restrictions`
- `POST /api/multi-user/learners/{learner_user_id}/credentials/reset`
- `POST /api/multi-user/admin/skills/install`

#### Group 6A-5: Remaining Business Tail Endpoints (25 operations)
- **Sessions (5)**: `GET /api/sessions/{session_id}/ask-hint`, `GET /api/sessions/{session_id}/threads`, `POST /api/sessions/{session_id}/migrate-watching`, `POST /api/sessions/{session_id}/quiz-results`, `POST /api/sessions/submission-replacement`
- **Mastery Path (3)**: `POST /api/mastery-paths/progress/{book_id}/{generate-from-notebook,generate-from-reading,import-from-book}`
- **Subagents (3)**: `GET /api/subagents/backends/options`, `POST /api/subagents/backends/{kind}/sync`, `POST /api/subagents/connections/{name}/message`
- **Dashboard (2)**: `GET /api/dashboard/{entry_id}`, `GET /api/dashboard/learning-library/{kind}`
- **Notebooks (1)**: `POST /api/notebooks/actions/add-record-with-summary`
- **Calendar (1)**: `DELETE /api/calendar/automations/{job_id}`
- **System (2)**: `GET /api/system/runtime`, `POST /api/system/update`
- **Plugins Managed Route Dispatch (5)**: `GET/POST/PUT/PATCH/DELETE /api/plugins/{plugin_id}/{*plugin_path}` (NOTE: avoid `matchit` catch-all conflict with literal `/api/plugins/{plugin_id}/{info,approve,enable,disable,install,rollback,installation,pages/*}` by dispatching inside a single `/{plugin_id}/{*rest}` handler or inspecting exact Axum routing!)
- **Library Trailing Slash Alias (2)**: `/files/library/` (GET, POST)

**Verification for Phase 6A**: Re-run OpenAPI diff script -> **752 / 752 (`100%`)**, `cargo clippy --workspace --all-targets -- -D warnings` (0 warnings), `cargo test --workspace` (all green), sync & commit to `d:\opensource\DeepTutor-Rust`.

---

### Step 2 — Phase 6B: Runtime Depth Parity (Daemons + Full LLM Toolset)

1. **Partners Real Background IM Supervisor (`deeptutor-partners` + `deeptutor-server`)**:
   - In-process Tokio task supervisor (`PartnerSupervisor` held in `AppState`): `POST /api/partners/{id}/start` spawns real background Tokio tasks per enabled channel (`telegram` long-polling `getUpdates`, `matrix` `/sync` loop, `webhook` inbound dispatch route `/api/partners/{id}/webhook/{channel}`, plus DingTalk/Feishu/WeCom/Slack HMAC-verified inbound webhook intake), routes incoming IM messages through `run_partner_reply` (LLM + `SOUL.md`), sends replies via channel clients, and cleanly cancels via `CancellationToken` on `POST /stop` or server shutdown.
2. **Complete Native LLM Toolset (`deeptutor-runtime/src/tools.rs` & `llm_config.rs`)**:
   - Add remaining user-toggleable & workspace tools to `NativeToolRegistry`:
     - `zotero_search` (Zotero Web API v3 search using configured key/library in `integrations.json`)
     - `geogebra_analysis` (LLM-backed geometry/algebra to GeoGebra command translator)
     - `imagegen` (OpenAI-compatible `/images/generations` client saving to `/files/outputs/images/`)
     - `videogen` (OpenAI-compatible / configurable video generation endpoint)
     - `exec` (sandboxed, timeout-bounded, admin/policy-gated shell/script runner)
     - Dynamic `read_skill` loader (reads `<skills_dir>/<name>/SKILL.md`) & remote Streamable-HTTP MCP tool caller (`tools/list` + `tools/call` from `mcp.json` / `space_mcp.json`), and admit `payload.skills` / `payload.mcp` natively in `llm_config.rs`!
3. **Upgrade Memory Consolidator & Co-Writer ReAct**:
   - Allow `POST /api/memory/runs/start` (`update`/`audit`/`dedup`/`merge`) to invoke active LLM for structured ops proposals when configured (keeping deterministic offline fallback when no LLM is configured).
4. **Tests & Sync**: Add integration tests for `PartnerSupervisor` (mock Telegram/Webhook inbound -> outbound reply), new tools (`zotero_search`, `imagegen`, `read_skill`, remote MCP mock server), clippy 0 warnings, sync & commit to `d:\opensource\DeepTutor-Rust`.

---

### Step 3 — Phase 6C: Real Release Build & Live Frontend (`web/`) E2E Smoke Verification

1. Build release binaries in `d:\opensource\DeepTutor-Rust`: `cargo build --release -p deeptutor-server -p deeptutor-cli`.
2. Start `deeptutor-server.exe` on port `8001` (standalone Rust mode, zero Python) and Next.js `web/` dev server (`npm run dev` on port `3782` / `3000`).
3. Use the `browser` subagent to open the live Next.js UI and smoke-test major surfaces (Home/Dashboard, Chat, Knowledge Bases + Graph, Co-Writer, Mastery Path, Immersive Reading, Book Studio, Question Bank/Practice, Memory, Partners/Groups, Calendar/Task Board, Settings/Plugins/Skills/MCP) — verify zero `501` / `500` network errors in DevTools and fix any contract discrepancy discovered in real browser testing!
4. Final commit to `d:\opensource\DeepTutor-Rust` + `docker compose` verification.
