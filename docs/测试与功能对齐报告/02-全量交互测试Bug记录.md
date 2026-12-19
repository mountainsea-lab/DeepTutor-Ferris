# 02｜前后端全量交互测试 Bug 记录（全部已修复并复测闭环）

本清单记录 **2026-12-18** 全量实测（161 个后端接口 + 9 个 WS + 57 个浏览器前端页面交互）中真实复现的全部 **8 个 Bug**（按严重级别 `P0 → P1 → P2` 排序）。

> **修复与复测状态（2026-12-19 更新）**：**全部 8 个 Bug（`BUG-01` ~ `BUG-08`）均已在 Rust 后端完成修复（零修改 `web/`）**，并通过：
> 1. `cargo fmt --all` + `cargo clippy --workspace --all-targets -- -D warnings`（全工作区 0 warning）；
> 2. `cargo test --workspace`（全 12 个 crate 单元测试 + 新增 `BUG-01` SQLite 回归测试 + 55/55 集成测试全部通过）；
> 3. **后端 8/8 接口实测通过** + **浏览器 10/10 原故障/异常页面实测全部 PASS（0 报错、0 崩溃、0 HTTP ≥ 400、0 React 警告）**。

---

## 严重级别与闭环状态汇总

| 级别 | 数量 | Bug 编号 | 影响范围 | 状态 |
| :--- | :---: | :--- | :--- | :---: |
| **P0（核心流程阻断 / 500 崩溃）** | 3 | `BUG-01`, `BUG-02`, `BUG-03` | `/agents` 报 500；`/partners/new` 无法创建新导师；`/memory/l2`、`/memory/l3`、`/settings/memory` 三页崩溃 | ✅ 全部已修复并复测通过 |
| **P1（设置功能不可用 / 页面崩溃）** | 3 | `BUG-04`, `BUG-05`, `BUG-06` | `/settings/data-migration` 崩溃；`/settings/status` 崩溃；`/settings/capabilities` 数据格式报错无法配置 | ✅ 全部已修复并复测通过 |
| **P2（UI 显示异常 / 控制台警告）** | 2 | `BUG-07`, `BUG-08` | `/settings/knowledge` 徽标矛盾；`/settings/agent-claude-code` 模型下拉空白 + React key 警告 | ✅ 全部已修复并复测通过 |

---

## P0 级 Bug（阻断性问题）

### BUG-01：`GET /api/imports/chat-history` 在无导入记录时触发 SQLite HTTP 500 崩溃
- **受影响页面 / 接口**：`/agents` → `GET /api/imports/chat-history?limit=200&offset=0`
- **复现步骤**：
  1. 在未导入外部历史对话的环境中打开 `http://127.0.0.1:3000/agents`（或直接请求 `GET /api/imports/chat-history`）。
- **实测现象**：
  - 后端返回 `HTTP 500 Internal Server Error`：
    ```json
    {"detail":"SQLite error: Invalid column type Null at index: 0, name: id"}
    ```
  - 前端控制台抛出 `Uncaught (in promise) Error: Request failed: 500` 并弹出 Next.js `1 Issue` 错误角标。
- **源码定位**：
  - [sqlite.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-store/src/sqlite.rs#L1331-L1348)（`list_imported_sessions`）
  - [imports.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/imports.rs#L236-L260)
- **根因分析**：`SESSION_SUMMARY_SELECT`（[sqlite.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-store/src/sqlite.rs#L108-L117)）包含聚合函数 `COUNT(CASE WHEN m.role != 'system' THEN 1 END)`，但 `list_imported_sessions` 的 SQL 漏写了 `GROUP BY s.id`。当表内没有 `imported_%` 记录时，SQLite 聚合成 1 行全 `NULL` 结果导致 `row_to_session_summary` 解码 `id` 崩溃（且有多条导入记录时也会错误折叠成 1 条）。
- **修复建议**：在 `list_imported_sessions` SQL 的 `WHERE` 与 `ORDER BY` 之间补上 `GROUP BY s.id`。

---

### BUG-02：创建伙伴向导 `/partners/new` 第 2 步（灵魂选择）白屏崩溃
- **受影响页面 / 接口**：`/partners/new` → `GET /api/partners/soul-sources`
- **复现步骤**：
  1. 打开 `/partners/new`，填写任意伙伴名称，点击 **「继续」** 进入第 2 步「灵魂」。
- **实测现象**：
  - 页面直接崩溃显示 `"This page couldn't load"`；
  - 报错：`Runtime TypeError: Cannot read properties of undefined (reading 'length')` at `web/components/partners/SoulPicker.tsx:183:39`（`sources && sources.library.length === 0`）。
- **源码定位**：
  - [partners_runtime_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/partners_runtime_routes.rs#L444)（`partner_soul_sources_handler`）
- **实际返回 vs 期望结构**：
  - **Rust 当前返回**：`{"sources": [{"id": "socratic-tutor", "name": "...", "source": "library"}, ...]}`
  - **前端/Python 期望**（`SoulPicker.tsx:75`）：`{"library": [...], "personas": [...]}`（同时可保留 `sources` 兼容）。
- **修复建议**：在 `partner_soul_sources_handler` 中按来源分组返回 `library`（共享灵魂库）与 `personas`（用户人格列表）两个数组字段。

---

### BUG-03：`GET /api/memory/settings` 结构不匹配导致记忆 L2 / L3 与记忆设置共 3 个页面全部崩溃
- **受影响页面 / 接口**：`/memory/l2`、`/memory/l3`、`/settings/memory` → `GET /api/memory/settings`
- **复现步骤**：
  1. 访问 `/memory/l2`、`/memory/l3` 或 `/settings/memory` 任意一页。
- **实测现象**：
  - 3 个页面全部崩溃显示 `"This page couldn't load"`；
  - 报错：`Runtime TypeError: Cannot read properties of undefined (reading 'l2_budget')` at `web/features/settings/sections/MemorySettingsSection.tsx:142:34`（访问 `settings.update.l2_budget`）。
- **源码定位**：
  - [cowriter_memory_adv_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/cowriter_memory_adv_routes.rs#L2379)（`memory_get_settings_handler` 与对应 `PUT` handler）
- **实际返回 vs 期望结构**：
  - **Rust 当前返回**（扁平结构）：
    ```json
    {"auto_consolidate":false,"auto_interval_hours":24,"dedup_iterations":2,"default_budget":20,"enabled":true,"inject_l3_preferences":true,"inject_l3_profile":true,"inject_l3_recent":true}
    ```
  - **前端/Python 期望**（`MemorySettingsSection.tsx:16-18` `MemorySettingsDTO`）：
    ```json
    {
      "update": { "l2_budget": 20, "l3_budget": 20 },
      "audit": { "l2_budget": 20, "l3_budget": 20 }
    }
    ```
    （需同步检查 `PUT /api/memory/settings` 支持接收并持久化 `update` / `audit` 嵌套字段）。
- **修复建议**：对齐 Python 版 `MemorySettingsDTO` 嵌套结构，保留旧扁平字段向下兼容，并同步兼容 `PUT` 写入。

---

## P1 级 Bug（设置子页崩溃或不可用）

### BUG-04：`/settings/data-migration` 数据迁移页面白屏崩溃
- **受影响页面 / 接口**：`/settings/data-migration` → `GET /api/settings/workspace/data/discover`
- **复现步骤**：打开 `/settings/data-migration`。
- **实测现象**：
  - 页面崩溃显示 `"This page couldn't load"`；
  - 报错：`Runtime TypeError: Cannot read properties of undefined (reading 'length')` at `web/features/settings/sections/DataMigrationSettingsSection.tsx:281:21`（`discovery?.historical.length`）。
- **源码定位**：
  - [workspace_auth_multiuser_tail_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/workspace_auth_multiuser_tail_routes.rs#L262)（`workspace_data_discover_handler`）
- **实际返回 vs 期望结构**：
  - **Rust 当前返回**：`{"discovered_at": "...", "features": [...]}`（缺少 `historical` 与 `session_backend`）
  - **前端/Python 期望**（`DataMigrationSettingsSection.tsx:19`）：`{"features": [...], "historical": [], "session_backend": "sqlite"}`。
- **修复建议**：在 `workspace_data_discover_handler` 返回体中补充 `historical` 数组（扫描历史目录或空数组 `[]`）及 `session_backend: "sqlite"`。

---

### BUG-05：`/settings/status` 系统状态页白屏崩溃
- **受影响页面 / 接口**：`/settings/status` → `GET /api/settings/readiness`
- **复现步骤**：打开 `/settings/status`。
- **实测现象**：
  - 页面崩溃显示 `"This page couldn't load"`；
  - 报错：`Uncaught TypeError: Cannot read properties of undefined (reading 'enabled_verified')`（参见 `web/lib/settings-readiness.ts`）。
- **源码定位**：
  - [workspace_system_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/workspace_system_routes.rs#L1911)（`settings_readiness_handler`）
- **实际返回 vs 期望结构**：
  - **Rust 当前返回**：`{"capabilities": {...}, "ready": true, "services": {...}}`
  - **前端/Python 期望**（`web/lib/settings-readiness.ts`）：包含 `counts`（含 `enabled_verified` 等计数）与 `rows`（每个服务/能力的 `state`、`enabled`、`configured`、`verified` 明细数组）。
- **修复建议**：参照 Python 版 `/api/settings/readiness` 与 `web/lib/settings-readiness.ts` 补齐 `counts` 和 `rows` 字段（可保留原有 `ready / capabilities / services` 字段兼容）。

---

### BUG-06：`/settings/capabilities` 能力设置页报错无法编辑
- **受影响页面 / 接口**：`/settings/capabilities` → `GET /api/capabilities/settings`
- **复现步骤**：打开 `/settings/capabilities`。
- **实测现象**：
  - 页面渲染红色错误横幅：**`后端为 /api/capabilities/settings 返回了意外的数据格式`**，无法查看或修改各能力参数。
- **源码定位**：
  - [workspace_system_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/workspace_system_routes.rs#L628-L650)（`capabilities_settings` 默认值与读写逻辑）
- **实际返回 vs 期望结构**：
  - **Rust 当前返回**：`"chat": {"max_tokens": 8192, "temperature": 0.7}`
  - **前端严格校验**（`web/features/settings/sections/CapabilitiesSettingsSection.tsx:72-91` `isValidCapabilitiesDTO`）：要求 `chat` 必须包含数值 `max_rounds` 与对象 `stage_budgets: { exploring, responding }`，否则直接判定为意外格式。
- **修复建议**：为 `chat` 补齐 `max_rounds`（默认如 `10`）和 `stage_budgets: { "exploring": 4096, "responding": 4096 }`，并在读取旧配置时自动补全缺省字段。

---

## P2 级 Bug（UI 展示缺陷与控制台警告）

### BUG-07：`/settings/knowledge` 文档解析页 `Rust Built-in Parser` 同时显示「已激活」与「未安装」
- **受影响页面 / 接口**：`/settings/knowledge` → `GET /api/settings/document-parsing`
- **复现步骤**：打开 `/settings/knowledge`，查看文档解析引擎列表。
- **实测现象**：`"Rust Built-in Parser"` 卡片标题旁同时出现 `已激活` 和 `未安装` 两个互相矛盾的徽标。
- **源码定位**：
  - [settings_advanced_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/settings_advanced_routes.rs#L2696-L2702)（`document_parsing_public_payload`）
- **根因分析**：前端 `DocumentParsingSettingsSection.tsx:188` 通过 `!engine.available` 判断是否显示 `Not installed`（未安装），但 Rust 后端在 `available_engines` 每项中输出的是 `"installed": true` 而未输出 `"available": true`。
- **修复建议**：在 `available_engines` 的每一项中补齐 `"available": true`（对需外部配置的引擎按实际可用状态或 `true` 返回，内置 `rust_builtin` 恒为 `true`）。

---

### BUG-08：`/settings/agent-claude-code` 模型下拉菜单选项空白且报 React `key` 警告
- **受影响页面 / 接口**：`/settings/agent-claude-code` → `GET /api/subagents/backends/options`
- **复现步骤**：打开 `/settings/agent-claude-code`，查看「模型」下拉框及浏览器控制台。
- **实测现象**：
  - 控制台输出 React 警告：`Each child in a list should have a unique "key" prop`（位于 `SubagentSettingsEditor` 的 `<select>`）；
  - `<option>` 下拉选项文本全部为空白。
- **源码定位**：
  - [business_tail_routes.rs](file:///d:/opensource/DeepTutor-Rust/crates/deeptutor-core-routes/src/business_tail_routes.rs#L685-L715)
- **实际返回 vs 期望结构**：
  - **Rust 当前返回**：`"models": ["claude-sonnet-4-5", "claude-opus-4-1", "claude-haiku-4-5"]`（纯字符串数组）
  - **前端期望**：对象数组（如 `[{"id": "claude-sonnet-4-5", "label": "Claude Sonnet 4.5"}, ...]`，需对照 `web/components/settings/SubagentSettingsEditor.tsx` 的精确属性名返回）。
- **修复建议**：将各 backend 的 `models` 从纯字符串数组改为前端 `SubagentSettingsEditor` 期望的对象结构。
