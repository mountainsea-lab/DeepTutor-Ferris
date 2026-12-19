# 01｜Python 与 Rust 版本功能全景对齐报告

本报告以原版 Python 仓库 **`d:\opensource\DeepTutor`**（25 个模块、56 个 FastAPI Router、756 个 HTTP/WebSocket 端点、63 个 Next.js 页面）为基准，逐域核验 **`d:\opensource\DeepTutor-Rust`** 的实现状态与本次前后端实测结果。

**图例说明：**
- `✅ 完全对齐`：后端接口、业务逻辑与前端交互实测全部通过，与 Python 版能力一致；
- `🚀 Rust 增强`：在对齐原版基础上具备纯 Rust 架构或新增能力优势；
- `⚠️ 存在交互 Bug`：功能已实现，但本次前后端实测发现具体 Bug（已登记至 [02-全量交互测试Bug记录.md](./02-全量交互测试Bug记录.md)）；
- `🟡 部分对齐`：配置/框架/基础路由已到位，但深层外部协议或本地渲染依赖尚未完全闭环（详见 [03-Python与Rust功能缺失与深度差异清单.md](./03-Python与Rust功能缺失与深度差异清单.md)）；
- `❌ 缺失`：Python 版存在但 Rust 版尚未迁移。

---

## 一、全功能模块对齐总表（对标 Python 25 模块 + 63 前端页面）

| 业务域 | 对应前端页面 | 对齐状态 | 后端/前端实测结果 | 备注与差异 |
| :--- | :--- | :---: | :--- | :--- |
| **1. 核心对话 & 统一 WS** | `/chat`, `/chat/[sessionId]` | ✅ 完全对齐 | `/ws` 握手 `101`；模型选择、资源/知识库挂载、会话管理均 `200` 正常 | 已实测真实流式 LLM 对话（`gpt-5.6-sol`） |
| **2. 知识库 & 文档解析** | `/knowledge-bases`, `/knowledge-bases/[kbName]` | 🚀 Rust 增强 | 创建弹窗、Preflight、40.3 MB 教材解析（`227,024` 字 / `365 chunks`）、`来源图像覆盖情况`、`索引恢复详情`、`重建索引`、`设置` 与 `/settings/knowledge` 全部 PASS | 升级纯 Rust `pdf_oxide` + 多引擎（MinerU/Docling/VLM/Xberg/Tika）+ 公式感知分块；`BUG-07` 已修复复测通过 |
| **3. 知识图谱 & 混合检索** | `/knowledge-bases/[kbName]` + API/CLI | 🚀 Rust 增强 | 实测 `英语教材` 真调 LLM 构建 `llm_petgraph`：**543 实体 / 485 关系 / 108 社区**；`graph` / `graph/search` / `chunks` / `hybrid-search` 全通过 | 新增纯 Rust `petgraph` + 跨语种合并 + 社区检测 + `EdgeQuake` 接入（超越原版） |
| **4. 引导式学习（Mastery）** | `/learning`, `/learning/mastery`, `/learning/new` | ✅ 完全对齐 | 页面、主题索引、`/ws/mastery-paths` 握手 `101` 全部 PASS | 零 4xx/5xx，零控制台报错 |
| **5. 书籍生成与阅读（Books）** | `/learning/books`, `/learning/books/[bookId]` | ✅ 完全对齐 | `/api/books/*` 与 `/ws/books`（`101`）、前端页面全部 PASS | — |
| **6. 沉浸式阅读（Reading）** | `/learning/reading`, `/learning/reading/*` | ✅ 完全对齐 | 资料库、工作区 CRUD、扩展插件与前端渲染全部 PASS | — |
| **7. 视频学习（Watching）** | `/learning/watching`, `/settings/video-learning` | ✅ 完全对齐 | 页面与设置页均 `200` PASS；YouTube 字幕提取已原生实现 | Invidious 账号 OAuth 仅基础配置 |
| **8. 题库与专项练习（Practice / Questions）** | `/learning/practice`, `/space/questions` | ✅ 完全对齐 | `今日复习`、`/ws/questions/{generate,mimic,judge}` 全部 `101` PASS | — |
| **9. AI 辅助写作（Co-Writer）** | `/co-writer`, `/co-writer/[docId]` | ✅ 完全对齐 | 实测新建页面 → 编辑自动保存 → 删除页面全链路 `200` PASS；支持原生 `.docx` 导出 | — |
| **10. 收藏夹与笔记本（Notebooks）** | `/notebooks`, `/notebooks/[notebookId]` | ✅ 完全对齐 | 实测创建 → 详情编辑 → 删除全链路 `200` PASS | — |
| **11. 持久化记忆（L1 / L2 / L3 & 图谱）** | `/memory`, `/memory/l1`, `/memory/l2`, `/memory/l3`, `/memory/graph`, `/settings/memory` | ✅ 完全对齐 | `/memory`、`/memory/l1`、`/memory/l2`、`/memory/l3`、`/memory/graph`、`/settings/memory` 全部 PASS | `BUG-03`（`MemorySettingsDTO` 嵌套预算结构）已修复并通过浏览器复测 |
| **12. 学科导师与群组（Partners）** | `/partners`, `/partners/new`, `/partners/groups/new` | 🟡 部分对齐 | `/partners`、`/partners/new`（第 1/2 步灵魂选择）、`/partners/groups/new`、`/ws/partners/*`、`/ws/partner-groups/*` 全部 PASS | `BUG-02`（`soul-sources`）已修复复测通过；Telegram/Matrix/Webhook 已闭环，其余 IM 通道缺长连接与加解密 |
| **13. 日历与任务看板（Calendar / Kanban）** | `/calendar`, `/kanban` | ✅ 完全对齐 | 页面交互、日历 CRUD、SSE（`/api/calendar/stream`、`/api/task-board/events` `200 text/event-stream`）全部 PASS | 看板卡片采用 `PATCH archived` 归档（与 Python 路由一致） |
| **14. 空间扩展（Space）** | `/space`, `/space/chat-history`, `/space/journal`, `/space/skills`, `/space/mcp`, `/space/personas`, `/space/cli-apps` | ✅ 完全对齐 | 8 个空间页面全部 `200` PASS，零报错 | 外部 MCP Server 与 CLI App 已支持配置与工具调用 |
| **15. 子智能体与聊天导入（Subagents / Imports）** | `/agents`, `/settings/agent-claude-code` | ✅ 完全对齐 | `/agents`（`/api/imports/chat-history` `200`）与 `/settings/agent-claude-code`（模型下拉完整、0 React 警告）全部 PASS | `BUG-01`（`GROUP BY s.id`）与 `BUG-08`（`SubagentModelOption`）已修复复测通过 |
| **16. 系统设置中心（26 个子页）** | `/settings/*`（26 个子页） | ✅ 完全对齐 | **26 / 26 全部设置子页完全 PASS（0 报错、0 崩溃、0 警告）** | `BUG-03` ~ `BUG-08` 已全部修复并通过浏览器复测 |
| **17. 认证、多用户、工作区与个人化** | `/login`, `/register`, `/admin/users`, `/profile`, `/personalization`, `/whisper` | ✅ 完全对齐 | `/personalization`、`/profile`、`/whisper` 实测 PASS；Auth/多用户/监护人/工作区集成测试全通过 | 3 家 Provider OAuth（Codex/Copilot/CodeBuddy）尚未接入真实上游令牌交换 |
| **18. 语音与多媒体渲染** | `/settings/voice`, `math_animator`, `video_lesson`, `audio_overview` | 🟡 部分对齐 | Edge TTS / Whisper STT / 编排与 WS 推流已实现 | `math_animator` 本地 Manim/LaTeX 渲染与 `video_lesson` Remotion 联调依赖宿主机外部工具 |
| **19. 原生 CLI 工具** | `deeptutor-cli` vs `deeptutor_cli` | 🟡 部分对齐 + 🚀 架构增强 | 6 项 CLI 命令全部 `rc=0` 通过，且**免启动后端直连本地库** | Rust 有 13 组顶层命令，Python 有 17 组（缺 `doctor / init / config / provider / workspace / book / notebook / plugin / skill` 等） |
| **20. Electron 桌面端打包** | `apps/desktop/` | ❌ 缺失 | 仅 Python 仓库存在 `apps/desktop/` | Rust 仓库尚未迁移打包壳与自动更新发布流水线 |

---

## 二、路由、WebSocket、工具与能力量化对齐明细

### 1. HTTP & WebSocket 路由覆盖
- **Python 挂载总数**：`756`（来自 `deeptutor/modules/manifests/*.json` + `router_index.json` + `main.py`）
- **Rust 路由覆盖**：**`756 / 756`（100%）**，外加 **`20` 个 Rust 专属增强路由**（知识图谱 `graph / graph/search / graph/path / graph/neighbors`、分块检查 `chunks`、三路混合检索 `hybrid-search`、EdgeQuake 探活与连接、诊断状态 `_front_door/status` 等）。
- **实时无参 GET 探活（161 个）**：**150 个 HTTP 2xx** + 11 个预期 4xx + **0 个 501** + **0 个 500**（`BUG-01` 修复后复测通过）。
- **WebSocket 实时握手（9 / 9 全部 `101 Switching Protocols`）**：
  - `/ws`（统一对话流）
  - `/ws/questions/generate`、`/ws/questions/mimic`、`/ws/questions/judge`
  - `/ws/knowledge-bases/{kb_name}/progress`
  - `/ws/books`
  - `/ws/mastery-paths`
  - `/ws/partners/{partner_id}`、`/ws/partner-groups/{group_id}`

### 2. Agent 工具对齐（Rust 19 个原生工具）
Rust `crates/deeptutor-runtime/src/tools.rs` 已原生实现 19 个工具：
`ask_user`、`brainstorm`、`exec`、`geogebra_analysis`、`imagegen`、`mcp_call`、`paper_search`、`rag`、`read_memory`、`read_skill`、`reason`、`solve_finish_step`、`solve_plan`、`solve_replan`、`videogen`、`web_fetch`、`web_search`、`write_memory`、`zotero_search`。

### 3. 真实教材端到端实测数据（`英语教材`）
- 原始文件：`【1】人教版·高中英语必修+第一册.pdf`（40.3 MB，138 页，PDF 1.6 嵌套 Form XObject）
- 文档解析：`deeptutor-docs/pdf_oxide` 离线完整提取 **`227,024` 字符**（0 截断）
- 分块与索引：`365` 个公式/段落感知分块入库 SQLite
- 知识图谱：`llm_petgraph` 实测提取 **`543` 实体、`485` 关系、`108` 社区**
- 检索验证：`graph/search`（命中 9 实体）、`hybrid-search`（三路混合检索命中 3 块）、`search`（混合检索命中 3 块）、前端 `来源图像覆盖情况` 与 `索引恢复详情` 均正常渲染。
