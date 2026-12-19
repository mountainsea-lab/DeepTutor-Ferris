# 03｜Python 与 Rust 功能缺失与深度差异清单

除了 [02-全量交互测试Bug记录.md](./02-全量交互测试Bug记录.md) 中可快速修复的 8 个前后端交互 Bug 之外，本清单对照 Python 原版仓库 **`d:\opensource\DeepTutor`**，系统梳理**路由之外的真实深度能力缺口**以及 **Rust 版已实现但 Python 版未具备的增强能力**，便于你审查后决定后续研发排期。

---

## 一、P0 级功能缺口（生产级外部通道与认证）

### 1. 国内与国际 IM 伙伴通道（`deeptutor/partners/channels/` vs `crates/deeptutor-partners`）
Python 原版拥有 **15 个 IM 通道**，Rust 版当前真实闭环状态如下：

| 通道类别 | 通道名称 | Rust 当前真实状态 | 缺失内容（对齐 Python 所需工作） |
| :--- | :--- | :--- | :--- |
| **已闭环** | Telegram、Matrix、Generic Webhook | ✅ 后台 `PartnerSupervisor` 收发闭环 | Matrix 暂不含 E2EE（Olm/Megolm） |
| **半闭环（国内）** | 飞书（Feishu/Lark）、企业微信（WeCom）、钉钉（DingTalk）、QQ Bot | 🟡 已有基础 HTTP 发送/验签方法，但未自动回发或缺长连接 | 1) 飞书：AES-256-CBC 加密回调解密、自动回发、长连接 WS 模式<br/>2) 企微：`GET` 回调验证、XML + AES-256-CBC 加解密、自动回发<br/>3) 钉钉：`sessionWebhook` 自动回发、Stream Mode 长连接<br/>4) QQ Bot：Ed25519 回调验签或 OpenAPI v2 WS Gateway |
| **配置态（国际/社区）** | Slack、Discord、Zulip、Mattermost、MS Teams、Email（IMAP/SMTP）、IRC、WhatsApp、个人微信（Weixin QR / NapCat / MoChat） | 🟡 配置 Schema 与部分 REST 接口已就绪，未接入常驻收发循环 | 缺 Slack Socket Mode 与自动回发、Discord Gateway v10 WSS、IMAP/SMTP 收发循环、IRC TLS、微信协议 Bridge 真实对接 |

### 2. 三家 Provider OAuth 真实上游认证流
- **涉及位置**：`crates/deeptutor-core-routes/src/settings_advanced_routes.rs`（对比 Python `deeptutor/services/codex_auth/`、`codebuddy_auth.py` 等）
- **缺口详情**：
  - **OpenAI Codex OAuth**：当前未执行真实 PKCE 换票（`POST https://auth.openai.com/oauth/token`）及远程账号模型列表拉取，未注入 `deeptutor-runtime` Bearer Token 自动刷新；
  - **GitHub Copilot Device Flow**：当前返回本地生成的占位设备码，未调用 `https://github.com/login/device/code` 换取真实 GitHub & Copilot Session Token；
  - **CodeBuddy Device Flow**：未对接真实腾讯云 CodeBuddy 设备授权与换票端点。

---

## 二、P1 级功能缺口（CLI 完整性、渲染器与部分细分能力）

### 3. CLI 子命令对比与缺口（Python `deeptutor_cli` 17 组 vs Rust `deeptutor-cli` 13 组）
Python 版 CLI 与 Rust 版 CLI 对照如下：

| 命令组 | Python `deeptutor_cli` | Rust `deeptutor-cli` | 缺失项 |
| :--- | :--- | :--- | :--- |
| **环境与诊断** | `init`（含交互向导）、`doctor`、`config`（`show / apply / providers`）、`provider`（`login / refresh-models`）、`workspace`（`show / set / reset`） | `status`、`module list` | 缺 `init`、`doctor`、`config`、`provider`、`workspace` 5 组管理命令 |
| **知识库 `kb`** | `list`, `create`, `add`, `delete`, `info`, `search`, `set-default`, `sync`, `list-sources`, `add/remove-github-source`, `add/remove-web-source`, `connect-kiwix`, `eval`, `eval-diff` | `list`, `create`, `index --graph`, `search` | 缺 `add`、`delete`、`info`、`set-default`、`sync`、外部源管理及 `eval / eval-diff` 评测命令 |
| **笔记本 / 书籍** | `notebook`（`list / create / show / add-md / replace-md / remove-record`）、`book`（`health / list / refresh-fingerprints`） | 无 | 缺 `notebook` 与 `book` CLI 子命令 |
| **插件与技能** | `plugin`（11 个生命周期子命令）、`skill`（`list / search / install / remove`） | 无 | 缺 `plugin` 与 `skill` CLI 子命令 |
| **伙伴 / 会话 / 记忆** | `partner`（`list / create / start / stop`）、`session`（`list / show / open / rename / delete`）、`memory`（`show / clear`） | `partner list`、`session list`、`memory show` | 缺 `partner create/start/stop`、`session show/rename/delete`、`memory clear` |
| **对话与能力运行** | `chat`、`run` | `run <chat\|ask_questions\|deep_solve\|deep_question\|deep_research\|visualize>` | 缺顶层快捷别名 `chat` |
| **Rust 独有离线工具** | 无 | **`parse`、`docx-export`、`tts`、`transcript`、`search`、`fetch`、`kb index --graph`** | Rust 版新增，免启后端直接执行 |

### 4. Python 细粒度能力模块 vs Rust 原生能力管道
- Python `deeptutor/capabilities/` + `deeptutor/agents/` 细分为 17 个能力包 + 9 个 Agent 包；
- Rust `crates/deeptutor-runtime/` 已覆盖核心 11 个能力（`chat`、`ask_questions`、`deep_solve`、`deep_question`、`deep_research`、`visualize`、`audio_overview`、`math_animator`、`video_lesson`、`mastery_path` 等），以下边缘能力与本地渲染仍待深度对齐：
  - **`math_animator` 本地 Manim 渲染**：编排、代码生成、状态流已就绪，但真实 MP4 渲染输出至 `outputs/` 需宿主机 `manim + ffmpeg + LaTeX` 实机联调；
  - **`video_lesson` Remotion 联调**：需结合真实 LLM 脚本 + TTS 时间轴与前端 Remotion 播放器做端到端验收；
  - **`vision_solver` / `creator` / `explore_context` / `handoff` / `ima`**：路由已覆盖，但相较 Python 版独立多步 Agent 循环，部分仍走统一简化执行路径。

### 5. 外部解析器与扫描件渲染依赖
- `MinerU`（云端 v4 + 本地 CLI）、`Docling`、`Tika`、`Xberg`、`VLM` 均已在 `crates/deeptutor-docs/src/pipeline.rs` 完成真实 HTTP/CLI 代码对接并通过本地 Mock 集成测试（已解决旧 `TODO_REMAINING_ITEMS.md` 第 4/5 项），**目前仅缺真实生产 Token / 外部服务实例的实网验收**；
- `VLM` 模式在将扫描件 PDF 渲染成 PNG 图片时，当前依赖宿主机命令行工具（`pdftoppm` 或 Python `PyMuPDF`）；若需彻底零外部 CLI 依赖，可启用 `pdf_oxide` 的纯 Rust `rendering`（`tiny-skia`）特性。

---

## 三、P2 级功能缺口（桌面端分发与自动更新）

### 6. Electron 桌面端与自更新流水线
- Python 原版在 `apps/desktop/` 提供了 Electron 桌面应用壳；
- `DeepTutor-Rust` 仓库目前尚未迁移 `apps/desktop/` 以捆绑 `deeptutor-server` 单二进制，也尚未对接 `POST /api/system/update` 的真实 GitHub Release 拉取与自动替换更新。

---

## 四、Rust 版已超越 Python 原版的增强特性

| 增强领域 | 具体优势 |
| :--- | :--- |
| **零 Python 运行时与秒级启动** | 纯 Rust 单二进制后端（启动 < 0.2s），无 conda/pip 依赖地狱，内存占用大幅低于 Python FastAPI + LightRAG |
| **纯 Rust 高精度内置 PDF 解析** | 默认离线引擎升级为 `pdf_oxide`，原生支持 PDF 1.6 对象流、嵌套 Form XObject、CJK 字体与多栏 Markdown 提取（实测 40.3 MB 教材 138 页完整提取 227,024 字） |
| **公式/表格感知分块 + 双模图谱** | 内置 `FormulaAwareChunker` 保护 LaTeX 公式与 Markdown 表格；纯 Rust `petgraph` + LLM 抽取 + 跨语种实体合并 + Label Propagation 社区检测与摘要，无 LLM 时平滑离线回退 |
| **新增第三方 Rust GraphRAG 引擎** | 原生集成 **EdgeQuake**（`/api/v1/documents/upload` + `X-Use-Vision` + 6 种查询模式 + `/api/v1/graph`）及外部 LightRAG Server 双模路由 |
| **免后端直连 CLI** | `deeptutor` CLI 直接操作本地 SQLite / 知识库 / 图谱与多媒体工具，无需先启动 HTTP 服务即可做批量建库与自动化脚本 |
