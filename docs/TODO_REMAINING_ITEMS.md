# DeepTutor (Rust) 待开发与待实网完善事项清单

> **文档说明**  
> 本清单基于 `d:\opensource\DeepTutor-Rust`（HEAD 初始完成态 `0b67b55`）逐行代码核查整理，如实区分：
> - **已完整实现并可直接使用**的纯 Rust 能力（OpenAPI `752/752`、WebSocket `9/9`、Capabilities `11/11`、原生工具 `19` 个、Telegram/Matrix/Webhook 实时闭环、主流 LLM HTTP 协议直连、原版 Next.js 前端 `18/18` 路由零报错联调通过）；
> - **已搭建协议框架/API 壳但尚未补齐深度协议或尚未实网联调**的事项，按优先级（P0 / P1 / P2）列出，便于后续逐项攻克。

---

## 一、现状速览（已实现 vs 待补齐）

| 能力域 | 当前真实状态 | 待补齐核心缺口 |
| :--- | :--- | :--- |
| **主流大模型 HTTP 直连**（OpenAI / Anthropic / DeepSeek / Gemini / Qwen / OpenRouter / Ollama / Edge TTS / Whisper STT / 图像与视频 API） | **已实现真实网络调用**（`crates/deeptutor-runtime`） | 仅缺真实生产 API Key 的实网压测；3 家 OAuth 登录（Codex / Copilot / CodeBuddy）尚未接入真实上游令牌交换 |
| **IM 通道 — Telegram / Matrix / Generic Webhook** | **已实现后台收发闭环**（`PartnerSupervisor` + HMAC Webhook） | Matrix 暂不含 Olm/Megolm E2EE 端到端加密；需真实 Bot Token / Homeserver 实网验证 |
| **IM 通道 — 飞书 / 企微 / 钉钉 / Slack / QQ** | **部分实现**（已有底层 HTTP 发送方法、基础签名校验与 Webhook 接收，但未闭环） | 缺自动回发调用、回调加解密（飞书/企微 AES-CBC、企微 XML）、免公网长连接模式（飞书 WS / 钉钉 Stream / Slack Socket Mode / QQ Gateway） |
| **IM 通道 — Discord / Zulip / Mattermost / MS Teams / Email / IRC / WhatsApp / 个人微信** | **配置与部分 REST 辅助已完成** | 尚未接入 `PartnerSupervisor` 常驻收发循环（Discord Gateway WSS、IMAP/SMTP、IRC TLS、Bridge 桥接） |
| **重文档解析与外部图谱（`M-07` / `M-03`）** | 内置纯 Rust 解析 + `petgraph` 三路混合检索已可用；MinerU/Docling/Tika 仅完成设置持久化与 `/test` 探活 | 知识库上传流水线尚未真正把文件提交给 MinerU Cloud 异步任务 / Docling Serve `/v1/convert/file` / Tika `PUT /tika` / 外部 LightRAG HTTP |
| **音视频渲染（`math_animator` / `video_lesson`）** | 编排、脚本/代码生成、TTS、任务状态与 WS 推流已纯 Rust 实现 | 实际渲染仍依赖宿主机外部 `manim` / LaTeX / `ffmpeg` 或前端 Remotion 执行与产物回收联调 |
| **Electron 桌面端打包（`apps/desktop/`）** | Web + Rust 服务端 + Rust CLI 可独立运行 | 尚未改造 Electron 壳改为打包捆绑 `deeptutor-server` 单二进制及多平台 Release 流水线 |

---

## 二、P0 — 真实在线通道与 OAuth 深度补齐（优先）

### 1. 国内 IM 通道闭环完善（`M-09`）
涉及文件：
- `crates/deeptutor-partners/src/domestic.rs`
- `crates/deeptutor-core-routes/src/partners_runtime_routes.rs`（`spawn_partner_supervisor`、`partner_inbound_webhook_handler`）

待开发项：
- [ ] **飞书（Feishu / Lark）**
  - 在 `feishu_parse_callback` 补齐 `encrypt_key` 的 **AES-256-CBC 加密回调解密**（当前仅处理明文回调与 `verification_token` 校验）。
  - 在 `partner_inbound_webhook_handler` 的 `"feishu"` 分支收到消息生成 `reply` 后，**主动调用** `DomesticImClient::feishu_tenant_access_token`（含内存缓存与过期刷新）+ `feishu_send_text` 异步回发至飞书会话（当前仅写入本地历史并返回 HTTP JSON）。
  - 在 `PartnerSupervisor` 中新增 **飞书长连接 WebSocket 模式**（`open-apis/callback/ws/endpoint` + Protobuf/JSON 帧心跳与 ACK），实现无需公网域名的开箱即用。
- [ ] **企业微信（WeCom）**
  - 新增 `GET /api/partners/{partner_id}/webhook/wecom` 路由处理企微回调 URL 首次验证（`msg_signature` / `timestamp` / `nonce` / `echostr` 验签并 AES 解密返回明文 `echostr`）。
  - 在 `DomesticImClient` 补齐 **企微 XML 消息体解析 + `encoding_aes_key` 的 AES-256-CBC（PKCS#7 + 16 字节随机头 + 4 字节网络序长度 + CorpID 校验）加解密**。
  - 在 `partner_inbound_webhook_handler` 新增 `"wecom"` 专属分支，收到消息后主动调用 `wecom_get_token`（带缓存）+ `wecom_send_text` 回发。
- [ ] **钉钉（DingTalk）**
  - 在 `partner_inbound_webhook_handler` 新增 `"dingtalk"` 专属分支：校验 `timestamp` + `sign` Header（复用 `dingtalk_compute_sign`），并优先通过回调体内的 `sessionWebhook`（或配置的 `webhook_url`）调用 `dingtalk_send_webhook` 自动回发。
  - 在 `PartnerSupervisor` 中接入 **钉钉 Stream Mode**（`POST /v1.0/gateway/connections/open` 获取 WSS 端点并维护长连接订阅与回包），免去公网 Webhook 暴露。
- [ ] **QQ Bot**
  - 补齐 QQ Bot 官方 **Ed25519 Webhook 回调验签与挑战应答**，或在 `PartnerSupervisor` 中接入 QQ OpenAPI v2 WebSocket Gateway（鉴权、心跳、`GROUP_AT_MESSAGE_CREATE` / `C2C_MESSAGE_CREATE` 事件处理并自动调用 `qq_send_group_message` / C2C 发送接口）。
- [ ] **个人微信（Weixin QR）**
  - 当前 `WeixinQrSessionManager` 为本地二维码状态机；如需对接真实微信号，需明确对接外部开源协议 Bridge（`bridge_url` 的登录拉码、状态轮询、收发消息 HTTP/WS 协议）。

### 2. 国际与社区 IM 通道闭环完善（`M-10` / `M-11`）
涉及文件：
- `crates/deeptutor-partners/src/channels.rs`
- `crates/deeptutor-partners/src/matrix.rs`
- `crates/deeptutor-core-routes/src/partners_runtime_routes.rs`

待开发项：
- [ ] **Slack**
  - 在 `partner_inbound_webhook_handler` 的 `"slack"` 分支收到消息后，异步调用 `ChannelClient::slack_post_message`（使用 `bot_token`）将 `reply` 真正发回 Slack 频道/线程（并注意 3 秒内先行返回 `200 OK` 避免 Slack 重试）。
  - 在 `PartnerSupervisor` 中接入 **Slack Socket Mode**（使用 `app_token` 调用 `apps.connections.open` 建立 WSS 长连接）。
- [ ] **Discord**
  - 在 `PartnerSupervisor` 中接入 **Discord Gateway WebSocket v10**（`Identify`、`Heartbeat`、`MESSAGE_CREATE` 事件监听、防重连退避）并调用 `discord_send_message` 自动回发；同时支持 Discord Interactions Ed25519 验签。
- [ ] **Zulip / Mattermost / MS Teams / Email (IMAP+SMTP) / IRC / WhatsApp**
  - 为上述已具备配置 Schema 的通道逐个在 `PartnerSupervisor` 或 Webhook 路由中补齐真实收发驱动（例如 `lettre` + `async-imap` 邮件收发、IRC TLS 长连接、Mattermost WebSocket、Zulip `/events` 长轮询、WhatsApp Bridge Webhook 双向转发）。
- [ ] **Matrix E2EE（可选增强）**
  - 如需支持端到端加密房间，可引入 Rust 原生 `vodozemac` / `matrix-sdk-crypto` 替代无加密 `/sync`。

### 3. 三家 Provider OAuth 设备流 / 授权码真实上游接入
涉及文件：
- `crates/deeptutor-core-routes/src/settings_advanced_routes.rs`（约 L2750–L3059）
- `crates/deeptutor-runtime/src/llm_config.rs`

待开发项：
- [ ] **OpenAI Codex OAuth**
  - `codex_oauth_start_handler` 生成标准 PKCE（`code_verifier` / `code_challenge` S256）并安全存储。
  - `codex_oauth_complete_handler` 提取 `code` 后真实 `POST https://auth.openai.com/oauth/token` 换取 `access_token` / `refresh_token`，并在 `codex_models_refresh_handler` 真实拉取账号可用模型列表。
  - 在 `deeptutor-runtime` 解析 `openai_codex` Profile 时注入 OAuth Bearer Token 及过期自动刷新逻辑。
- [ ] **GitHub Copilot Device Flow**
  - `copilot_auth_action_handler("start")` 改为真实 `POST https://github.com/login/device/code` 获取官方 `device_code` / `user_code` / `verification_uri`（当前为本地 UUID 占位码）。
  - 启动后台 Tokio 轮询任务向 `https://github.com/login/oauth/access_token` 换取 GitHub Token，再换取 Copilot Session Token 并接入 `deeptutor-runtime`。
- [ ] **CodeBuddy Device Flow**
  - 将 `codebuddy_auth_action_handler` 对接真实腾讯云 CodeBuddy 设备授权与令牌换取端点，并将凭证接入 `deeptutor-runtime`。

---

## 三、P1 — 外部解析/图谱引擎接线与实网联调

### 4. 重文档解析引擎真实上传与异步拉取流水线（`M-07` 双模）
涉及文件：
- `crates/deeptutor-docs/src/`
- `crates/deeptutor-core-routes/src/kb_routes.rs`、`kb_advanced_routes.rs`
- `crates/deeptutor-core-routes/src/settings_advanced_routes.rs`

待开发项：
- [ ] **MinerU Cloud 真实解析流水线**：当用户在 Settings 选择 `mineru` 且 `mode="cloud"` 时，KB 上传文档后实际调用 MinerU v4 批量上传/任务提交 API、轮询任务状态、下载并解压结果 Markdown/图片资源落盘入库（当前仅完成设置存取与 `/api/settings/mineru/test` 探活）。
- [ ] **MinerU Local CLI 调用**：当 `mode="local"` 且宿主机已安装 `mineru` CLI 时，通过 `tokio::process::Command` 执行解析并回收输出 Markdown。
- [ ] **Docling Serve 远端解析接线**：当引擎选择 `docling` 且配置 `server_url` 时，上传文档实际 `POST {server_url}/v1/convert/file`（带 `X-Api-Key`）提取高保真 Markdown/表格，失败时优雅降级回纯 Rust 内置解析器。
- [ ] **Apache Tika 远端解析接线**：当引擎选择 `tika` 时，实际 `PUT {server_url}/tika` 提取文本与元数据。

### 5. 外部 GraphRAG / LightRAG HTTP 服务接线（`M-03` 双模）
涉及文件：
- `crates/deeptutor-rag/src/`
- `crates/deeptutor-core-routes/src/kb_advanced_routes.rs`

待开发项：
- [ ] 为知识库配置新增可选外部 GraphRAG/LightRAG HTTP 服务 URL + API Key；启用时将文档入库、实体提取与 `local/global/hybrid` 图谱查询路由至外部服务，未配置时继续默认使用内置纯 Rust `petgraph` + SQLite 三路混合引擎。

### 6. 音视频本地渲染执行器联调（`math_animator` / `video_lesson`）
涉及文件：
- `crates/deeptutor-runtime/src/capabilities.rs`
- `crates/deeptutor-core-routes/src/video_tail_routes.rs`

待开发项：
- [ ] **`math_animator`**：在宿主机检测到 `manim` + `ffmpeg` + LaTeX 时，真实执行生成出的 Manim 脚本并将 MP4 产物写入 `outputs/` 返回前端可播放 URL（无环境时返回清晰降级提示与可下载源码）。
- [ ] **`video_lesson`**：与前端 Remotion 实时播放器做真实 LLM 生成场景 + Edge TTS / OpenAI TTS 配音时间轴的完整端到端验收。

### 7. 真实生产账号端到端实网联调清单
- [ ] 配置真实 LLM Key（OpenAI / DeepSeek / Anthropic / Gemini / Qwen 中至少 2 家）验证 `chat`、`deep_solve`、`deep_research`、`visualize`、`mastery_path`、`audio_overview` 的流式输出、工具调用（`web_search`、`rag`、`reason`、`exec`、`read_skill`、`mcp_call`）与 Token 计费统计。
- [ ] 使用真实 Telegram Bot、Matrix 账号、飞书/钉钉/企微应用机器人各完成一次“发消息 → Rust 后端推理 → 通道收到回复 → 前端 Partners 页面看到历史记录”的全链路验证。
- [ ] 使用真实 MCP Server（Streamable HTTP / stdio）验证前端 `/space/mcp` 工具发现与对话中 `mcp_call` 实际调用。

---

## 四、P2 — 桌面端打包与发布工程

### 8. Electron 桌面端改造（`apps/desktop/`）
- [ ] 将原项目 `apps/desktop/` 迁移/适配至 `d:\opensource\DeepTutor-Rust`，把内嵌后端启动进程从 Python 切换为捆绑的纯 Rust `deeptutor-server` 单二进制。
- [ ] 配置 GitHub Actions 多平台构建与发布产物验证（Windows 安装包 + 便携 ZIP、macOS Apple Silicon `macos-arm64` DMG、macOS Intel `macos-x64` DMG）。
- [ ] 完善 `POST /api/system/update` 与真实 GitHub Release 版本检测/下载更新逻辑。

---

## 五、推荐后续推进顺序

1. **第一批（立即可验证效果）**：按需挑选你实际使用的 1–2 个 IM 通道（如飞书 + 企微，或钉钉 + Telegram）补齐自动回发与长连接/加解密，并用真实机器人与真实 LLM Key 跑通闭环。
2. **第二批（知识库精度升级）**：接通 MinerU Cloud 与 Docling Serve 真实文档上传解析流水线。
3. **第三批（OAuth 与分发）**：补齐 Codex / Copilot / CodeBuddy 真实 OAuth 令牌交换，以及 Electron 桌面端多平台打包。
