# 05｜DeepTutor-Ferris × Agent WeChat 深度集成设计方案

> **编制日期**：2026-12-29  
> **适用项目**：`DeepTutor-Ferris`（纯 Rust 后端 + Tauri 2 桌面端 + Next.js Web UI）  
> **对端媒介**：`agent-wechat`（v4.18.0+，MIT，基于 `wx serve` 本地守护进程提供 HTTP REST + SSE API）  
> **已确认决策**：
> 1. **渠道形态（选项 A）**：新增独立渠道类型 `agent_wechat`，与现有 `weixin`（`ilinkai` 轻量 Bot）及 `wecom`（企业微信官方通道）形成**三轨并行**。
> 2. **账号模型**：首期主推并严格优化**微信小号双账号模式**（`account_mode = "dual_bot"`），在 Schema 中预留单账号模式扩展位。
> 3. **默认策略**：文档/公众号入库默认 `kb_ingest_mode = "confirm"`；语音条回复默认 `voice_reply_mode = "match_voice"`（内置免费 Edge TTS，无 FFmpeg 自动降级文本）。
> 4. **分期节奏**：**Phase A（首期）**打通「① 双向收发 + 语音转文字指令 + TTS 语音条回复」与「② 拍题原图直通视觉模型 + 转发 PDF/文档/公众号文章一键入知识库」；**Phase B（二期）**推进「③ 群聊 `@导师` + 每日错题主动推送 + 合并转发归档」与「④ 微信收藏（Favorites）知识库同步源」。
> 5. **部署优先**：优先面向**本机 Windows / macOS 连接本地 `wx serve`（`127.0.0.1:6174`）**，同步预留 Docker Compose `profiles: ["wechat"]` 伴随容器。

---

## 一、总体架构与解耦边界

### 1.1 为什么采用 Sidecar HTTP + SSE，而非 Cargo 内嵌 `wechat-hub`

| 对比维度 | 方案一：Sidecar（`wx serve` HTTP + SSE）✅ | 方案二：Cargo 直接依赖 `wechat-hub` ❌ |
| :--- | :--- | :--- |
| **SQLite 链接兼容** | 完全隔离，零冲突 | 硬冲突：`wechat-hub` 用 `rusqlite 0.32 + sqlcipher-vendored-openssl`，与 `DeepTutor` 的 `rusqlite 0.34 + bundled` 无法共存于同一二进制 |
| **纯 Rust 跨平台构建** | `agent_wechat.rs` 仅用现有 `reqwest`，**零新 C/C++/OpenSSL/Perl 依赖**，不影响 Tauri 2 四端与多架构 Docker | 强引入 vendored OpenSSL（Perl/Make）、C SILK、CMake/C++（Opus），破坏现有 CI |
| **风控与故障隔离** | `wx serve` 崩溃、协议升级、重登完全不影响 DeepTutor 主服务；最小权限 Scope Token 限制权限边界 | 共享进程内存，非官方协议升级易拖垮主服务 |
| **部署灵活性** | 同一套代码同时支持本机 `127.0.0.1:6174`、Docker 伴随容器、Tailscale 远程 Hub | 只能绑死在同一台机器 |

### 1.2 系统全景架构图

```mermaid
flowchart LR
  Phone["手机主微信 (用户)"] <-->|"微信协议 (双账号好友/群)"| WX["wx serve (本机 127.0.0.1:6174)"]
  WX --> Profile["微信 Profile 与媒体缓存"]

  subgraph DT["DeepTutor-Ferris (纯 Rust 后端 / Tauri 2 内置)"]
    Adapter["AgentWechatAdapter (deeptutor-partners)"]
    Bus["MessageBus (LRU 去重 + 会话串行锁)"]
    Orch["CorePartnerOrchestrator (deeptutor-core-routes)"]
    VLM["deeptutor-runtime (多模态 VLM + RAG 问答)"]
    RAG["deeptutor-docs & deeptutor-rag (文档/文章入库)"]
    TTS["deeptutor-media (内置纯 Rust Edge TTS)"]
    FavSync["WechatFavoritesSync (Phase B 收藏同步源)"]
    Sched["ScheduledTasks (Phase B 错题/学习主动推送)"]
  end

  WX -->|"SSE: GET /v1/accounts/{a}/events/stream"| Adapter
  Adapter -->|"REST: messages / transcript / article / media / uploads / sends"| WX
  Adapter --> Bus --> Orch
  Orch --> VLM
  Orch --> RAG
  Orch --> TTS
  Orch -->|"OutboundMessage (文本/语音/文件)"| Adapter
  Sched -->|"主动 OutboundMessage"| Adapter
  FavSync -.->|"Phase B: GET /favorites & media"| WX
  FavSync -.-> RAG
```

---

## 二、微信三轨并行渠道定位

| `channel_type` | 底层协议 | 目标用户与场景 | 权限与能力边界 |
| :--- | :--- | :--- | :--- |
| `wecom` | 企业微信 AI Bot WS / 企业应用回调 | 教育机构、学校班级、商业合规部署 | 官方合规、支持流式与群聊 |
| `weixin` | `ilinkai.weixin.qq.com` HTTP 长轮询 | 个人轻量 1v1 文字问答（免小号、零外部进程） | 仅私聊被动回复文本 |
| **`agent_wechat`** | 本机/远程 `wx serve` HTTP REST + SSE | 个人深度 AI 导师、拍题讲题、语音伴学、文件/公众号/收藏入库、学习群 | 双账号小号全模态读写 + 主动推送 |

---

## 三、精确协议契约（基于 `agent-wechat` v4.18.0）

### 3.1 最小权限 Token 规范
- **Phase A 最小 Scopes**：`read`、`send`、`media`（如需 WebUI 代理扫码续登，可选追加 `login`）。
- **明确禁止 Scopes**：`admin`、`unsafe-rpc`、`unsafe-save`（杜绝转账、红包、加删好友、改资料等高危能力）。

### 3.2 API 调用映射表

| 业务动作 | `agent-wechat` HTTP 接口 | 所需 Scope | 关键工程要求 |
| :--- | :--- | :--- | :--- |
| **连通性与账号检查** | `GET /v1/accounts/{a}` | `read` | 启动时校验 Hub 可达与登录态 |
| **实时事件订阅** | `GET /v1/accounts/{a}/events/stream?newest=true` | `read` | 持久化 `cursor`（`Last-Event-ID` 断点续传）；断线指数退避重连 |
| **消费进度确认** | `POST /v1/accounts/{a}/consumers/deeptutor-{partner_id}/ack` | `read` | 推进游标且不标记微信已读 |
| **拉取消息详情** | `GET /v1/accounts/{a}/messages/{id}` | `read` | 识别文本、引用、语音（type=34）、图片、文件、公众号链接 |
| **语音转文字** | `POST /v1/accounts/{a}/messages/{id}/transcript` | `read`, `media` | 微信原生免费转写并缓存；失败可降级拉取 16kHz WAV |
| **拉取媒体/文件** | `GET /messages/{id}/media` →（未缓存时）`POST /messages/{id}/media-transfers` → `GET /media/{assetId}/content` | `media` | 校验 50 MiB 预警 / 200 MiB 硬上限 |
| **公众号转 Markdown** | `GET /v1/accounts/{a}/messages/{id}/article` | `read` | 支持多图文 `?item=0..N` |
| **上传出站媒体** | `POST /v1/accounts/{a}/uploads`（multipart） | `send` | 上传 Edge TTS MP3、渲染图或 PDF 练习卷，返回 `sourceId` |
| **幂等发消息** | `POST /v1/accounts/{a}/sends`（带 `Idempotency-Key`） | `send`（引用加 `read`） | 支持 `text` / `voice` / `image` / `file` 与 `quote` |
| **WebUI 代理登录** | `POST /auth/login` → `GET /account-operations/{id}` + `/qr` | `login` | `account.connection(auth_required)` 时触发 WebUI 扫码提示 |
| **Phase B 群/转发** | `GET /groups/{id}`、`POST /forwards` | `read`, `send` | 群 `@` 门控与合并转发归档 |
| **Phase B 微信收藏** | `GET /favorite-tags`、`GET /favorites`、`GET /favorites/{id}/article`、`POST /favorites/{id}/items/{dataId}/media-transfers` | `read`, `media` | 预检目录、标签筛选、勾选分批导入知识库 |

---

## 四、Phase A（首期）核心业务闭环

### 4.1 闭环 ①：双账号双向收发 + 手机语音问答 + TTS 语音条回复
- `account_mode = "dual_bot"` 默认仅接收 `direction == "incoming"` 且 `origin == "live"` 的实时消息，杜绝回声与历史消息重放风暴。
- 默认开启 `require_allowlist = true`（Fail-Closed 安全门控），仅允许精确 `wxid_*` 触发；提供 `/whoami` 与状态日志辅助首次绑定。
- 语音支持未结束录音等待（`message.updated: voice_note_finished`）与撤回作废（`message.recalled`）。
- 语音回复复用纯 Rust `deeptutor-media::edge_tts` 合成 MP3（零 API 费用），`voice_reply_mode = "match_voice"` 下用户发语音自动回复完整文字 + 清洗 Markdown/公式后的精简语音条；若 `wx serve` 无 FFmpeg 自动降级纯文本。

### 4.2 闭环 ②：拍错题视觉解题 + 转发文档/公众号一键入知识库
- **多模态 VLM 底座**：升级 `deeptutor-runtime::ChatMessage` 新增 `images: Vec<ImageAttachment>`，支持 OpenAI `image_url`、Anthropic `image`、Gemini `inlineData` 三协议原生视觉编码。
- **拍题图解题**：自动下载图片落盘至 `data/partners/<partner_id>/inbox/`，支持 2.5s 图文聚合防抖窗口，结合 Partner 绑定知识库 RAG 检索后送 VLM 逐步讲解。
- **转发文档 / 公众号一键入库**：默认 `kb_ingest_mode = "confirm"`，收到 `.pdf/.docx/.pptx/.md/.txt/.csv/.xlsx/.html` 或公众号文章卡片后暂存并询问目标知识库；用户回复“确认”或 `/ingest <知识库名>` 后调用 `kb_routes::run_kb_parse_and_sync` 后台解析建图，完成后通过 `AgentWechatAdapter::send` 主动推送结果通知。

---

## 五、Phase B（二期演进规划）

1. **闭环 ③：群聊 `@导师` + 每日错题主动推送 + 合并转发归档**
   - `allowed_groups` 精确 `@chatroom` 白名单 + `group_require_mention` 门控 + 群聊上下文滑窗。
   - 打通 `/api/partners/{partner_id}/scheduled-tasks` 定时主动推送至 `agent_wechat`。
   - `/archive` 调用 `POST /v1/accounts/{a}/forwards`（`mode: "combine"`）合并转发精华答疑。
2. **闭环 ④：微信收藏（Favorites）知识库同步源**
   - 后端新增 `kb_wechat_favorites_sync.rs`（`preview` + `import-batch` + 增量去重）。
   - 前端新增 `KbWechatFavoritesSection.tsx`（与 GitHub Sources 对齐的标签筛选、体积预警与勾选分批导入体验）。

---

## 六、分阶段实施与验收里程碑

| 阶段 | 状态 | 核心交付 |
| :--- | :---: | :--- |
| **Step 1：协议与多模态底座** | ✅ 已完成 | `sse_client.rs` 三协议 VLM 图片编码、`protocol.rs` `ChannelAttachment`、`router.rs` 新增 `/kb` `/ingest` `/voice` `/whoami` |
| **Step 2：`AgentWechatAdapter` 核心** | ✅ 已完成 | `adapters/agent_wechat.rs`、`domestic.rs` Schema（总 18 渠道）、`registry.rs` 注册、Mock `wx serve` E2E 测试 |
| **Step 3：编排器闭环①②打通** | ✅ 已完成 | `agent_wechat_bridge.rs` + `CorePartnerOrchestrator` 接入 KB RAG + VLM 拍题 + 文档/公众号入库确认流 + Edge TTS 语音条回复 + 4 条连通/QR 代理路由 |
| **Step 4：前端、Docker 与本机指南** | ✅ 已完成 | `ChannelIcon.tsx`、`AgentWechatConnectPanel.tsx`、`PartnerChannels.tsx`、`docker-compose.yml` 可选 `profiles: ["wechat"]`、本机 Windows/macOS 接入教程 |
| **Step 5：Phase B（二期）** | 规划已定 | 群聊 `@导师` + 定时主动推送 + 合并转发归档 + 微信收藏同步源 |
