# 06｜Agent WeChat 本地微信伴学接入指南（Windows / macOS）

> 本指南面向希望将 **DeepTutor-Ferris** 接入个人微信小号，实现 **「手机发语音问答 + 原生语音条回复 + 拍错题 VLM 讲解 + 转发教材 PDF / 公众号文章一键入知识库」** 的个人学习者。  
> ⚠️ **安全与合规提醒**：`agent-wechat` 是独立开源的第三方微信桌面协议客户端，非腾讯官方产品。请**务必使用独立微信小号（双账号模式）**，仅用于个人自用学习伴侣，切勿用于营销群发或面向大量外部用户的商业 SaaS。

---

## 一、快速上手（本机 Windows / macOS，推荐）

### 第 1 步：启动本机 `wx serve` 并登录微信小号

任选以下两种方式之一：

- **方式 A（推荐桌面用户，内置 FFmpeg 支持语音条）**：
  1. 前往 [agent-wechat Releases](https://github.com/thisnick/agent-wechat/releases) 下载对应 Windows / macOS 安装包。
  2. 打开应用选择 **使用此设备（本地 Hub）**，默认监听 `http://127.0.0.1:6174`。
  3. 用你的**微信小号**扫码登录，并与你的主微信号互相添加好友。
- **方式 B（命令行用户）**：
  ```bash
  npm install -g --allow-scripts=@agent-wechat/cli @agent-wechat/cli
  wx serve
  ```
  另开终端登录小号：
  ```bash
  wx auth login
  ```
  > 如需 DeepTutor 回发微信语音条，请确保宿主机已安装 `ffmpeg`（桌面版已内置）。

### 第 2 步：签发最小权限 Token（安全关键！）

在 `agent-wechat` 中为 DeepTutor 创建一个**最小权限 Scoped Token**（切勿填写 Owner Token 或勾选 `admin`）：

- **勾选 Scopes**：`read`、`send`、`media`（若希望在 DeepTutor 网页端直接代理扫码续登，可追加 `login`）。
- **切勿勾选**：`admin`（杜绝转账、删好友、改资料等高危操作）。

### 第 3 步：在 DeepTutor-Ferris 中启用 `agent_wechat` 渠道

1. 打开 DeepTutor Web UI → 进入任意 **Partner（AI 导师）→ 设置 → 渠道 → `Agent WeChat`**。
2. 填写核心配置：
   - **Enable Agent WeChat**：开启
   - **wx serve Hub URL**：`http://127.0.0.1:6174`（默认值即可）
   - **Scoped API Token**：粘贴第 2 步签发的 Token
   - **WeChat Account ID**：可留空（自动识别小号）或填具体账号 ID
   - **Account Mode**：保持默认 `dual_bot`（微信小号双账号模式）
   - **Fail-Closed Allowlist**：保持默认开启（未配置白名单前不会回复任何人）
   - **Default Knowledge Base Name**：填入你最常用的知识库名（如 `高中数学`）
3. 点击右上角 **Save** 保存并点击 **检测本地连接**，确认显示 `logged_in / connected`。

### 第 4 步：获取你的精确 `wxid_*` 并加入白名单

1. 用你的**主微信号**给微信小号发一条消息（例如 `你好`）。
2. 因为启用了 Fail-Closed 白名单保护，小号不会自动回复，但会在 DeepTutor 渠道状态栏中直接提示：
   `Blocked message from wxid_xxxxxxxx. Add wxid_xxxxxxxx to allow_from...`
3. 将该精确 `wxid_xxxxxxxx` 填入 **Allowed WeChat IDs (`allow_from`)** 并点击 **Save**，即可正式开始双向伴学！

---

## 二、核心使用玩法（Phase A 已打通）

### 1. 手机语音问答 + 零成本原生语音条回复
- 直接在手机微信按住发语音条提问（例如“帮我总结导数隐零点的常见套路”）。
- DeepTutor 会调用微信原生免费语音转文字识别问题，结合你绑定的教材知识库检索回答，并**同时回发完整文字讲解 + 内置 Edge TTS 合成的微信原生语音条**（默认模式 `match_voice`：发文字回文字，发语音回文字+语音条）。
- 随时可在微信里发送 `/voice off`、`/voice match_voice` 或 `/voice always` 动态切换。

### 2. 拍错题发图讲解（Snap-to-Solve VLM）
- 直接拍照发送一道错题图片。
- 如果你想补充具体要求（例如“只讲第 3 小问”），**发完图后 2.5 秒内**紧接着发一句文字或语音，DeepTutor 会自动将图片和补充提问合并为同一轮图文推理，送入视觉大模型结合知识库分步讲解。
- 若 2.5 秒内未补充文字，会自动识别整图并给出解题思路。

### 3. 转发教材 PDF / 文档 / 公众号文章一键入知识库
- 在微信里将 **PDF、DOCX、PPTX、MD、TXT** 或 **微信公众号文章**直接转发给小号：
  - 默认 `kb_ingest_mode = confirm` 模式会先询问确认（附文件体积提示，超过 50 MB 自动预警）：
    - 回复 **「确认」**（或 `/ingest 知识库名`）：后台调用 DeepTutor 高精度文档解析器入库并建知识图谱，完成后**主动推送微信通知**。
    - 回复 **「仅总结」**：直接提炼文章/文档核心要点，不写入知识库。

### 4. 常用微信斜杠指令一览

| 指令 | 作用 |
| :--- | :--- |
| `/help` | 查看全部可用指令 |
| `/kb` | 查看当前绑定知识库及全部可用知识库列表 |
| `/kb 知识库名` | 切换当前微信会话绑定的知识库 |
| `/ingest 知识库名` | 将刚刚转发的待确认文档/公众号文章导入指定知识库 |
| `/voice off \| match_voice \| always` | 切换当前会话的语音条回复模式 |
| `/whoami` | 查看你的精确 `wxid_*` 与会话键 |
| `/new` / `/reset` | 开启新会话或重置上下文 |
| `/status` / `/soul` | 查看渠道运行状态或当前导师人设 |

---

## 三、服务器 / NAS 可选 Docker 双容器部署

如需 24 小时常驻服务器运行，可直接使用仓库根目录的 [docker-compose.yml](file:///d:/opensource/DeepTutor-Rust/docker-compose.yml) 可选 `wechat` profile：

```bash
docker compose --profile wechat up -d
```

然后在 DeepTutor 渠道设置中将 `wx serve Hub URL` 设为 `http://agent-wechat:6174` 即可（两条容器通过 Docker 内网互通，且内置 FFmpeg 无需宿主机额外安装）。
