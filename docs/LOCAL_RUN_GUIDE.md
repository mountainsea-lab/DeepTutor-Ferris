# DeepTutor (纯 Rust 独立版) 本地运行操作手册

本手册面向 **`d:\opensource\DeepTutor-Rust`** 独立纯 Rust 仓库，零 Python 后端依赖，直接驱动原版 Next.js 前端（`web/`）和原生 CLI。

---

## 一、前置环境要求

| 场景 | 必需依赖 | 说明 |
| :--- | :--- | :--- |
| **直接运行已编译的 Release 二进制 + Web 前端（推荐）** | **Node.js 22 LTS** | 当前仓库已预编译 `target\release\deeptutor-server.exe` 与 `target\release\deeptutor.exe`，无需重新安装 Rust 即可直接启动 |
| **从源码重新编译 / 修改 Rust 代码** | **Rust 工具链**（`rustc` / `cargo`，Edition 2024） | Windows 需安装 Visual Studio C++ Build Tools |
| **Docker 部署** | Docker / Docker Compose | 可选 |

---

## 二、最快捷启动方式（Windows PowerShell，推荐）

整个应用需要开 **2 个终端窗口**：一个运行纯 Rust 后端（`8001` 端口），一个运行 Next.js 前端（`3782` 端口）。

### 步骤 1：启动纯 Rust 后端（终端 1）

```powershell
Set-Location d:\opensource\DeepTutor-Rust

# 指定独立纯 Rust 模式与端口（默认即为 8001）
$env:DEEPTUTOR_STANDALONE_RUST = "1"
$env:PORT = "8001"
$env:DEEPTUTOR_BIND_HOST = "127.0.0.1"

# 可选：自定义数据目录（默认保存在当前仓库下的 data/ 或系统默认 DEEPTUTOR_HOME）
# 如需直接复用原 Python 版历史数据/知识库/设置，可指向原数据目录：
# $env:DEEPTUTOR_HOME = "d:\opensource\DeepTutor"

.\target\release\deeptutor-server.exe
```

看到如下日志即代表后端启动成功（耗时通常 < 0.2 秒）：

```text
INFO deeptutor_server: DeepTutor Rust server listening listen=127.0.0.1:8001 mode="standalone_rust" upstream=""
```

可用浏览器或 PowerShell 快速验证后端健康状态：

```powershell
Invoke-RestMethod http://127.0.0.1:8001/health/ready
Invoke-RestMethod http://127.0.0.1:8001/_front_door/status
```

### 步骤 2：启动 Next.js 前端（终端 2）

```powershell
Set-Location d:\opensource\DeepTutor-Rust\web

# 首次运行（或 node_modules 不存在时）安装前端依赖：
# npm ci --legacy-peer-deps

$env:BACKEND_PORT = "8001"
$env:NEXT_PUBLIC_API_BASE = "http://127.0.0.1:8001"

# 开发模式启动（推荐日常本地使用，访问 http://127.0.0.1:3782）
npm run dev -- --port 3782 --hostname 127.0.0.1
```

> **提示（生产模式前端）**：如果你不想每次首次访问页面等待 Turbopack 按需编译，可构建一次前端生产包后启动，页面切换秒开：
> ```powershell
> Set-Location d:\opensource\DeepTutor-Rust\web
> $env:BACKEND_PORT = "8001"
> $env:NEXT_PUBLIC_API_BASE = "http://127.0.0.1:8001"
> npm run build
> npm run start -- --port 3782 --hostname 127.0.0.1
> ```

### 步骤 3：浏览器访问与首次配置模型

1. 打开浏览器访问：`http://127.0.0.1:3782/chat`
2. 点击左下角 **齿轮图标（Settings）** → 进入 **Models & services / Language models**（`http://127.0.0.1:3782/settings/llm`）
3. 点击 **Add model**，选择你的模型厂商（OpenAI / Anthropic / DeepSeek / Gemini / Qwen / OpenRouter / Ollama / Custom OpenAI）并填入 API Key 与模型名，点击保存生效
4. 回到 `/chat` 即可开始对话、使用知识库（`/knowledge-bases`）、笔记（`/notebooks`）、记忆（`/memory`）、日历（`/calendar`）、Co-Writer（`/co-writer`）及学习空间（`/learning/*`）

---

## 三、Linux / macOS 启动命令

```bash
# 终端 1：编译并启动纯 Rust 后端
cd /path/to/DeepTutor-Rust
cargo build --release -p deeptutor-server -p deeptutor-cli
DEEPTUTOR_STANDALONE_RUST=1 DEEPTUTOR_BIND_HOST=127.0.0.1 PORT=8001 ./target/release/deeptutor-server

# 终端 2：启动前端
cd /path/to/DeepTutor-Rust/web
npm ci --legacy-peer-deps
BACKEND_PORT=8001 NEXT_PUBLIC_API_BASE=http://127.0.0.1:8001 npm run dev -- --port 3782 --hostname 127.0.0.1
```

---

## 四、从源码重新编译与测试

修改了 Rust 代码后，在仓库根目录执行：

```powershell
Set-Location d:\opensource\DeepTutor-Rust

# 1. 格式检查 + 静态检查（0 警告要求）
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings

# 2. 运行全部单元测试与集成测试
cargo test --workspace

# 3. 调试模式快速编译启动（编译快，适合开发期）
cargo run -p deeptutor-server

# 4. 生产优化版本构建（Thin LTO，产物在 target/release/）
cargo build --release -p deeptutor-server -p deeptutor-cli
```

---

## 五、原生 CLI（`deeptutor.exe`）常用命令

不启动 Web 界面也可以直接用纯 Rust CLI 操作：

```powershell
Set-Location d:\opensource\DeepTutor-Rust

# 查看帮助与全部子命令
.\target\release\deeptutor.exe --help

# 查看当前运行目录、已配置模型与模块概览
.\target\release\deeptutor.exe status

# 查看全部 25 个模块状态
.\target\release\deeptutor.exe module list

# 直接执行一次能力对话（需先配置 LLM API Key）
.\target\release\deeptutor.exe run chat "用通俗的语言解释傅里叶变换" --language zh

# 本地知识库管理与检索
.\target\release\deeptutor.exe kb list

# 免费 Edge TTS 语音合成（无需 API Key）
.\target\release\deeptutor.exe tts "你好，欢迎使用纯 Rust 版 DeepTutor" --output hello.mp3

# 免 Key DuckDuckGo 网页搜索
.\target\release\deeptutor.exe search "Rust Axum 0.8"
```

---

## 六、Docker 一键运行

仓库根目录已提供 [Dockerfile](file:///d:/opensource/DeepTutor-Rust/Dockerfile) 与 [docker-compose.yml](file:///d:/opensource/DeepTutor-Rust/docker-compose.yml)：

```powershell
Set-Location d:\opensource\DeepTutor-Rust
docker compose up --build
```

默认暴露后端 `8001` 端口并将数据持久化至 Docker Volume `deeptutor_data`。如需同时在容器内运行前端，可取消 `docker-compose.yml` 中 `web:` 服务的注释。

---

## 七、常用环境变量速查表

| 变量名 | 默认值 | 用途 |
| :--- | :--- | :--- |
| `DEEPTUTOR_STANDALONE_RUST` | `1`（独立仓库默认自动启用） | 强制纯 Rust 独立模式，不尝试启动或回退 Python |
| `PORT` | `8001`（或读取 `system.json`） | Rust 后端 HTTP/WebSocket 监听端口 |
| `DEEPTUTOR_BIND_HOST` | `0.0.0.0` | 后端绑定地址（仅本机访问建议设为 `127.0.0.1`） |
| `DEEPTUTOR_HOME` | 仓库根 / 默认应用数据目录 | 数据与配置根目录（存放 `data/user/settings/*.json`、SQLite 会话库、知识库与记忆） |
| `RUST_LOG` | `deeptutor_server=info,warn` | 日志级别，排查问题可设为 `deeptutor_server=debug,deeptutor_core_routes=debug` |
| `BACKEND_PORT` | `8001` | Next.js 前端代理转发的目标后端端口 |
| `NEXT_PUBLIC_API_BASE` | `http://127.0.0.1:8001` | 前端浏览器直连后端 API / WebSocket 的基地址 |
| `DEEPTUTOR_LIGHTRAG_URL` | 未设置（走内置 Rust 引擎） | 可选：外接第三方 LightRAG HTTP 服务 |
| `DEEPTUTOR_GRAPHRAG_URL` | 未设置（走内置 `petgraph` 引擎） | 可选：外接第三方 GraphRAG HTTP 服务 |
| `DEEPTUTOR_DOC_PARSER_URL` | 未设置（走内置纯 Rust 解析器） | 可选：外接第三方 Docling Serve / MinerU 解析服务 |

---

## 八、常见问题排查

1. **端口 `8001` 被占用（`binding the port` 报错）**
   - 检查是否已有旧的 `deeptutor-server.exe` 或 Python 后端在运行：
     ```powershell
     Get-NetTCPConnection -LocalPort 8001 -ErrorAction SilentlyContinue | Select-Object OwningProcess
     ```
   - 结束旧进程或改用其他端口（如 `$env:PORT = "8002"`，同时前端同步修改 `$env:BACKEND_PORT = "8002"` 与 `$env:NEXT_PUBLIC_API_BASE = "http://127.0.0.1:8002"`）。
2. **`npm run dev` 首次打开页面短暂白屏 3~8 秒**
   - Next.js 开发模式会按需编译首次访问的路由包，等待数秒加载完成即可；后续访问同一路由均在 100ms 内响应。如需彻底消除等待，请改用上文提到的 `npm run build` + `npm run start`。
3. **前端依赖安装冲突**
   - 请务必使用 `npm ci --legacy-peer-deps`（不要直接 `npm install`）。
4. **想了解哪些高级通道/外部引擎还待继续完善**
   - 请查看同目录下的 [TODO_REMAINING_ITEMS.md](file:///d:/opensource/DeepTutor-Rust/docs/TODO_REMAINING_ITEMS.md)。
