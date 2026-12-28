# DeepTutor-Ferris 离线独立安装包 / Standalone Release Bundle

本安装包已内置 **Rust 原生后端 (`deeptutor-server`)**、**Rust 原生 CLI (`deeptutor`)**、**预构建 Web UI (`web/`)** 以及 **便携版 Node.js 运行时 (`runtime/`)**，无需预先安装 Python、Rust 或 Node.js，解压即用。

---

## 快速启动 / Quick Start

### Windows (`windows-x86_64.zip`)
1. 解压到任意不含特殊权限限制的目录（例如 `D:\DeepTutor-Ferris`）。
2. 双击运行 **`start-deeptutor.bat`**（或在终端执行 `.\start-deeptutor.bat`）。
3. 浏览器会自动打开 `http://localhost:3000`（后端 API 运行在 `http://localhost:8001`）。

### Linux (`linux-x86_64.tar.gz`)
```bash
tar -xzf deeptutor-ferris-*-linux-x86_64.tar.gz
cd deeptutor-ferris-*
./start-deeptutor.sh
```
浏览器访问 `http://localhost:3000`。

### macOS (`macos-arm64.tar.gz` / `macos-x86_64.tar.gz`)
1. 解压压缩包：
   ```bash
   tar -xzf deeptutor-ferris-*-macos-*.tar.gz
   cd deeptutor-ferris-*
   ```
2. 首次运行若遇到 macOS Gatekeeper 未签名提示，先执行一次隔离标记移除：
   ```bash
   xattr -dr com.apple.quarantine .
   ```
3. 双击 **`Start-DeepTutor.command`** 或在终端执行 **`./start-deeptutor.sh`**。

---

## 目录说明 / Bundle Layout

- `bin/deeptutor-server(.exe)` — 纯 Rust 原生后端服务（全量 API、知识库 RAG/图谱、WebSocket 对话、17 通道 IM 集成）
- `bin/deeptutor(.exe)` — 原生 CLI 工具（执行 `./bin/deeptutor --help` 查看全部命令）
- `web/` — 预构建的 Next.js Standalone 前端服务
- `runtime/` — 内置便携版 Node.js 22 LTS 运行时（仅单二进制）
- `data/` — 首次启动自动创建，保存你的配置、知识库、会话与记忆数据

---

## 常用环境变量 / Optional Environment Variables

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `FRONTEND_PORT` | `3000` | Web UI 监听端口 |
| `BACKEND_PORT` | `8001` | Rust 后端 API 监听端口 |
| `DEEPTUTOR_HOME` | 解压目录 | 运行时数据根目录（数据保存在 `<DEEPTUTOR_HOME>/data`） |
| `HTTPS_PROXY` | 无 | 访问外网模型或 GitHub 知识库同步时使用的代理（如 `http://127.0.0.1:7897`） |
| `GITHUB_TOKEN` | 无 | GitHub 知识库同步认证 Token（将 API 限额从 60 次/小时提升至 5,000 次/小时） |
| `DEEPTUTOR_OPEN_BROWSER` | `1` | 设为 `0` 可禁用启动时自动打开浏览器（适合无界面 Linux 服务器） |

### 命令行 CLI 示例
```bash
./bin/deeptutor --version
./bin/deeptutor status
./bin/deeptutor kb list
```
