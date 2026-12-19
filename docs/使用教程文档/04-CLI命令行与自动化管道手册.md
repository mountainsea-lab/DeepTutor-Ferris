# 04｜DeepTutor-Rust 原生 CLI 命令行与自动化管道手册

原文中提到的 CLI 模式是高效构建个人学习流水的利器。**与原版 Python CLI 最大的不同在于**：
- **DeepTutor-Rust 原生 CLI（`deeptutor.exe` / `deeptutor`）直接读写本地数据目录、SQLite 索引与模型配置，无需先启动后端服务器即可独立运行**（冷启动仅数十毫秒）；
- 全部核心命令均支持 **`--json`** 参数，可与 PowerShell、Bash、`jq`、Python 等自由组合，实现**批量导入全学段教材、定时重建图谱、自动生成练习卷并导出 Word**。

---

## 一、原版文章命令 vs DeepTutor-Rust 真实命令对照表

如果你参考原文章中的命令，请使用下表右侧的 **DeepTutor-Rust 真实命令**（已对照 `crates/deeptutor-cli/src/main.rs` 逐条核验）：

| 文章中的原版示意命令 | DeepTutor-Rust 真实可用命令 | 说明 |
| :--- | :--- | :--- |
| `deeptutor kb add ./初三化学.pdf --name "九年级化学上"` | `deeptutor kb create "九年级化学上" --doc .\初三化学.pdf` | 创建知识库、拷贝 PDF 到 `raw/` 并立即完成解析与索引 |
| （需单独构建图谱时） | `deeptutor kb index "九年级化学上" --graph` | 增量同步 SQLite 索引并构建 LLM + 社区知识图谱 |
| `deeptutor kb search ...` | `deeptutor kb search "九年级化学上" "质量守恒定律" --provider graphrag --mode hybrid --rerank` | 支持 5 种引擎与 5 种检索模式及重排 |
| `deeptutor bot create ...` | 在 Web UI `/partners/new` 创建，CLI 用 `deeptutor partner list` 查看 | CLI 支持查看已配置的导师列表 |
| `deeptutor quiz generate "质量守恒定律" --count 10` | `deeptutor run deep_question "围绕质量守恒定律生成10道带解析练习题" --kb 九年级化学上 --language zh` | 通过统一能力引擎 `run` 调用出题能力并挂载知识库 |
| `deeptutor chat "请解释质量守恒定律..."` | `deeptutor run chat "请解释质量守恒定律，并用生活中的例子说明" --kb 九年级化学上 --language zh` | 支持 `--session <ID>` 延续历史对话 |
| `deeptutor memory view` | `deeptutor memory show` | 打印持久化 L3 学习者记忆 Markdown |

> **如何调用 `deeptutor`**：
> - 开发模式：`cargo run -p deeptutor-cli -- <子命令>`
> - 编译 Release 二进制后直接运行（推荐，毫秒级响应）：
>   ```powershell
>   cargo build --release -p deeptutor-cli
>   .\target\release\deeptutor.exe status
>   ```
> - 如需指定非默认的数据目录，任意子命令前均可加全局参数 `--home <路径>`。

---

## 二、全命令速查与实战示例

### 1. 系统状态、会话与记忆检查
```powershell
# 查看当前运行目录、已激活语言模型、模块状态
deeptutor status
deeptutor status --json

# 列出已启用模块
deeptutor module list

# 查看最近对话会话列表
deeptutor session list --limit 10

# 查看已配置的专属学科导师（Partners）
deeptutor partner list

# 查看 L3 持久化学习者画像与记忆
deeptutor memory show
```

### 2. 教材 PDF 解析预检（建库前验证文本质量）
在把几十本教材批量入库前，可先用 `parse` 验证单本 PDF 的解析引擎、页数、提取字数和文本效果：
```powershell
# 预览前 5000 字提取结果
deeptutor parse "D:\textbooks\人教版高中英语必修第一册.pdf" --max-chars 5000

# 输出完整 JSON（含 engine、format、pages、truncated、text）供脚本检查
deeptutor parse "D:\textbooks\人教版高中英语必修第一册.pdf" --max-chars 2000000 --json
```

### 3. 知识库管理与知识图谱构建
```powershell
# 列出本地全部知识库
deeptutor kb list
deeptutor kb list --json

# 新建知识库并一次性导入多本教材 PDF
deeptutor kb create "高中数学_人教A版" `
  --doc "D:\ChinaTextbook\高中\数学\必修第一册.pdf" `
  --doc "D:\ChinaTextbook\高中\数学\必修第二册.pdf"

# 增量更新检索索引 + 构建/刷新知识图谱与社区摘要（写入 rust_knowledge_graph.json）
deeptutor kb index "高中数学_人教A版" --graph --json
```

### 4. 多引擎知识库检索（支持 Rerank 重排）
```powershell
# 默认本地混合检索（BM25 + 向量 RRF）
deeptutor kb search "高中数学_人教A版" "导数与函数单调性" --top-k 5

# 使用知识图谱全局模式（适合总结整本书知识结构）
deeptutor kb search "高中数学_人教A版" "总结全册核心函数体系" `
  --provider graphrag --mode global --top-k 8 --rerank --json

# 使用 PageIndex 目录树模式（按教材章节标题层级检索）
deeptutor kb search "高中数学_人教A版" "三角恒等变换" --provider pageindex --top-k 5

# 使用已配置的外部 EdgeQuake 服务器检索
deeptutor kb search "高中数学_人教A版" "导数应用" --provider edgequake --mode hybrid --top-k 6
```

### 5. 调用 AI 导师六大能力（挂载知识库 + 跨轮记忆）
`deeptutor run <capability>` 支持 6 种原生能力：
- `chat`：日常教学对话与概念精讲
- `ask_questions`：苏格拉底式提问与互动自测
- `deep_solve`：深度解题与分步推导
- `deep_question`：按章节难度梯度自动出题与变式题生成
- `deep_research`：多源深度调研与专题综述
- `visualize`：概念图解与结构化可视化讲解

```powershell
# 1) 挂载教材对话讲解
deeptutor run chat "请结合课本讲清楚质量守恒定律的实验验证步骤和注意事项" `
  --kb 九年级化学上 --language zh

# 2) 自动出 10 道章节练习题并保存为 Markdown
deeptutor run deep_question "围绕人教版高中英语必修第一册 Unit 1 Teenage Life 生成10道阅读与语法练习题（含详细解析）" `
  --kb 英语教材 --language zh > .\unit1_quiz.md

# 3) 同时挂载多个知识库做跨册复习，并延续历史会话
deeptutor run deep_solve "结合导数与不等式两册内容，证明 e^x >= x + 1 并给出一道高考压轴变式" `
  --kb "高中数学必修一,高中数学选择性必修二" --session sess_001 --language zh
```

### 6. 配套学习效率工具（Word 导出 / 语音朗读 / 联网抓取）
```powershell
# 把生成的练习卷或学习笔记一键导出为标准 Word (.docx) 打印刷题
deeptutor docx-export .\unit1_quiz.md -o .\Unit1练习卷.docx --title "高中英语必修一 Unit 1 专项练习"

# 英语课文/范文转自然语音 MP3（原生 Edge TTS，免 API Key）
deeptutor tts "Good habits formed at youth make all the difference." `
  --voice en-US-AriaNeural --speed 0.95 -o .\quote.mp3

# 中文知识点转语音复习
deeptutor tts "质量守恒定律指出，参加化学反应的各物质的质量总和，等于反应后生成的各物质的质量总和。" `
  --voice zh-CN-XiaoxiaoNeural -o .\chemistry_note.mp3

# 提取 YouTube 公开课字幕用于整理笔记
deeptutor transcript "https://www.youtube.com/watch?v=VIDEO_ID" --lang zh,en

# 无 Key 网页搜索与公开文章转 Markdown
deeptutor search "人教版 高中物理 动量守恒 典型例题" --max-results 5
deeptutor fetch "https://example.com/article" --max-chars 15000
```

---

## 三、实用自动化脚本模板

### 脚本 1：Windows PowerShell 批量导入 ChinaTextbook 整个学科目录并构建图谱
```powershell
$Cli = "D:\opensource\DeepTutor-Rust\target\release\deeptutor.exe"
$TextbookDir = "D:\ChinaTextbook\高中\物理"
$KbName = "高中物理_全套"

# 收集目录下全部 PDF
$Pdfs = Get-ChildItem -Path $TextbookDir -Filter "*.pdf" -Recurse
if ($Pdfs.Count -eq 0) {
    Write-Error "未找到 PDF 文件：$TextbookDir"
    exit 1
}

# 构造 --doc 参数并创建知识库
$Args = @("kb", "create", $KbName)
foreach ($f in $Pdfs) {
    $Args += @("--doc", $f.FullName)
}
& $Cli @Args

# 构建完整 SQLite 索引 + LLM 知识图谱与社区摘要
& $Cli kb index $KbName --graph --json
```

### 脚本 2：每日复习自动出题 + 导出 Word 练习卷（PowerShell）
```powershell
$Cli = "D:\opensource\DeepTutor-Rust\target\release\deeptutor.exe"
$Date = Get-Date -Format "yyyyMMdd"
$MdOut = ".\每日复习_$Date.md"
$DocxOut = ".\每日复习_$Date.docx"

& $Cli run deep_question `
  "结合我的学习记忆与教材内容，围绕‘质量守恒定律与化学方程式配平’出 5 道中等难度练习题，附完整解答与易错点提示。" `
  --kb "九年级化学上" --language zh | Out-File -FilePath $MdOut -Encoding utf8

& $Cli docx-export $MdOut -o $DocxOut --title "初三化学每日专项练习 ($Date)"
Write-Host "已生成练习卷：$DocxOut"
```
