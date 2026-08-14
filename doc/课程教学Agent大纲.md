# AgentScope 智能体应用开发 — 课程教学大纲

> 配套工程：`agentscope-demo`  
> 技术栈：Java 21 · Spring Boot 4 · AgentScope 2.0（HarnessAgent）· Redis · MCP · SSE  
> 文档版本：v1.2 · 建议课时：18～28 学时（可按模块裁剪）  
> 更新说明：对齐意图路由、多 MCP ToolGroup、联网开关、思考侧栏与工具时间线；**补充本地文件访问（沙箱 / 完全 / 受限）、选择操作目录与 HITL 确认**

---

## 一、课程定位

本课程以可运行的 `agentscope-demo` 工程为主线，带领学员从零理解并掌握 **AgentScope 2.0 HarnessAgent** 在 Java / Spring Boot 中的落地方式，覆盖：

- 大模型接入（OpenAI 兼容 / 本地 vLLM 等）
- 本地工具与 **多 MCP** 远程工具（按意图激活 ToolGroup）
- **意图路由**：关键词规则 + 可选小模型分类，挂载对应 MCP
- 会话状态、双轨历史、对话压缩与长期记忆
- SSE 流式对话：思考过程、工具调用步骤、正式回答分区展示
- **本地文件访问**：沙箱 / 完全访问 / 受限访问；选择操作目录或本机文件；写完提示打开目录
- 权限模式、中断恢复、联网搜索开关等工程化细节

目标不是「只会调 API」，而是能独立搭建一套可演示、可扩展的 Agent 应用。

---

## 二、教学目标

### 知识目标

1. 理解 HarnessAgent 核心概念：Model、Toolkit、StateStore、Memory、Compaction、Permission。
2. 掌握 OpenAI 兼容协议接入本地 / 远程 LLM，以及 HTTP/1.1 等兼容性要点。
3. 区分本地 `@Tool` 与 MCP 工具；理解 **ToolGroup + EXTERNAL scope** 与「按意图激活」。
4. 理解「双轨存储」：`agent_state`（可压缩，给 LLM）与 `display_history`（不压缩，给 UI）。
5. 掌握 SSE 事件模型（思考 / 工具 / 正文 / 结束）与会话 CRUD。
6. 理解 Streamable HTTP MCP 与传统 SSE MCP 的差异及常见启动噪音（如 `Invalid SSE response`）。
7. 理解本地文件「访问范围」：沙箱（workspace/docs）、完全访问（操作目录内自动放行）、受限访问（写操作需确认）。

### 能力目标

1. 能独立配置并启动工程，完成「对话 + 意图路由 + 工具调用」演示。
2. 能在 `application-ai.yml` 中新增 MCP 服务与意图关键词，无需改核心业务代码。
3. 能解释并调优记忆压缩参数，排查「历史丢失 / 上下文过长」等问题。
4. 能阅读并扩展 `ChatService`、意图路由、前端思考侧栏与工具时间线。
5. 能演示「选择操作目录 → Agent 列出/读写目录内文件 → 打开目录查看」完整链路。

### 素质目标

培养「协议兼容、状态一致性、可观测性、按意图最小化挂载工具」等工程意识，形成从 Demo 到生产的改造思路。

---

## 三、先修要求

| 类别 | 要求 |
|------|------|
| 语言 / 框架 | Java 17+（本工程为 21）、Spring Boot 基础、Maven |
| 中间件 | Redis 基础操作；了解 HTTP / SSE |
| AI 基础 | 了解 Chat Completions、Tool Calling、System Prompt 概念 |
| 可选 | 接触过 MCP 或任意 Agent 框架更佳 |

---

## 四、环境与工程结构

### 4.1 运行依赖

- JDK 21
- Maven 3.9+
- Redis（默认 `localhost:6379`）
- OpenAI 兼容推理服务（见 `agentscope.demo.llm.*`）
- （可选）远端 MCP（ModelScope 等，见 `application-ai.yml` 中 `material.ai.mcp-servers`）

### 4.2 关键配置

#### `application.yml`（Agent 本体）

| 配置项 | 含义 | 环境变量示例 |
|--------|------|----------------|
| `agentscope.demo.llm.*` | 模型地址 / 名称 / API Key / 流式 | `LLM_BASE_URL`、`LLM_MODEL_NAME` |
| `agentscope.demo.redis.*` | Redis 与 session key 前缀 | `REDIS_HOST`、`REDIS_PORT` |
| `agentscope.demo.memory.*` | 压缩开关与阈值 | `COMPACTION_ENABLED` 等 |
| `agentscope.demo.workspace` | 本地工作区（JSONL 归档等） | `AGENTSCOPE_WORKSPACE` |
| `spring.config.import` | 引入 `application-ai.yml` | — |

> 说明：旧版单点 `agentscope.demo.mcp` / 本地 `localhost:11100` 已移除，改由 `application-ai.yml` 管理多 MCP。

#### `application-ai.yml`（意图 + 多 MCP）

| 配置项 | 含义 |
|--------|------|
| `material.ai.intent.enabled` | 是否启用意图路由 |
| `material.ai.intent.use-llm` | 规则未命中时是否用小模型做 JSON 分类 |
| `material.ai.intent.fallback-intent` | 默认意图（如 `chat`） |
| `material.ai.intent.keywords.*` | 各意图关键词表 |
| `material.ai.mcp-servers[]` | MCP 清单：`id` / `url` / `transport` / `intents` / `enabled` / `headers` |

Transport 约定：URL 含 `/mcp` → `streamable_http`；含 `/sse` → `sse`。

### 4.3 源码地图（建议课堂对照）

```
src/main/java/com/heima/
├── AgentscopeDemoApplication.java
├── config/
│   ├── AgentScopeConfig.java         # Model / Redis / HarnessAgent / Toolkit
│   ├── AgentScopeDemoProperties.java # agentscope.demo.* 绑定
│   ├── MaterialAiProperties.java     # material.ai.* 绑定（意图 + MCP 清单）
│   ├── McpToolRegistrar.java         # 启动后按清单注册多 MCP → ToolGroup(EXTERNAL)
│   └── McpToolCatalog.java           # MCP 状态目录（供 /api/tools）
├── constant/
│   └── IntentType.java               # 意图常量（与 yml key / intents 对齐）
├── router/
│   └── IntentRouter.java             # 关键词优先，可选 LLM 分类
├── access/
│   ├── AccessScope.java              # SANDBOX / FULL / RESTRICTED
│   └── WorkRootContext.java          # 按会话绑定工作根（供本地文件工具读取）
├── controller/
│   ├── ChatController.java           # 会话与 SSE（含 enableWebSearch、accessScope、confirm）
│   ├── LocalFileController.java      # 选目录 / 选文件 / 打开目录
│   └── ToolController.java           # GET /api/tools
├── service/
│   ├── ChatService.java              # 双轨历史、流式事件、工作根注入、受限 HITL
│   ├── IntentMcpActivator.java       # 本轮意图 → toolkit.setActiveGroups
│   ├── LocalFileService.java         # osascript 选目录/文件、打开访达
│   └── ToolService.java              # 聚合 Agent / MCP 工具视图
├── tools/
│   ├── LocalFileTools.java           # list/read/write/append/create_folder（限工作根）
│   └── WeatherTool.java              # 本地示例工具
├── dto / model
src/main/resources/
├── application.yml
├── application-ai.yml                # 意图关键词 + mcp-servers
└── static/index.html                 # 访问范围栏 + 思考侧栏 + 工具时间线
```

应用默认端口：**9001**，打开 `http://localhost:9001/` 即可使用页面。

---

## 五、教学进度安排

### 模块总览

| 模块 | 主题 | 建议学时 | 对应代码 / 能力 |
|------|------|----------|-----------------|
| M0 | 开课与架构鸟瞰 | 1～2 | 工程启动、双 yml 总览 |
| M1 | LLM 接入与 HarnessAgent | 2～3 | `AgentScopeConfig`、`OpenAIChatModel` |
| M2 | 本地工具开发 | 1～2 | `WeatherTool`、`Toolkit` |
| M2b | 本地文件访问（沙箱/完全/受限） | 1～2 | `AccessScope`、`LocalFileTools`、选操作目录、HITL |
| M3 | 多 MCP 与 ToolGroup | 2～3 | `McpToolRegistrar`、`/api/tools` |
| M4 | 意图路由与按需激活 | 2～3 | `IntentRouter`、`IntentMcpActivator` |
| M5 | 会话、SSE、思考侧栏与工具时间线 | 2～3 | `ChatService`、`index.html` |
| M6 | 双轨历史与记忆压缩 | 3～4 | Redis、JSONL、compaction |
| M7 | 权限、中断与工程化 | 2～3 | Permission、stop、HITL |
| M8 | 综合实验与考核 | 2～4 | 扩意图 / 扩 MCP / 前端 |

---

### 模块 0：开课与架构鸟瞰（1～2 学时）

**教学内容**

1. Agent 应用分层：接入层（HTTP/SSE）→ 业务层 → Agent 运行时 → 模型 / 工具 / 存储。
2. 本 Demo 数据流：

```
浏览器 → /api/chat/stream
      → IntentMcpActivator（识别意图、激活 MCP groups）
      → HarnessAgent.streamEvents
      → LLM / Tools
      → SSE（INTENT / THINKING_* / TOOL_* / TEXT_* / AGENT_END）
      → 左侧答案 + 右侧思考时间线
```

3. 依赖：`agentscope-harness`、`agentscope-extensions-redis`、Spring Web、Jedis。

**实践**

- 安装 JDK / Redis，配置 `LLM_*`，启动应用，页面发一条问候。
- 对照 `application.yml` 与 `application-ai.yml`，标出必须改的项。

**思考题**

- 为什么同时有 Redis 与本地 `workspace`？各自存什么？
- 为什么 MCP 清单单独放在 `application-ai.yml`？

---

### 模块 1：LLM 接入与 HarnessAgent（2～3 学时）

**教学内容**

1. `OpenAIChatModel`：`baseUrl` / `apiKey` / `modelName` / `stream`。
2. 传输层兼容：强制 **HTTP/1.1**（本地推理不支持 HTTP/2 时的常见坑）。
3. `HarnessAgent.builder()`：`name`、`sysPrompt`、`model`、`toolkit`、`workspace`、`stateStore`、`memory`、`compaction`、`permissionContext`。
4. `@ConfigurationProperties(prefix = "agentscope.demo")`。

**实践**

- 改系统提示词，观察风格变化。
- 开关 `stream`，对比体验。
- 故意用错误 `base-url`，读日志复盘。

**验收点**

- 能画出「配置 → Bean → HarnessAgent」装配关系。

---

### 模块 2：本地工具开发（1～2 学时）

**教学内容**

1. `@Tool` / `@ToolParam` 与描述对模型选工具的影响。
2. `Toolkit.registerTool`；schema 如何暴露给模型。
3. 示例：`WeatherTool.getWeather(city)`（与 MCP 天气工具并存时的选型讨论）。

**实践**

- 新增本地工具（当前时间 / 计算器 / 模拟库存）。
- 对话触发后，在右侧时间线观察「调用工具」步骤。

**验收点**

- 工具能被选中；参数正确；返回值进入后续推理。

---

### 模块 2b：本地文件访问 — 沙箱 / 完全 / 受限（1～2 学时）【新增】

**教学内容**

1. **三种访问范围**（页面分段控件，类似 Codex）

| 范围 | 工作根 | 权限 | 典型用途 |
|------|--------|------|----------|
| 📦 沙箱 `sandbox` | `workspace/docs` | 写操作自动放行（BYPASS） | 安全试写，不碰用户本机目录 |
| 💻 完全访问 `full` | 用户选定的**操作目录** | BYPASS | 在目录内 list / 读 / 写 / 新建 |
| 🔒 受限访问 `restricted` | 同上操作目录 | DEFAULT，写工具需确认 | 演示 HITL：`REQUIRE_USER_CONFIRM` → 允许/拒绝 |

2. **为何要「选择操作目录」**  
   浏览器 `<input type=file>` 拿不到本机绝对路径；服务与浏览器同机时，用系统对话框（macOS `osascript choose folder / choose file`）拿到真实路径，设为工作根。Agent 可遍历该目录全部文件并创建、改写。

3. **关键类与 API**

| 组件 | 职责 |
|------|------|
| `AccessScope` | 枚举三种范围 |
| `WorkRootContext` | 按 `userId+sessionId` 绑定工作根（避免 Reactor 切线程丢 ThreadLocal） |
| `LocalFileTools` | `list_files`（支持 recursive/pattern）、`read_text_file`、`write_text_file`、`append_text_file`、`create_folder`；路径禁止越界与敏感目录 |
| `LocalFileService` | 选目录 / 选文件 / 打开访达 |
| `LocalFileController` | `POST /api/local-files/pick-folder`、`/pick`、`/open` |
| `ChatService` | 流式参数 `accessScope` / `projectDir` / `localFiles`；消息注入工作根说明；受限模式不自动确认；`confirmPendingTools` |
| `index.html` | 访问范围栏、「选择操作目录」「选择本地文件」「打开目录」、受限确认条 |

4. **数据流（完全/受限）**

```
用户点「选择操作目录」→ POST /api/local-files/pick-folder → projectDir
     → GET /api/chat/stream?...&accessScope=full&projectDir=...
     → WorkRootContext.set + LocalFileTools 限根读写
     → 工具返回「请打开文件夹查看」→ 页面「打开目录」
```

受限额外：`REQUIRE_USER_CONFIRM` → 前端允许/拒绝 → `GET /api/chat/confirm?...&confirmed=`

5. **安全注意**：工作根外路径拒绝；拦截 `.ssh` / 私钥等敏感片段；演示环境需本机启动服务（弹窗在服务端机器弹出）。

**实践**

1. 沙箱：让 Agent「在 docs 写一个 hello.md」，点「打开目录」验证。
2. 完全访问：选一个空文件夹 →「列出目录所有文件」→「新建 notes.md 写入今日总结」→ 打开目录查看。
3. 受限访问：同样选目录后要求写文件，观察确认条；分别点允许与拒绝，对比结果。
4. （选做）只「选择本地文件」不选目录，确认会自动推断同目录为工作根。

**验收点**

- 能说清三种范围的工作根与权限差异。
- 能独立完成「选操作目录 → 读写 → 打开目录」演示。
- 能指出 `REQUIRE_USER_CONFIRM` 与 `/api/chat/confirm`（EventSource 须用 GET）的关系。

---

### 模块 3：多 MCP 与 ToolGroup（2～3 学时）

**教学内容**

1. MCP 概念：工具发现、Transport（SSE vs Streamable HTTP）。
2. **关键陷阱**：MCP 必须注册到 **Agent 内部 Toolkit**（`McpToolRegistrar` + `SmartInitializingSingleton`）。
3. 每个 MCP 一个 **ToolGroup**，`ToolGroupScope.EXTERNAL`，默认不激活。
4. `application-ai.yml` 清单驱动：`enabled` / `url` / `headers` / `timeout-seconds`。
5. ModelScope `/mcp`：POST 正常；SDK 额外 GET SSE 可能打出 `Invalid SSE response`，**listTools 成功即可忽略**。
6. `McpToolCatalog` 与 `GET /api/tools`：`mcpServers`、`connected`、工具清单、`activeGroups`。

**实践**

- 将某 MCP 设为 `enabled: false`，重启后对比 `/api/tools`。
- 新增一条 mcp-servers 配置（可用公开 MCP 或自建），验证注册日志。
- 阅读启动日志中的 group / tools 列表。

**验收点**

- 能说清「为何注册到 Spring 里的 Toolkit Bean 无效」。
- 能根据 catalog 判断某 MCP 是否就绪。

---

### 模块 4：意图路由与按需激活（2～3 学时）

**教学内容**

1. 为什么要按意图激活：避免把所有 MCP 工具一股脑暴露给模型（干扰选型、浪费上下文）。
2. `IntentType` 常量必须与 yml 的 keywords key、`mcp-servers[].intents` 一致。
3. `IntentRouter`：关键词规则优先；`use-llm=true` 时规则未命中再 JSON 分类。
4. `IntentMcpActivator`：`toolkit.setActiveGroups(...)`，并写入 `AgentState.toolContext.activatedGroups`。
5. 前端「联网搜索」开关 → `enableWebSearch=true` → 强制附加 `web_search` 意图。
6. SSE 首包 `INTENT` 事件：透出 intents / activeGroups，便于课堂演示。

**实践**

- 问「北京今天天气怎么样」，观察意图 hint 与是否调用 weather MCP。
- 打开联网开关再问时效性问题，确认挂载 `web_search`。
- 故意问闲聊，确认 fallback 为 `chat`、不激活业务 MCP。

**验收点**

- 能手写「用户话术 → 意图 → activeGroups → 可选工具」对照表。
- 能在 yml 中为新业务加一组 keywords + mcp-server。

---

### 模块 5：会话、SSE、思考侧栏与工具时间线（2～3 学时）

**教学内容**

1. REST API 一览（见附录 A）。
2. SSE 事件（`ChatService.toServerSentEvent`）：

| 事件 | 用途 |
|------|------|
| `INTENT` | 本轮意图与激活的 MCP groups |
| `THINKING_BLOCK_*` | 模型思考块（侧栏思考步骤） |
| `TEXT_BLOCK_*` | 正式正文（左侧答案；含 `<think>` 时拆分） |
| `TOOL_CALL_START/DELTA/END` | 调用工具 + 参数增量 |
| `TOOL_RESULT_START/TEXT_DELTA/END` | 执行中 / 结束（侧栏显示「xxx 执行完成」） |
| `AGENT_END` / `ERROR` | 正常结束 / 错误 |

3. 前端布局：左侧答案气泡 + 思考触发条；右侧时间线（思考 → 调用工具 → 参数 → 执行完成）。
4. 与生产前端（如 material-ui）对齐的要点：工具开始前把答案区推理冲进思考步骤；结果 JSON 不塞进时间线正文。
5. `RuntimeContext(userId, sessionId)` 与 Redis 键一致。

**实践**

- 用浏览器 Network / curl 抓完整 SSE，标出工具相关事件。
- 问天气，确认右侧出现「调用工具 weather_xxx」与参数块。
- 微调侧栏文案或样式。

**验收点**

- 能手写「创建会话 → 流式提问 → 拉历史」序列。
- 能解释为何只靠 `TEXT_BLOCK_DELTA` 不足以展示工具步骤。

---

### 模块 6：双轨历史与记忆压缩（3～4 学时）【重点】

**教学内容**

1. **双轨设计**
   - `agent_state`：LLM 上下文，可被 compaction 压缩。
   - `display_history`：页面回显，只追加、不压缩。
2. 为何需要双轨：压缩省 token ≠ UI 历史可丢。
3. Compaction：`triggerMessages`、`keepMessages`；`__compaction_summary__` 不对用户展示。
4. Workspace JSONL：`*.log.jsonl`；`source=full`；旧会话回填 display。
5. ReAct 多轮工具产生多条 assistant，回填时折叠为「一问一答」。
6. 内容清洗：思考块、工具占位行过滤。

**实践**

- 调低 `compaction-trigger-messages`，对比 `source=display` 与 `source=context`。
- 打开 `source=full`，观察归档结构。

**验收点**

- 能解释：压缩后页面为何仍完整、调试时该看哪条历史。

---

### 模块 7：权限、中断与工程化（2～3 学时）

**教学内容**

1. `PermissionMode.BYPASS`：跳过 HITL，避免 MCP 非只读工具卡住；**沙箱 / 完全访问**下本地文件写操作亦走 BYPASS。
2. **受限访问**走 `PermissionMode.DEFAULT`：真正接入前端确认 UI（见模块 2b），不再一律自动确认。
3. 残留 `ASKING` 工具：非受限模式可自动 `ConfirmResult` 恢复；受限模式等用户确认。
4. 停止生成：`interrupt` + 流式缓冲补写部分 assistant。
5. 中断占位句过滤；会话删除：interrupt + `agentStateStore.delete` + 清理 `WorkRootContext`。
6. 可观测：MCP 注册失败降级、工具调用开始/结束日志、流式失败 ERROR 事件。

**实践**

- 生成中途点「停止」，刷新确认已输出仍在。
- 模拟某 MCP URL 不可达，确认应用可启动且 catalog 标记失败。

**验收点**

- 能说明「停止」时为何需要 `StreamSessionBuffer` 与 `doFinally`。

---

### 模块 8：综合实验与考核（2～4 学时）

**实验选题（任选其一或组合）**

1. **意图 + MCP 扩展**：新增 1 个意图、一组关键词、1 个 mcp-server，完成指定问答场景。
2. **本地工具扩展**：新增 2 个本地工具，并在时间线中正确展示调用步骤。
3. **记忆策略实验**：对比开/关压缩在长对话下的 token / 体验，提交简要报告。
4. **多用户隔离**：不同 `userId` 验证隔离，补充简单鉴权方案（设计即可）。
5. **前端增强**：展示 MCP 连接状态、当前 activeGroups、工具入参高亮（对接 `/api/tools` 与 SSE）。
6. **本地文件访问扩展**（模块 2b）：为 `list_files` 增加忽略规则，或增加「清除操作目录」后的二次确认文案。

**提交物**

- 可运行代码（或 diff）
- 5～10 分钟演示脚本
- 架构说明（1 页）：意图路由 + 数据流 + 存储分工

---

## 六、考核建议

| 维度 | 权重 | 说明 |
|------|------|------|
| 课堂实践完成度 | 30% | 各模块验收点 |
| 综合实验 | 40% | 功能正确、设计合理 |
| 原理理解 | 20% | 双轨历史、意图激活、MCP 注册、SSE 事件 |
| 文档与演示 | 10% | 清晰、可复现 |

---

## 七、课堂演示脚本（建议 15～20 分钟）

1. 启动 Redis、LLM，启动 `agentscope-demo`；打开 `http://localhost:9001/`。
2. 调用 `GET /api/tools`，展示 `mcpServers` 连接状态与工具清单。
3. 新建会话，普通闲聊（验证流式 + 思考侧栏）。
4. 问「北京今天天气怎么样」：
   - 观察意图 hint：`weather` → MCP `weather`
   - 右侧时间线：思考 → **调用工具** → 参数 → **执行完成** → 左侧正式回答
5. 打开「联网搜索」，再问一条需要检索的问题，确认强制挂载 `web_search`。
6. 问车票 / 情感类话术（若对应 MCP `enabled: true`），演示多意图切换。
7. 多轮后对比 `history?source=display` 与 `source=context`，讲双轨与压缩。
8. 生成中途停止，刷新验证部分回复保留。
9. **本地文件（新增）**：切到「完全访问」→「选择操作目录」→ 让 Agent 列出文件并新建一份 md →「打开目录」查看；再切「受限访问」演示允许/拒绝写操作。

---

## 八、常见问题（教学 FAQ）

1. **对话 400 / 无响应**  
   检查 LLM `base-url`、模型名，以及是否强制 HTTP/1.1。

2. **MCP 工具对话里从不调用**  
   - `/api/tools` 中该 `serverId` 是否 `connected: true`  
   - 本轮意图是否激活了对应 group（看 INTENT 事件 / 日志）  
   - sys-prompt 是否引导调用已激活 MCP  
   - 材料类工具已从本 Demo 移除，需用天气 / 搜索 / 12306 等现有意图验证

3. **启动日志出现 `Invalid SSE response` / GET `/mcp`**  
   ModelScope Streamable HTTP 常见现象：initialize 的 POST 成功后，SDK 再 GET 做 out-of-band 流；远端返回 JSON 而非 SSE。只要 listTools / 注册成功即可忽略。

4. **前端提示「web_search MCP 未就绪」**  
   确认 `application-ai.yml` 中 `web_search` 的 `enabled: true` 且 URL 可用，重启后再查 `/api/tools`。

5. **有工具事件但侧栏不像「按步骤调用」**  
   前端须处理 `TOOL_CALL_*` / `TOOL_RESULT_*`；结果 JSON 不应整段塞进步骤正文；`TOOL_RESULT_END` 应显示「xxx 执行完成」。

6. **页面历史变短 / 对不上**  
   UI 读 `display_history`；不要直接把压缩后的 `agent_state` 当展示源。

7. **工具调用卡死无回复**  
   检查是否仍为需人工确认的权限模式；沙箱/完全访问使用 `BYPASS`；受限访问须点「允许」或走 `/api/chat/confirm`。

8. **停止后内容丢失**  
   对照 `ChatService` 缓冲与 `flushPartialAssistantReply` 排查。

9. **选择操作目录无弹窗 / 失败**（新增）  
   确认 Spring Boot 跑在本机 macOS；浏览器与服务同机；系统允许自动化弹窗；看服务端日志「系统选文件夹失败」。

10. **Agent 写到了错误目录**（新增）  
    核对页面是否已选操作目录（`projectDir`）、流式 URL 是否带上 `accessScope` / `projectDir`；看消息附加的「当前工作根」与 `WorkRootContext`。

---

## 九、扩展学习方向

- 生产级鉴权、限流、多租户 Redis 前缀  
- HITL 真正接入前端确认 UI：受限访问已演示 `REQUIRE_USER_CONFIRM`；可扩展规则粒度（按工具名 / 路径）  
- 意图路由改为 embedding / 分类服务，与业务中台对齐  
- 工具结果结构化卡片（天气、车票）而非纯 Markdown  
- Agent 评测：工具选择准确率、意图命中率、长对话一致性  

---

## 十、参考资料

- 本仓库源码与注释（优先 `AgentScopeConfig`、`McpToolRegistrar`、`IntentRouter`、`IntentMcpActivator`、`ChatService`、`LocalFileTools`、`LocalFileService`、`static/index.html`）
- AgentScope 官方文档（HarnessAgent / Tool / MCP / Memory / ToolGroup）
- MCP 规范（SSE Transport、Streamable HTTP、Tools）
- Spring WebFlux / SSE（`ServerSentEvent`、`text/event-stream`）

---

## 附录 A：API 速查

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/sessions?userId=` | 创建会话 |
| GET | `/api/sessions?userId=` | 会话列表 |
| GET | `/api/sessions/history?userId=&sessionId=&source=` | 历史（auto/display/context/full） |
| GET | `/api/chat/stream?userId=&sessionId=&message=&enableWebSearch=&accessScope=&projectDir=&localFiles=` | SSE 流式对话；`accessScope`=sandbox\|full\|restricted；`projectDir` 为操作目录 |
| GET | `/api/chat/confirm?userId=&sessionId=&confirmed=&projectDir=` | 受限访问下确认/拒绝挂起工具并继续流式（EventSource 须 GET） |
| POST | `/api/chat/stop` | Body: `{userId, sessionId}` |
| DELETE | `/api/sessions?userId=&sessionId=` | 删除会话 |
| GET | `/api/tools` | Agent + 多 MCP 连接状态、工具清单、activeGroups |
| POST | `/api/local-files/pick-folder` | 系统对话框选择**操作目录**（工作根） |
| POST | `/api/local-files/pick` | 系统对话框选择本机文件（并推断同目录为工作根） |
| POST | `/api/local-files/open?path=` | 打开目录；`path` 空则打开沙箱 docs |
| POST | `/api/local-files/sandbox-docs` | 查询沙箱 docs 绝对路径 |

统一响应包装：`{ code, message, data }`（`code=0` 成功）。

## 附录 B：建议板书关键词

`HarnessAgent` · `OpenAIChatModel` · `Toolkit` · `ToolGroup` · `EXTERNAL` · `@Tool` · `MCP` · `streamable_http` · `IntentRouter` · `IntentMcpActivator` · `activeGroups` · `RedisAgentStateStore` · `agent_state` · `display_history` · `Compaction` · `SSE` · `THINKING_*` · `TOOL_CALL_*` · `PermissionMode.BYPASS` · `PermissionMode.DEFAULT` · `AccessScope` · `WorkRootContext` · `LocalFileTools` · `REQUIRE_USER_CONFIRM` · `interrupt` · `enableWebSearch` · `projectDir`

## 附录 C：意图 ↔ MCP 对照（以当前 yml 为准，课堂可现场改）

| 意图 | 典型话术 | MCP id（需 enabled） |
|------|----------|----------------------|
| `weather` | 天气、气温、下雨 | `weather` |
| `web_search` | 搜索、最新消息；或前端联网开关 | `web_search` |
| `web_12306` | 火车票、高铁票 | `web_12306` |
| `love` | 桃花星、配偶星、情感模式 | `love` |
| `tianyancha` / `bazi` | 工商 / 八字（示例配置，默认可能关闭） | 对应 id |
| `chat` | 闲聊、无规则命中 | 无业务 MCP |
