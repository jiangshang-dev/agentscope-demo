# AgentScope Demo

![Java](https://img.shields.io/badge/Java-21-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.0.2-6DB33F)
![AgentScope](https://img.shields.io/badge/AgentScope-2.0.0--RC4-4B6EF5)
![Redis](https://img.shields.io/badge/Redis-6%2B-DC382D)
![License](https://img.shields.io/badge/License-MIT-blue)

基于 Spring Boot 4 与 AgentScope Java 2.0（HarnessAgent）构建的智能对话应用示例，包含完整的前后端实现：意图识别、MCP 工具按需加载、SSE 流式输出、思考过程与工具调用可视化、多会话管理、生成中断与历史编辑。

项目的重点不在"接入大模型"，而在于把对话系统落地时绕不开的三个问题处理清楚：

- **工具爆炸**：意图路由先行，只向模型暴露本轮需要的 MCP 工具；
- **上下文压缩**：模型上下文可压缩，用户可见历史不可压缩，两者分离存储；
- **生成中断**：用户停止生成时，已输出的内容必须完整落盘。

---

## 目录

- [项目简介](#项目简介)
- [功能特性](#功能特性)
- [架构设计](#架构设计)
- [技术栈](#技术栈)
- [快速开始](#快速开始)
- [配置说明](#配置说明)
- [接口文档](#接口文档)
- [核心实现](#核心实现)
- [项目结构](#项目结构)
- [常见问题](#常见问题)
- [已知限制](#已知限制)
- [Roadmap](#roadmap)
- [参与贡献](#参与贡献)
- [支持项目](#支持项目)
- [License](#license)

---

## 项目简介

AgentScope Java 2.0 提供了 `HarnessAgent`、ToolGroup、状态存储、上下文压缩等能力，但官方示例多停留在单轮调用的层面。本项目把这些能力组合成一个可运行、可扩展的对话应用，并补齐了实际使用中需要的工程细节：

- 会话状态持久化到 Redis，服务重启不丢上下文；
- 意图识别与 MCP 工具注册解耦，新增工具只需改配置；
- 前端为单文件原生实现，无需构建工具即可二次开发。

## 功能特性

| 能力 | 说明 |
| --- | --- |
| 意图路由 | 关键词规则优先匹配，未命中时回落到小模型 JSON 分类，失败回落到 `chat` |
| MCP 按需激活 | 每个 MCP 服务注册为独立 ToolGroup，默认不激活，按意图动态挂载 |
| 流式对话 | AgentScope 事件逐条转为 SSE，支持文本增量、思考过程、工具调用参数与结果 |
| 双轨历史 | `agent_state` 供模型使用、可被压缩；`display_history` 供页面回显、只追加 |
| 中断恢复 | 停止生成时中断 Agent 并补写已输出片段，过滤框架插入的中断占位语 |
| 历史编辑 | 支持按条数截断历史，并据此重建模型上下文，实现"修改后重新提问" |
| 多路 Provider | 默认走 HarnessAgent，可切换本地 Dify 知识库与面试题库两条旁路 |
| 会话管理 | 创建、列表、查询、删除会话，标题取首条用户消息 |

## 架构设计

```mermaid
flowchart LR
    UI["浏览器<br/>static/index.html"] -->|"GET /api/chat/stream"| C["ChatController"]
    C --> S["ChatService"]
    S --> A["IntentMcpActivator"]
    A --> R["IntentRouter<br/>规则匹配 → LLM 兜底"]
    A --> G1["McpToolRegistrar<br/>按意图激活 ToolGroup"]
    S --> H["HarnessAgent"]
    G1 --> H
    H --> M["LLM<br/>OpenAI 兼容接口"]
    H --> T["MCP Servers<br/>weather / material / ..."]
    S --> DB[("Redis<br/>agent_state + display_history")]
    S -->|"provider=dify"| D["DifyChatClient"]
    S -->|"provider=interview"| I["InterviewChatClient"]
```

一次对话请求的处理顺序：

1. 前端建立 SSE 连接，携带 `userId`、`sessionId`、`message`；
2. `IntentRouter` 识别意图，`IntentMcpActivator` 激活对应 ToolGroup 并写入 `AgentState`；
3. 推送 `INTENT` 事件，随后调用 `HarnessAgent.streamEvents()`；
4. 事件被转换为 SSE 逐条下发，文本增量同时写入内存缓冲；
5. 流结束或中断后，补写 `display_history` 与 `agent_state`，持久化至 Redis。

## 技术栈

| 组件 | 版本 | 说明 |
| --- | --- | --- |
| JDK | 21 | 使用 record、switch 模式匹配等特性 |
| Spring Boot | 4.0.2 | Web、SSE（Reactor `Flux`） |
| AgentScope Java | 2.0.0-RC4 | `agentscope-harness`、`agentscope-extensions-redis` |
| Jedis | 5.2.0 | Redis 连接池 |
| Lombok | 随 Spring Boot 管理 | 构造器注入与日志 |
| 前端 | 原生 HTML / CSS / JS | 单文件，无构建步骤 |

模型侧采用 OpenAI 兼容协议，vLLM、Ollama、LM Studio 及主流云服务均可直接接入，只需调整 `base-url` 与模型名。

## 快速开始

### 环境要求

- JDK 21 及以上
- Maven 3.9 及以上
- Redis 6 及以上
- 一个可用的 OpenAI 兼容模型服务

### 运行步骤

```bash
# 1. 启动 Redis
redis-server

# 2. 配置模型服务
export LLM_BASE_URL=http://127.0.0.1:1234/v1
export LLM_MODEL_NAME=your-model-name
export LLM_API_KEY=EMPTY

# 3. 启动应用
mvn spring-boot:run
```

启动完成后访问 <http://localhost:9001>。

打包运行：

```bash
mvn clean package -DskipTests
java -jar target/agentscope-demo-1.0-SNAPSHOT.jar
```

> 仓库内的默认 `LLM_BASE_URL` 为开发者本地网络地址，直接运行大概率无法连接，请务必通过环境变量覆盖。`application-ai.yml` 中的 MCP 地址与 Access Token 仅为调试示例，可能随时失效，公开部署前请替换为自己的配置，并避免将真实密钥提交至仓库。

## 配置说明

### 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `LLM_BASE_URL` | `http://192.168.3.35:1234/v1` | 模型服务地址（OpenAI 兼容） |
| `LLM_MODEL_NAME` | `google/gemma-4-26b-a4b-qat` | 模型名称 |
| `LLM_API_KEY` | 无 | vLLM 场景可填 `EMPTY` |
| `REDIS_HOST` | `localhost` | Redis 地址 |
| `REDIS_PORT` | `6379` | Redis 端口 |
| `REDIS_PASSWORD` | 空 | Redis 密码 |
| `REDIS_DATABASE` | `0` | Redis 库索引 |
| `REDIS_KEY_PREFIX` | `agentscope-demo:session:` | 会话键前缀 |
| `AGENTSCOPE_WORKSPACE` | `./.agentscope/workspace` | Agent 工作区，会话 JSONL 归档位置 |
| `COMPACTION_ENABLED` | `true` | 是否启用上下文压缩 |
| `COMPACTION_TRIGGER_MESSAGES` | `10` | 触发压缩的消息条数 |
| `COMPACTION_KEEP_MESSAGES` | `5` | 压缩后保留的消息条数 |
| `DIFY_ENABLED` | `true` | 是否启用 Dify 旁路 |
| `DIFY_BASE_URL` | `http://127.0.0.1/v1` | Dify 服务地址 |
| `DIFY_API_KEY` | 无 | Dify 应用 Key |

### MCP 服务配置

新增 MCP 服务无需修改 Java 代码，在 `application-ai.yml` 的 `mcp-servers` 下追加配置即可：

```yaml
agentscope:
  ai:
    intent:
      keywords:
        weather:
          - 天气
          - 气温
          - 降雨
    mcp-servers:
      - id: weather                       # ToolGroup 标识，需与 intents 对应
        name: weather-mcp
        intents: [weather]                # 命中这些意图时才激活该组
        transport: streamable_http        # 或 sse
        url: https://your-mcp-server/mcp
        enabled: true
        timeout-seconds: 60
        headers:
          Authorization: Bearer ${YOUR_TOKEN}
```

传输方式的判定规则：

- URL 以 `/sse` 结尾时使用 SSE 传输；
- URL 以 `/mcp` 结尾或显式配置 `streamable_http` 时使用 Streamable HTTP。

两者写反会导致握手阶段持续失败，排查时优先确认这里。

## 接口文档

### 会话

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/sessions?userId=` | 创建会话，仅生成 `sessionId`，不写入存储 |
| `GET` | `/api/sessions?userId=` | 查询该用户的会话列表 |
| `GET` | `/api/sessions/history?userId=&sessionId=&source=` | 查询历史，`source` 支持 `display`、`full`、`context`、`auto` |
| `DELETE` | `/api/sessions?userId=&sessionId=` | 删除会话及 Redis 中的全部状态 |

`source` 参数含义：

| 取值 | 数据来源 | 用途 |
| --- | --- | --- |
| `display` / `auto` | Redis `display_history` | 页面回显，不受压缩影响 |
| `full` | 工作区 JSONL 归档 | 查看原始消息，含思考块 |
| `context` | Redis `agent_state` | 调试模型上下文，可观察压缩结果 |

### 对话

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/chat/stream` | SSE 流式对话，参数：`userId`、`sessionId`、`message`、`enableWebSearch`、`provider` |
| `POST` | `/api/chat/stop` | 停止生成，请求体 `{ "userId": "...", "sessionId": "..." }` |
| `POST` | `/api/chat/truncate` | 截断历史，请求体 `{ "userId": "...", "sessionId": "...", "keepCount": 4 }` |
| `GET` | `/api/tools` | 查看已注册的 MCP 服务、工具清单与当前可见工具 |

`provider` 可选值：`agentscope`（默认）、`dify`、`interview`。

### SSE 事件

| 事件 | 说明 |
| --- | --- |
| `INTENT` | 本轮命中的意图、激活的 ToolGroup、联网开关状态 |
| `TEXT_BLOCK_DELTA` | 正文增量，`delta` 字段为片段内容 |
| `THINKING_BLOCK_START` / `DELTA` / `END` | 思考过程，按 `blockId` 合并 |
| `TOOL_CALL_START` / `DELTA` / `END` | 工具调用及参数增量，按 `toolCallId` 合并 |
| `TOOL_RESULT_START` / `TEXT_DELTA` / `END` | 工具返回结果，超长内容会被截断并标记 `truncated` |
| `AGENT_END` | 本轮生成结束 |
| `ERROR` | 异常信息，SSE 连接不会直接断开 |

### 调用示例

```bash
# 创建会话
curl -X POST "http://localhost:9001/api/sessions?userId=demo-user"

# 流式对话（-N 关闭 curl 缓冲）
curl -N "http://localhost:9001/api/chat/stream?userId=demo-user&sessionId=<sessionId>&message=北京今天天气怎么样"
```

## 核心实现

### 意图路由

纯 LLM 分类稳定，但每轮都多一次模型往返，首字延迟明显；纯关键词匹配快，但容易漏。因此采用"规则优先、LLM 兜底"的策略：

1. 关键词表命中即返回，命中多个意图时全部返回；
2. 未命中且开启 `use-llm` 时，调用模型输出 `{"intents": [...], "reason": "..."}`；
3. 解析失败或超时，回落到 `fallback-intent`（默认 `chat`）。

关键词建议使用用户实际会输入的口语短词（如"算命""排盘""八字"），而非书面描述，可显著提升命中率。

### MCP 按需激活

启动阶段由 `McpToolRegistrar` 完成注册：

- 每个 MCP 服务创建独立 ToolGroup，作用域为 `EXTERNAL`，默认不激活；
- 注册前做轻量探测：SSE 地址测端口连通性，Streamable HTTP 发一次 `initialize`，返回 404 或 `record not found` 则跳过；
- 单个服务注册失败只记录日志，不影响应用启动。

对话阶段由 `IntentMcpActivator` 激活：调用 `toolkit.setActiveGroups()`，并将激活结果写入 `AgentState.toolContext`，确保本轮请求中模型可见的工具与意图一致。

### 双轨会话历史

启用 `compaction` 后，模型上下文会被摘要替换，早期对话在 `agent_state` 中不复存在。若页面回显直接读取上下文，用户会看到历史"消失"。因此拆成两份存储：

| 键 | 用途 | 是否压缩 | 写入时机 |
| --- | --- | --- | --- |
| `agent_state` | 模型上下文 | 是 | 流结束、中断、截断后 |
| `display_history` | 页面历史 | 否 | 用户消息即时写入，回复结束后追加 |

旧会话若没有 `display_history`，首次查询时会从 JSONL 归档回填一次。

### 中断与恢复

`interrupt` 为异步操作，框架往往来不及把已生成内容写入上下文。因此每轮流式对话维护一个内存缓冲：

- 收到 `TEXT_BLOCK_DELTA` 即追加；
- `doFinally` 中若未收到 `AGENT_END`，手动补写上下文与展示历史；
- 过滤框架插入的 `I noticed that you have interrupted me` 占位语；
- 截断（`truncate`）时丢弃对应缓冲，避免半成品回写覆盖已裁剪的历史。

## 项目结构

```
agentscope-demo/
├── doc/                                  设计与教学文档
├── src/main/java/com/heima/
│   ├── config/
│   │   ├── AgentScopeConfig.java         模型、Redis、HarnessAgent 装配
│   │   ├── McpToolRegistrar.java         MCP 注册与 ToolGroup 管理
│   │   ├── McpToolCatalog.java           工具清单缓存
│   │   └── *Properties.java              配置绑定
│   ├── router/IntentRouter.java          意图识别（规则 + LLM）
│   ├── service/
│   │   ├── ChatService.java              会话、SSE、双轨历史、中断处理
│   │   ├── IntentMcpActivator.java       意图到 ToolGroup 的映射与激活
│   │   ├── DifyChatClient.java           Dify 旁路
│   │   └── InterviewChatClient.java      面试题库旁路
│   ├── controller/                       REST 与 SSE 接口
│   ├── tools/WeatherTool.java            本地工具示例
│   ├── dto/ model/ constant/             传输对象、模型与常量
│   └── AgentscopeDemoApplication.java    启动类
├── src/main/resources/
│   ├── application.yml                   主配置
│   ├── application-ai.yml                意图关键词与 MCP 清单
│   └── static/index.html                 前端单文件实现
└── pom.xml
```

## 常见问题

**模型请求返回 400，且请求体为空**

JDK `HttpClient` 默认使用 HTTP/2，部分 vLLM 部署不支持，会导致请求体丢失。项目已在 `AgentScopeConfig#chatModel` 中显式指定 `HTTP_1_1`，自建模型服务时同样建议保持该配置。

**启动日志出现 `Invalid SSE response`**

ModelScope 等平台的 `/mcp` 为 Streamable HTTP，SDK 在初始化后会额外发起一次 GET 请求建立流。服务端返回 JSON 而非 SSE 时会打印该日志。只要 `listTools` 成功、工具注册完成，可以忽略。

**MCP 服务没有注册成功**

查看启动日志中的 `跳过 MCP` 与 `MCP 注册失败` 记录，常见原因为地址不可达、Token 失效、返回 404，或 `Authorization` 仍为未解析的 `${...}` 占位符。

**页面刷新后历史为空**

确认 Redis 中该会话的 `display_history` 是否存在；若会话由旧版本产生，历史会从 JSONL 归档回填，可检查 `AGENTSCOPE_WORKSPACE` 路径是否正确。

**流式输出变成"攒一批一次性返回"**

通常由反向代理缓冲导致。nginx 需配置 `proxy_buffering off;`，并适当调大 `proxy_read_timeout`。

## 已知限制

- **Toolkit 为共享实例**：多会话并发的不同意图可能互相覆盖 ToolGroup，多用户场景需按会话隔离 Toolkit；
- **不支持断线重连**：页面刷新可恢复历史内容，但不会续接正在生成的回复；
- **工具描述全量注入**：工具数量较多时 prompt 体积明显上升，需要引入二次检索或摘要；
- **无鉴权机制**：`userId` 由前端传入，未做身份校验，生产环境需自行补充。

## Roadmap

- [ ] 按会话隔离 Toolkit，支持多用户并发
- [ ] SSE 断线重连与生成状态恢复
- [ ] MCP 工具描述的按需检索与裁剪
- [ ] 对话历史的导出与回放
- [ ] 补充单元测试与集成测试

## 参与贡献

1. Fork 本仓库并创建特性分支：`git checkout -b feature/your-feature`；
2. 提交前确保 `mvn clean package` 通过；
3. 提交 Pull Request，并在描述中说明改动动机与验证方式。

提交 Issue 时请附上版本信息、完整报错日志与复现步骤，便于快速定位。

## 支持项目

这个仓库里的实现细节，多数是在官方文档之外反复试错得来的，排查过程已整理在 [核心实现](#核心实现) 与 [常见问题](#常见问题) 两节。如果它帮你省下了时间，欢迎点一个 **Star**，这也是项目持续维护的主要反馈来源。

[![Star History Chart](https://api.star-history.com/svg?repos=YOUR_GITHUB_ID/agentscope-demo&type=Date)](https://star-history.com/#YOUR_GITHUB_ID/agentscope-demo&Date)

> 上图请将 `YOUR_GITHUB_ID` 替换为实际仓库地址后再提交。

使用与转载约定：

- 允许自由使用、修改、商用，无需事先告知；
- 二次分发或基于本项目撰写文章、课程时，请保留原仓库链接；
- 请勿删除出处后以原创名义发布。

## License

本项目基于 [MIT License](LICENSE) 开源。
