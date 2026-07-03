package com.heima.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties; // 绑定 application.yml
import org.springframework.stereotype.Component;

/**
 * 绑定 agentscope.demo.* 配置项。
 * 通过 @ConfigurationProperties 自动映射 yaml 字段（kebab-case -> camelCase）。
 */
@Data // 生成 getter/setter 供配置注入
@Component // 注册为 Spring Bean
@ConfigurationProperties(prefix = "agentscope.demo") // 前缀与 application.yml 一致
public class AgentScopeDemoProperties {

    private ModelProperties llm = new ModelProperties(); // LLM 连接配置
    private String agentName = "assistant"; // Agent 名称，影响 workspace 子路径
    private String sysPrompt = "你是一个友好、专业的 AI 助手。"; // 默认系统提示词
    private String workspace = "./.agentscope/workspace"; // 本地工作区根目录
    private RedisProperties redis = new RedisProperties(); // Redis 连接
    private MemoryProperties memory = new MemoryProperties(); // 记忆与压缩
    private McpProperties mcp = new McpProperties(); // MCP 工具服务

    /** Redis 连接与 key 前缀 */
    @Data
    public static class RedisProperties {
        private String host = "localhost";
        private int port = 6379;
        private String password = "";
        private int database = 0;
        /** 会话状态 key 前缀，如 agentscope-demo:session: */
        private String keyPrefix = "agentscope-demo:session:";
    }

    /** OpenAI 兼容 LLM（vLLM / Ollama 等） */
    @Data
    public static class ModelProperties {
        /** 接口地址，vLLM 一般为 http://host:8000/v1 */
        private String baseUrl = "http://192.168.1.62:8000/v1";
        private String modelName = "/data/model/Qwen3.5-35B-A3B-GPTQ-Int4";
        /** 本地推理通常填 EMPTY */
        private String apiKey = "EMPTY";
        private boolean stream = true; // 是否流式
    }

    /** 记忆与对话压缩（压缩仅影响 agent_state，不影响 display_history） */
    @Data
    public static class MemoryProperties {
        /** true=压缩 agent_state；display_history 不受影响，页面始终完整 */
        private boolean compactionEnabled = true;
        /** 消息数超过此值触发压缩（仅 compactionEnabled=true） */
        private int compactionTriggerMessages = 30;
        /** 压缩后保留最近 N 条原文 */
        private int compactionKeepMessages = 10;
    }

    /** MCP SSE 工具服务 */
    @Data
    public static class McpProperties {
        private boolean enabled = true; // 是否连接 MCP
        private String name = "local-mcp"; // MCP 客户端名称
        private String url = "http://localhost:11100/sse"; // SSE 地址
        private int timeoutSeconds = 60; // 连接超时秒数
    }
}
