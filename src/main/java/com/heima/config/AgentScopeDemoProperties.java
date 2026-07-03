package com.heima.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "agentscope.demo")
public class AgentScopeDemoProperties {

    private ModelProperties llm = new ModelProperties();
    private String agentName = "assistant";
    private String sysPrompt = "你是一个友好、专业的 AI 助手。";
    private String workspace = "./.agentscope/workspace";
    private RedisProperties redis = new RedisProperties();
    private MemoryProperties memory = new MemoryProperties();
    private McpProperties mcp = new McpProperties();

    @Data
    public static class RedisProperties {
        private String host = "localhost";
        private int port = 6379;
        private String password = "";
        private int database = 0;
        private String keyPrefix = "agentscope-demo:session:";
    }

    @Data
    public static class ModelProperties {
        /** OpenAI 兼容接口地址，vLLM 一般为 http://host:8000/v1 */
        private String baseUrl = "http://192.168.1.62:8000/v1";
        private String modelName = "/data/model/Qwen3.5-35B-A3B-GPTQ-Int4";
        /** 本地推理服务通常无需真实 key */
        private String apiKey = "EMPTY";
        private boolean stream = true;
    }

    @Data
    public static class MemoryProperties {
        private int compactionTriggerMessages = 30;
        private int compactionKeepMessages = 10;
    }

    @Data
    public static class McpProperties {
        private boolean enabled = true;
        private String name = "local-mcp";
        private String url = "http://localhost:11100/sse";
        private int timeoutSeconds = 60;
    }
}
