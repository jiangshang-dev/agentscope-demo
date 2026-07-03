package com.heima.config;

import com.heima.tools.WeatherTool;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.OpenAIChatModel;
import io.agentscope.core.model.transport.HttpTransportConfig;
import io.agentscope.core.model.transport.HttpVersion;
import io.agentscope.core.model.transport.JdkHttpTransport;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionMode;
import io.agentscope.core.state.AgentStateStore;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.extensions.redis.state.RedisAgentStateStore;
import io.agentscope.harness.agent.HarnessAgent;
import io.agentscope.harness.agent.memory.MemoryConfig;
import io.agentscope.harness.agent.memory.compaction.CompactionConfig;
import java.nio.file.Path;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPooled;

@Configuration
public class AgentScopeConfig {

    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }

    @Bean(destroyMethod = "close")
    public JedisPooled jedisPooled(AgentScopeDemoProperties properties) {
        AgentScopeDemoProperties.RedisProperties redis = properties.getRedis();
        DefaultJedisClientConfig.Builder configBuilder =
                DefaultJedisClientConfig.builder().database(redis.getDatabase());
        if (redis.getPassword() != null && !redis.getPassword().isBlank()) {
            configBuilder.password(redis.getPassword());
        }
        return new JedisPooled(
                new HostAndPort(redis.getHost(), redis.getPort()),
                configBuilder.build());
    }

    @Bean
    public AgentStateStore agentStateStore(
            JedisPooled jedisPooled, AgentScopeDemoProperties properties) {
        return RedisAgentStateStore.builder()
                .jedisClient(jedisPooled)
                .keyPrefix(properties.getRedis().getKeyPrefix())
                .build();
    }

    @Bean
    public Toolkit toolkit() {
        Toolkit toolkit = new Toolkit();
        toolkit.registerTool(new WeatherTool());
        return toolkit;
    }

    @Bean
    public Model chatModel(AgentScopeDemoProperties properties) {
        AgentScopeDemoProperties.ModelProperties llm = properties.getLlm();
        // 本地 vLLM 不支持 HTTP/2(h2c)，默认 HTTP/2 会导致请求体丢失并返回 400
        JdkHttpTransport httpTransport =
                JdkHttpTransport.builder()
                        .config(
                                HttpTransportConfig.builder()
                                        .httpVersion(HttpVersion.HTTP_1_1)
                                        .build())
                        .build();
        return OpenAIChatModel.builder()
                .baseUrl(llm.getBaseUrl())
                .apiKey(llm.getApiKey())
                .modelName(llm.getModelName())
                .stream(llm.isStream())
                .httpTransport(httpTransport)
                .build();
    }

    @Bean
    public HarnessAgent harnessAgent(
            Model chatModel,
            AgentStateStore agentStateStore,
            Toolkit toolkit,
            AgentScopeDemoProperties properties) {
        AgentScopeDemoProperties.MemoryProperties memory = properties.getMemory();

        return HarnessAgent.builder()
                .name(properties.getAgentName())
                .sysPrompt(properties.getSysPrompt())
                .model(chatModel)
                .toolkit(toolkit)
                .workspace(Path.of(properties.getWorkspace()))
                .stateStore(agentStateStore)
                .compaction(
                        CompactionConfig.builder()
                                .triggerMessages(memory.getCompactionTriggerMessages())
                                .keepMessages(memory.getCompactionKeepMessages())
                                .build())
                .memory(
                        MemoryConfig.builder()
                                .flushTrigger(
                                        MemoryConfig.FlushTrigger.throttled(Duration.ofMinutes(5)))
                                .build())
                .compaction(
                        CompactionConfig.builder()
                                .triggerMessages(10)     // 15 条触发
                                .keepMessages(5)        // 压缩后保留最近 10 条原文
                                .truncateArgs(CompactionConfig.TruncateArgsConfig.builder()
                                        .maxArgLength(2000)
                                        .build())
                                .build())
                // Demo 场景自动放行 MCP 等非只读工具，避免 HITL 暂停等待人工确认
                .permissionContext(
                        PermissionContextState.builder()
                                .mode(PermissionMode.BYPASS)
                                .build())
                .build();
    }
}
