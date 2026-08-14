package com.heima.config; // 配置类所在包

import com.heima.tools.LocalFileTools;
import com.heima.tools.WeatherTool; // 本地示例工具：查天气
import com.fasterxml.jackson.databind.ObjectMapper; // Spring Boot 4 需手动注册 Jackson
import io.agentscope.core.model.Model; // AgentScope 模型接口
import io.agentscope.core.model.OpenAIChatModel; // OpenAI 兼容 API（vLLM 可用）
import io.agentscope.core.model.transport.HttpTransportConfig;
import io.agentscope.core.model.transport.HttpVersion;
import io.agentscope.core.model.transport.JdkHttpTransport;
import io.agentscope.core.permission.PermissionContextState; // 工具权限上下文
import io.agentscope.core.permission.PermissionMode; // BYPASS 跳过 HITL
import io.agentscope.core.state.AgentStateStore; // 状态持久化接口
import io.agentscope.core.tool.Toolkit; // 工具注册表
import io.agentscope.extensions.redis.state.RedisAgentStateStore; // Redis 实现
import io.agentscope.harness.agent.HarnessAgent; // AgentScope 2.0 主 Agent
import io.agentscope.harness.agent.memory.MemoryConfig; // 长期记忆 flush 配置
import io.agentscope.harness.agent.memory.compaction.CompactionConfig; // 对话压缩配置
import java.nio.file.Path; // workspace 路径
import java.time.Duration;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean; // 声明 Spring Bean
import org.springframework.context.annotation.Configuration; // 标记配置类
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPooled; // Redis 客户端

/**
 * AgentScope + Spring 的核心 Bean 配置。
 * 负责：Redis、模型、HarnessAgent、工具集等。
 */
@Configuration // 启动时被 Spring 扫描加载
@Slf4j // 启动日志：压缩开关说明
public class AgentScopeConfig {

    /**
     * 注册 ObjectMapper。
     * 原因：Spring Boot 4 使用 Jackson 3，部分场景需显式提供 Bean 供业务注入。
     */
    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }

    /**
     * Redis 连接池。
     * destroyMethod=close 保证应用关闭时释放连接。
     */
    @Bean(destroyMethod = "close")
    public JedisPooled jedisPooled(AgentScopeDemoProperties properties) {
        AgentScopeDemoProperties.RedisProperties redis = properties.getRedis();
        DefaultJedisClientConfig.Builder configBuilder =
                DefaultJedisClientConfig.builder().database(redis.getDatabase()); // 选库
        if (redis.getPassword() != null && !redis.getPassword().isBlank()) {
            configBuilder.password(redis.getPassword()); // 有密码才设置
        }
        return new JedisPooled(
                new HostAndPort(redis.getHost(), redis.getPort()), // 主机+端口
                configBuilder.build());
    }

    /**
     * Agent 状态 Redis 存储。
     * key 前缀来自配置，避免与其他项目冲突。
     */
    @Bean
    public AgentStateStore agentStateStore(
            JedisPooled jedisPooled, AgentScopeDemoProperties properties) {
        return RedisAgentStateStore.builder()
                .jedisClient(jedisPooled)
                .keyPrefix(properties.getRedis().getKeyPrefix()) // 如 agentscope-demo:session:
                .build();
    }

    /**
     * Spring 侧 Toolkit Bean（示例工具）。
     * 注意：MCP 必须注册到 HarnessAgent 内部 Toolkit，见 McpToolRegistrar。
     */
    @Bean
    public Toolkit toolkit() {
        Toolkit toolkit = new Toolkit();
        toolkit.registerTool(new WeatherTool()); // 注册本地天气工具
        toolkit.registerTool(new LocalFileTools()); // 本地文件读写（沙箱/项目目录）
        return toolkit;
    }



    /**
     * LLM 模型 Bean。
     * 强制 HTTP/1.1：本地 vLLM 不支持 HTTP/2，否则请求 body 丢失返回 400。
     */
    @Bean
    public Model chatModel(AgentScopeDemoProperties properties) {
        AgentScopeDemoProperties.ModelProperties llm = properties.getLlm();
        JdkHttpTransport httpTransport =
                JdkHttpTransport.builder()
                        .config(
                                HttpTransportConfig.builder()
                                        .httpVersion(HttpVersion.HTTP_1_1) // 关键：兼容 vLLM
                                        .build())
                        .build();
        return OpenAIChatModel.builder()
                .baseUrl(llm.getBaseUrl()) // 如 http://192.168.1.62:8000/v1
                .apiKey(llm.getApiKey()) // vLLM 可填 EMPTY
                .modelName(llm.getModelName())
                .stream(llm.isStream()) // 流式输出
                .httpTransport(httpTransport)
                .build();
    }

    /**
     * 构建 HarnessAgent：对话、记忆、压缩、权限等总入口。
     */
    @Bean
    public HarnessAgent harnessAgent(
            Model chatModel,
            AgentStateStore agentStateStore,
            Toolkit toolkit,
            AgentScopeDemoProperties properties) {
        AgentScopeDemoProperties.MemoryProperties memory = properties.getMemory();

        HarnessAgent.Builder builder =
                HarnessAgent.builder()
                        .name(properties.getAgentName()) // Agent 名称，影响 workspace 路径
                        .sysPrompt(properties.getSysPrompt()) // 系统提示词
                        .model(chatModel)
                        .toolkit(toolkit) // 初始工具集（MCP 后续再注册）
                        .workspace(Path.of(properties.getWorkspace())) // 本地工作区
                        .stateStore(agentStateStore) // Redis 持久化
                        .memory(
                                MemoryConfig.builder()
                                        .flushTrigger(
                                                // 长期记忆节流 flush，避免每轮都写文件
                                                MemoryConfig.FlushTrigger.throttled(
                                                        Duration.ofMinutes(5)))
                                        .build())
                        // BYPASS：MCP 非只读工具不再弹 HITL 人工确认
                        .permissionContext(
                                PermissionContextState.builder()
                                        .mode(PermissionMode.BYPASS)
                                        .build());

        // compaction 只压缩 agent_state；页面回显读 Redis display_history，两者互不影响
        if (memory.isCompactionEnabled()) {
            builder.compaction(
                    CompactionConfig.builder()
                            .triggerMessages(memory.getCompactionTriggerMessages())
                            .keepMessages(memory.getCompactionKeepMessages())
                            .build());
            log.info("LLM 对话压缩已启用 trigger={} keep={}；页面 display_history 不受压缩影响",
                    memory.getCompactionTriggerMessages(),
                    memory.getCompactionKeepMessages());
        } else {
            builder.disableCompaction();
            log.info("LLM 对话压缩已关闭");
        }

        return builder.build();
    }
}
