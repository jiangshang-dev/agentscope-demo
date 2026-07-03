package com.heima.config; // MCP 注册相关配置

import io.agentscope.core.tool.Toolkit;
import io.agentscope.core.tool.mcp.McpClientBuilder; // 构建 MCP SSE 客户端
import io.agentscope.core.tool.mcp.McpClientWrapper;
import io.agentscope.harness.agent.HarnessAgent;
import io.modelcontextprotocol.spec.McpSchema; // MCP 工具 schema
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.SmartInitializingSingleton; // 所有 Bean 就绪后回调
import org.springframework.stereotype.Component;

/**
 * 应用启动完成后，连接 MCP SSE 服务并注册工具到 HarnessAgent。
 * <p>必须在 afterSingletonsInstantiated 里注册，因为 HarnessAgent build 时会 copy Toolkit，
 * 注册到 Spring 的 Toolkit Bean 无效。
 */
@Slf4j
@Component // Spring 组件
@RequiredArgsConstructor
public class McpToolRegistrar implements SmartInitializingSingleton {

    private final HarnessAgent harnessAgent; // 注册目标
    private final McpToolCatalog mcpToolCatalog; // 记录 MCP 状态供 /api/tools 查询
    private final AgentScopeDemoProperties properties;

    /** 所有单例 Bean 初始化完成后执行 */
    @Override
    public void afterSingletonsInstantiated() {
        AgentScopeDemoProperties.McpProperties mcp = properties.getMcp();
        if (!mcp.isEnabled()) {
            log.info("MCP 工具未启用");
            mcpToolCatalog.markFailure(mcp.getUrl(), "MCP 未启用");
            return; // 配置关闭则跳过
        }

        Duration timeout = Duration.ofSeconds(mcp.getTimeoutSeconds()); // 连接/初始化超时
        try {
            // 通过 SSE 连接 MCP 服务（如 localhost:11100/sse）
            McpClientWrapper client =
                    McpClientBuilder.create(mcp.getName())
                            .sseTransport(mcp.getUrl())
                            .protocolVersions("2024-11-05", "2025-03-26") // 兼容协议版本
                            .timeout(timeout)
                            .customizeSseClient(
                                    builder -> builder.version(HttpClient.Version.HTTP_1_1)) // 同 vLLM，避免 HTTP/2
                            .buildAsync()
                            .block(timeout); // 同步等待连接完成

            client.initialize().block(timeout); // MCP 握手
            List<McpSchema.Tool> remoteTools = client.listTools().block(timeout); // 拉取远程工具列表
            List<McpToolCatalog.McpToolItem> catalogItems = toCatalogItems(remoteTools);

            // 注册到 HarnessAgent 内部 Toolkit（关键：不是 Spring toolkit Bean）
            Toolkit agentToolkit = harnessAgent.getToolkit();
            agentToolkit.registerMcpClient(client).block(timeout);

            mcpToolCatalog.markSuccess(mcp.getName(), mcp.getUrl(), catalogItems);
            printMcpTools(catalogItems); // 启动日志打印 MCP 工具
            printAgentTools(agentToolkit); // 打印 Agent 全部可用工具
        } catch (Exception e) {
            mcpToolCatalog.markFailure(mcp.getUrl(), e.getMessage());
            log.error("MCP 工具注册失败 url={}: {}", mcp.getUrl(), e.getMessage(), e);
        }
    }

    /** MCP Tool 转本地 catalog 项，供 API 返回 */
    private List<McpToolCatalog.McpToolItem> toCatalogItems(List<McpSchema.Tool> remoteTools) {
        if (remoteTools == null || remoteTools.isEmpty()) {
            return List.of();
        }
        List<McpToolCatalog.McpToolItem> items = new ArrayList<>();
        for (McpSchema.Tool tool : remoteTools) {
            items.add(
                    new McpToolCatalog.McpToolItem(
                            tool.name(), tool.description() != null ? tool.description() : ""));
        }
        return items;
    }

    /** 控制台打印 MCP 工具清单，便于排查「工具未调用」问题 */
    private void printMcpTools(List<McpToolCatalog.McpToolItem> tools) {
        log.info("========== MCP 服务工具列表 ({} 个) ==========", tools.size());
        if (tools.isEmpty()) {
            log.warn("MCP 服务未返回任何工具，请检查 {} 是否正常", properties.getMcp().getUrl());
            return;
        }
        for (int i = 0; i < tools.size(); i++) {
            McpToolCatalog.McpToolItem tool = tools.get(i);
            log.info("[MCP {}] {} — {}", i + 1, tool.getName(), abbreviate(tool.getDescription(), 120));
        }
        log.info("============================================");
    }

    /** 打印 Agent 最终可用工具（内置 + 本地 + MCP） */
    private void printAgentTools(Toolkit toolkit) {
        var schemas = toolkit.getToolSchemas();
        log.info("Agent 当前可用工具共 {} 个（含 Harness 内置 + 本地 + MCP）", schemas.size());
        schemas.forEach(
                schema ->
                        log.info(
                                "[Agent Tool] {} — {}",
                                schema.getName(),
                                abbreviate(schema.getDescription(), 120)));
    }

    /** 截断过长描述，避免日志刷屏 */
    private String abbreviate(String text, int maxLen) {
        if (text == null || text.isBlank()) {
            return "";
        }
        String normalized = text.replace('\n', ' ').trim();
        return normalized.length() <= maxLen ? normalized : normalized.substring(0, maxLen) + "…";
    }
}
