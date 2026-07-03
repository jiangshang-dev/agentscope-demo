package com.heima.config;

import io.agentscope.core.tool.Toolkit;
import io.agentscope.core.tool.mcp.McpClientBuilder;
import io.agentscope.core.tool.mcp.McpClientWrapper;
import io.agentscope.harness.agent.HarnessAgent;
import io.modelcontextprotocol.spec.McpSchema;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class McpToolRegistrar implements SmartInitializingSingleton {

    private final HarnessAgent harnessAgent;
    private final McpToolCatalog mcpToolCatalog;
    private final AgentScopeDemoProperties properties;

    @Override
    public void afterSingletonsInstantiated() {
        AgentScopeDemoProperties.McpProperties mcp = properties.getMcp();
        if (!mcp.isEnabled()) {
            log.info("MCP 工具未启用");
            mcpToolCatalog.markFailure(mcp.getUrl(), "MCP 未启用");
            return;
        }

        Duration timeout = Duration.ofSeconds(mcp.getTimeoutSeconds());
        try {
            McpClientWrapper client =
                    McpClientBuilder.create(mcp.getName())
                            .sseTransport(mcp.getUrl())
                            .protocolVersions("2024-11-05", "2025-03-26")
                            .timeout(timeout)
                            .customizeSseClient(
                                    builder -> builder.version(HttpClient.Version.HTTP_1_1))
                            .buildAsync()
                            .block(timeout);

            client.initialize().block(timeout);
            List<McpSchema.Tool> remoteTools = client.listTools().block(timeout);
            List<McpToolCatalog.McpToolItem> catalogItems = toCatalogItems(remoteTools);

            // 必须注册到 HarnessAgent 内部的 Toolkit（build 时会 copy，不能注册到 Spring Bean）
            Toolkit agentToolkit = harnessAgent.getToolkit();
            agentToolkit.registerMcpClient(client).block(timeout);

            mcpToolCatalog.markSuccess(mcp.getName(), mcp.getUrl(), catalogItems);
            printMcpTools(catalogItems);
            printAgentTools(agentToolkit);
        } catch (Exception e) {
            mcpToolCatalog.markFailure(mcp.getUrl(), e.getMessage());
            log.error("MCP 工具注册失败 url={}: {}", mcp.getUrl(), e.getMessage(), e);
        }
    }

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

    private String abbreviate(String text, int maxLen) {
        if (text == null || text.isBlank()) {
            return "";
        }
        String normalized = text.replace('\n', ' ').trim();
        return normalized.length() <= maxLen ? normalized : normalized.substring(0, maxLen) + "…";
    }
}
