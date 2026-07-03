package com.heima.service;

import com.heima.config.McpToolCatalog;
import com.heima.config.McpToolCatalog.McpToolItem;
import com.heima.dto.ChatDtos.ApiResponse;
import com.heima.dto.ToolDtos.AgentToolVo;
import com.heima.dto.ToolDtos.McpStatusVo;
import com.heima.dto.ToolDtos.ToolListResult;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.harness.agent.HarnessAgent;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ToolService {

    private final HarnessAgent harnessAgent;
    private final McpToolCatalog mcpToolCatalog;

    public ToolListResult listTools() {
        Set<String> mcpNames = new HashSet<>();
        List<AgentToolVo> mcpTools = new ArrayList<>();
        for (McpToolItem item : mcpToolCatalog.getMcpTools()) {
            mcpNames.add(item.getName());
            mcpTools.add(
                    AgentToolVo.builder()
                            .name(item.getName())
                            .description(item.getDescription())
                            .source("mcp")
                            .build());
        }

        List<AgentToolVo> agentTools = new ArrayList<>();
        List<ToolSchema> schemas = harnessAgent.getToolkit().getToolSchemas();
        for (ToolSchema schema : schemas) {
            String source = mcpNames.contains(schema.getName()) ? "mcp" : "agent";
            agentTools.add(
                    AgentToolVo.builder()
                            .name(schema.getName())
                            .description(schema.getDescription())
                            .source(source)
                            .build());
        }

        McpStatusVo mcpStatus =
                McpStatusVo.builder()
                        .connected(mcpToolCatalog.isConnected())
                        .clientName(mcpToolCatalog.getClientName())
                        .url(mcpToolCatalog.getUrl())
                        .errorMessage(mcpToolCatalog.getErrorMessage())
                        .toolCount(mcpTools.size())
                        .build();

        return ToolListResult.builder()
                .mcp(mcpStatus)
                .mcpTools(mcpTools)
                .agentTools(agentTools)
                .totalAgentTools(agentTools.size())
                .build();
    }

    public ApiResponse<ToolListResult> listToolsResponse() {
        return ApiResponse.ok(listTools());
    }
}
