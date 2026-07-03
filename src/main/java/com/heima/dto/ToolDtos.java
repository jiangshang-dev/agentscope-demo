package com.heima.dto;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

public final class ToolDtos {

    private ToolDtos() {}

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AgentToolVo {
        private String name;
        private String description;
        /** mcp | agent */
        private String source;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class McpStatusVo {
        private boolean connected;
        private String clientName;
        private String url;
        private String errorMessage;
        private int toolCount;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ToolListResult {
        private McpStatusVo mcp;
        private List<AgentToolVo> mcpTools;
        private List<AgentToolVo> agentTools;
        private int totalAgentTools;
    }
}
