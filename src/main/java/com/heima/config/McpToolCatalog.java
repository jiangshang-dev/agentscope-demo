package com.heima.config;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import lombok.Data;
import org.springframework.stereotype.Component;

/** 记录 MCP 服务暴露的工具，供 API 查询与启动日志打印 */
@Component
@Data
public class McpToolCatalog {

    private volatile boolean connected;
    private volatile String clientName;
    private volatile String url;
    private volatile String errorMessage;
    private List<McpToolItem> mcpTools = Collections.emptyList();

    @Data
    public static class McpToolItem {
        private final String name;
        private final String description;

        public McpToolItem(String name, String description) {
            this.name = name;
            this.description = description;
        }
    }

    public void markSuccess(String clientName, String url, List<McpToolItem> tools) {
        this.connected = true;
        this.clientName = clientName;
        this.url = url;
        this.errorMessage = null;
        this.mcpTools = List.copyOf(tools);
    }

    public void markFailure(String url, String errorMessage) {
        this.connected = false;
        this.url = url;
        this.errorMessage = errorMessage;
        this.mcpTools = Collections.emptyList();
    }
}
