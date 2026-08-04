package com.heima.access;

/**
 * 本地文件访问范围（类似 Codex）。
 */
public enum AccessScope {
    /** 仅操作 workspace/docs */
    SANDBOX,
    /** 操作用户选中的项目目录，工具自动放行 */
    FULL,
    /** 操作项目目录，写操作需用户确认 */
    RESTRICTED;

    public static AccessScope from(String raw) {
        if (raw == null || raw.isBlank()) {
            return SANDBOX;
        }
        try {
            return AccessScope.valueOf(raw.trim().toUpperCase());
        } catch (Exception e) {
            String lower = raw.trim().toLowerCase();
            return switch (lower) {
                case "full", "完全访问" -> FULL;
                case "restricted", "受限", "受限访问" -> RESTRICTED;
                default -> SANDBOX;
            };
        }
    }

    public String label() {
        return switch (this) {
            case SANDBOX -> "沙箱";
            case FULL -> "完全访问";
            case RESTRICTED -> "受限访问";
        };
    }
}
