package com.heima.dto;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

public final class ChatDtos {

    private ChatDtos() {}

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ChatMessageVo {
        private String role;
        private String content;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SessionVo {
        private String sessionId;
        private String userId;
        private String title;
        private long updatedAt;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ApiResponse<T> {
        private int code;
        private String message;
        private T data;

        public static <T> ApiResponse<T> ok(T data) {
            return ApiResponse.<T>builder().code(0).message("success").data(data).build();
        }

        public static <T> ApiResponse<T> fail(String message) {
            return ApiResponse.<T>builder().code(-1).message(message).build();
        }
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SessionCreateResult {
        private String userId;
        private String sessionId;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ChatHistoryResult {
        private String userId;
        private String sessionId;
        private boolean exists;
        private List<ChatMessageVo> messages;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StopChatRequest {
        private String userId;
        private String sessionId;
    }
}
