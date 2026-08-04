package com.heima.controller; // REST 控制器包

import com.heima.dto.ChatDtos.ApiResponse; // 统一 API 响应包装 {code, message, data}
import com.heima.dto.ChatDtos.ChatHistoryResult;
import com.heima.dto.ChatDtos.SessionCreateResult;
import com.heima.dto.ChatDtos.SessionVo;
import com.heima.dto.ChatDtos.StopChatRequest; // 停止对话请求体
import com.heima.service.ChatService; // 业务逻辑层
import java.util.List;
import lombok.RequiredArgsConstructor; // 构造器注入 ChatService
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent; // SSE 流式响应
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController; // 返回 JSON 而非视图
import reactor.core.publisher.Flux; // 流式 SSE

/**
 * 聊天相关 HTTP API。
 * 前缀 /api，供 static/index.html 调用。
 */
@RestController // 组合 @Controller + @ResponseBody
@RequestMapping("/api") // 所有接口以 /api 开头
@RequiredArgsConstructor // 注入 final ChatService
public class ChatController {

    /** 聊天业务服务 */
    private final ChatService chatService;

    /**
     * POST /api/sessions?userId=
     * 创建新会话，返回 sessionId（前端本地也会存一份列表）。
     */
    @PostMapping("/sessions")
    public ApiResponse<SessionCreateResult> createSession(
            @RequestParam(value = "userId", defaultValue = "demo-user") String userId) {
        return ApiResponse.ok(chatService.createSession(userId)); // code=0 表示成功
    }

    /**
     * GET /api/sessions?userId=
     * 列出 Redis 中该用户所有 sessionId。
     */
    @GetMapping("/sessions")
    public ApiResponse<List<SessionVo>> listSessions(
            @RequestParam(value = "userId", defaultValue = "demo-user") String userId) {
        return ApiResponse.ok(chatService.listSessions(userId));
    }

    /**
     * GET /api/sessions/history?userId=&sessionId=&source=
     * source: display（UI 历史）| full（JSONL 原文）| context（LLM 上下文）| auto
     */
    @GetMapping("/sessions/history")
    public ApiResponse<ChatHistoryResult> history(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId,
            @RequestParam(value = "source", defaultValue = "auto") String source) {
        return ApiResponse.ok(chatService.getHistory(userId, sessionId, source));
    }

    /**
     * GET /api/chat/stream?userId=&sessionId=&message=&enableWebSearch=
     * SSE 流式对话；Content-Type: text/event-stream
     * enableWebSearch=true 时强制挂载 web_search MCP。
     */
    @GetMapping(value = "/chat/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamChat(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId,
            @RequestParam("message") String message,
            @RequestParam(value = "enableWebSearch", defaultValue = "false")
                    boolean enableWebSearch,
            @RequestParam(value = "accessScope", defaultValue = "sandbox") String accessScope,
            @RequestParam(value = "projectDir", required = false) String projectDir,
            @RequestParam(value = "localFiles", required = false) String localFiles) {
        return chatService.streamChat(
                userId, sessionId, message, enableWebSearch, accessScope, projectDir, localFiles);
    }

    /**
     * GET /api/chat/confirm
     * 受限访问下确认/拒绝挂起的工具调用，并继续流式回复（EventSource 仅支持 GET）。
     */
    @GetMapping(value = "/chat/confirm", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> confirmChat(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId,
            @RequestParam(value = "confirmed", defaultValue = "true") boolean confirmed,
            @RequestParam(value = "projectDir", required = false) String projectDir) {
        return chatService.confirmPendingTools(userId, sessionId, confirmed, projectDir);
    }

    /**
     * POST /api/chat/stop
     * 停止当前生成（body: {userId, sessionId}）。
     */
    @PostMapping("/chat/stop")
    public ApiResponse<Void> stopChat(@RequestBody StopChatRequest request) {
        chatService.stopChat(request.getUserId(), request.getSessionId());
        return ApiResponse.ok(null);
    }

    /**
     * DELETE /api/sessions?userId=&sessionId=
     * 删除会话及 Redis 中全部状态。
     */
    @DeleteMapping("/sessions")
    public ApiResponse<Void> deleteSession(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId) {
        chatService.deleteSession(userId, sessionId);
        return ApiResponse.ok(null);
    }
}
