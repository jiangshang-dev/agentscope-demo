package com.heima.controller;

import com.heima.dto.ChatDtos.ApiResponse;
import com.heima.dto.ChatDtos.ChatHistoryResult;
import com.heima.dto.ChatDtos.SessionCreateResult;
import com.heima.dto.ChatDtos.SessionVo;
import com.heima.dto.ChatDtos.StopChatRequest;
import com.heima.service.ChatService;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class ChatController {

    private final ChatService chatService;

    /** 开始新对话：创建 sessionId，后续消息携带该 id 即可恢复上下文 */
    @PostMapping("/sessions")
    public ApiResponse<SessionCreateResult> createSession(
            @RequestParam(value = "userId", defaultValue = "demo-user") String userId) {
        return ApiResponse.ok(chatService.createSession(userId));
    }

    /** 列出用户已有会话（来自 Redis 持久化索引） */
    @GetMapping("/sessions")
    public ApiResponse<List<SessionVo>> listSessions(
            @RequestParam(value = "userId", defaultValue = "demo-user") String userId) {
        return ApiResponse.ok(chatService.listSessions(userId));
    }

    /** 获取会话历史（AgentState 上下文） */
    @GetMapping("/sessions/history")
    public ApiResponse<ChatHistoryResult> history(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId) {
        return ApiResponse.ok(chatService.getHistory(userId, sessionId));
    }

    /** 流式对话（SSE），同 sessionId 自动加载 Redis 中的记忆 */
    @GetMapping(value = "/chat/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamChat(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId,
            @RequestParam("message") String message) {
        return chatService.streamChat(userId, sessionId, message);
    }

    /** 终止当前进行中的对话（interrupt） */
    @PostMapping("/chat/stop")
    public ApiResponse<Void> stopChat(@RequestBody StopChatRequest request) {
        chatService.stopChat(request.getUserId(), request.getSessionId());
        return ApiResponse.ok(null);
    }

    /** 删除会话：中断 + 清除 Redis 持久化状态 */
    @DeleteMapping("/sessions")
    public ApiResponse<Void> deleteSession(
            @RequestParam("userId") String userId,
            @RequestParam("sessionId") String sessionId) {
        chatService.deleteSession(userId, sessionId);
        return ApiResponse.ok(null);
    }
}
