package com.heima.service;

import com.heima.dto.ChatDtos.ChatHistoryResult;
import com.heima.dto.ChatDtos.ChatMessageVo;
import com.heima.dto.ChatDtos.SessionCreateResult;
import com.heima.dto.ChatDtos.SessionVo;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.AgentEventType;
import io.agentscope.core.event.ConfirmResult;
import io.agentscope.core.event.TextBlockDeltaEvent;
import io.agentscope.core.event.ToolCallStartEvent;
import io.agentscope.core.message.AssistantMessage;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.message.ToolCallState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.permission.PermissionMode;
import io.agentscope.core.ReActAgent;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.state.AgentStateStore;
import io.agentscope.harness.agent.HarnessAgent;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private static final String AGENT_STATE_KEY = "agent_state";
    /** ReActAgent 在用户 interrupt 时注入的占位回复，历史展示时过滤掉 */
    private static final String INTERRUPT_RECOVERY_SNIPPET =
            "I noticed that you have interrupted me";

    private final HarnessAgent harnessAgent;
    private final AgentStateStore agentStateStore;
    private final ObjectMapper objectMapper;

    /** 进行中的流式会话缓冲：Agent 中断时 ReasoningContext 可能来不及写入 context */
    private final ConcurrentHashMap<String, StreamSessionBuffer> activeStreamBuffers =
            new ConcurrentHashMap<>();

    public SessionCreateResult createSession(String userId) {
        String resolvedUserId = resolveUserId(userId);
        return SessionCreateResult.builder()
                .userId(resolvedUserId)
                .sessionId(UUID.randomUUID().toString())
                .build();
    }

    public List<SessionVo> listSessions(String userId) {
        String resolvedUserId = resolveUserId(userId);
        Set<String> sessionIds = agentStateStore.listSessionIds(resolvedUserId);
        return sessionIds.stream()
                .map(
                        sessionId -> {
                            String title = deriveSessionTitle(resolvedUserId, sessionId);
                            return SessionVo.builder()
                                    .userId(resolvedUserId)
                                    .sessionId(sessionId)
                                    .title(title)
                                    .updatedAt(System.currentTimeMillis())
                                    .build();
                        })
                .sorted(Comparator.comparing(SessionVo::getSessionId).reversed())
                .collect(Collectors.toList());
    }

    public ChatHistoryResult getHistory(String userId, String sessionId) {
        String resolvedUserId = resolveUserId(userId);
        requireSessionId(sessionId);

        Optional<AgentState> stateOpt =
                agentStateStore.get(
                        resolvedUserId, sessionId, AGENT_STATE_KEY, AgentState.class);

        if (stateOpt.isEmpty()) {
            return ChatHistoryResult.builder()
                    .userId(resolvedUserId)
                    .sessionId(sessionId)
                    .exists(false)
                    .messages(List.of())
                    .build();
        }

        List<ChatMessageVo> messages = toChatMessages(stateOpt.get());
        return ChatHistoryResult.builder()
                .userId(resolvedUserId)
                .sessionId(sessionId)
                .exists(true)
                .messages(messages)
                .build();
    }

    public Flux<ServerSentEvent<String>> streamChat(String userId, String sessionId, String message) {
        String resolvedUserId = resolveUserId(userId);
        requireSessionId(sessionId);
        requireMessage(message);

        RuntimeContext runtimeContext =
                RuntimeContext.builder().userId(resolvedUserId).sessionId(sessionId).build();

        // 覆盖 Redis 中旧会话可能残留的 DEFAULT 权限模式
        harnessAgent.setPermissionMode(runtimeContext, PermissionMode.BYPASS);

        UserMessage userMessage = buildUserMessage(resolvedUserId, sessionId, message.trim());

        String bufferKey = toStreamKey(resolvedUserId, sessionId);
        StreamSessionBuffer buffer = new StreamSessionBuffer();
        activeStreamBuffers.put(bufferKey, buffer);

        // 直接走 HarnessAgent，保证 sessionId 与 Redis 持久化键一致
        return harnessAgent
                .streamEvents(userMessage, runtimeContext)
                .doOnNext(
                        event -> {
                            if (event instanceof TextBlockDeltaEvent delta
                                    && delta.getDelta() != null) {
                                buffer.append(delta.getDelta());
                            }
                            if (event.getType() == AgentEventType.AGENT_END) {
                                buffer.markCompleted();
                            }
                        })
                .map(this::toServerSentEvent)
                .doOnError(
                        error ->
                                log.error(
                                        "流式对话失败 userId={} sessionId={}",
                                        resolvedUserId,
                                        sessionId,
                                        error))
                .onErrorResume(
                        error ->
                                Flux.just(
                                        ServerSentEvent.<String>builder()
                                                .event("ERROR")
                                                .data(toJson(Map.of("message", error.getMessage())))
                                                .build()))
                // 正常结束、用户停止或 SSE 断开时，将已生成内容写入 Redis
                .doFinally(
                        signal -> {
                            try {
                                flushPartialAssistantReply(resolvedUserId, sessionId, buffer);
                                stripInterruptRecoveryMessage(resolvedUserId, sessionId);
                                persistAgentState(resolvedUserId, sessionId, signal.name());
                            } finally {
                                activeStreamBuffers.remove(bufferKey);
                            }
                        });
    }

    public void stopChat(String userId, String sessionId) {
        String resolvedUserId = resolveUserId(userId);
        requireSessionId(sessionId);
        ReActAgent delegate = harnessAgent.getDelegate();
        delegate.interrupt(resolvedUserId, sessionId);

        String bufferKey = toStreamKey(resolvedUserId, sessionId);
        StreamSessionBuffer buffer = activeStreamBuffers.get(bufferKey);
        if (buffer != null && !buffer.isCompleted()) {
            flushPartialAssistantReply(resolvedUserId, sessionId, buffer);
            stripInterruptRecoveryMessage(resolvedUserId, sessionId);
            persistAgentState(resolvedUserId, sessionId, "STOP");
        }
        log.info("已中断对话 userId={} sessionId={}", resolvedUserId, sessionId);
    }

    public void deleteSession(String userId, String sessionId) {
        String resolvedUserId = resolveUserId(userId);
        requireSessionId(sessionId);

        try {
            harnessAgent.getDelegate().interrupt(resolvedUserId, sessionId);
        } catch (Exception ignored) {
            // 无进行中的 call 时忽略
        }
        agentStateStore.delete(resolvedUserId, sessionId);
        log.info("已删除会话 userId={} sessionId={}", resolvedUserId, sessionId);
    }

    private ServerSentEvent<String> toServerSentEvent(AgentEvent event) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", event.getType().name());
        payload.put("id", event.getId());

        if (event instanceof TextBlockDeltaEvent delta) {
            payload.put("delta", delta.getDelta());
        } else if (event instanceof ToolCallStartEvent toolCall) {
            payload.put("toolName", toolCall.getToolCallName());
        } else if (event.getType() == AgentEventType.AGENT_END) {
            payload.put("done", true);
        }

        return ServerSentEvent.<String>builder()
                .event(event.getType().name())
                .data(toJson(payload))
                .build();
    }

    private List<ChatMessageVo> toChatMessages(AgentState state) {
        if (state == null || state.getContext() == null) {
            return List.of();
        }

        List<ChatMessageVo> messages = new ArrayList<>();
        for (Msg msg : state.getContext()) {
            MsgRole role = msg.getRole();
            if (role != MsgRole.USER && role != MsgRole.ASSISTANT) {
                continue;
            }
            if (isInterruptRecoveryMessage(msg)) {
                continue;
            }
            String content = msg.getTextContent();
            if (content == null || content.isBlank()) {
                continue;
            }
            messages.add(
                    ChatMessageVo.builder()
                            .role(role.name().toLowerCase())
                            .content(content.trim())
                            .build());
        }
        return messages;
    }

    private String deriveSessionTitle(String userId, String sessionId) {
        return agentStateStore
                .get(userId, sessionId, AGENT_STATE_KEY, AgentState.class)
                .map(this::firstUserMessageTitle)
                .orElse("新对话");
    }

    private String firstUserMessageTitle(AgentState state) {
        if (state.getContext() == null) {
            return "新对话";
        }
        return state.getContext().stream()
                .filter(msg -> msg.getRole() == MsgRole.USER)
                .map(Msg::getTextContent)
                .filter(text -> text != null && !text.isBlank())
                .findFirst()
                .map(text -> text.length() > 24 ? text.substring(0, 24) + "…" : text)
                .orElse("新对话");
    }

    /**
     * 若 Redis 中仍有 ASKING 状态的工具调用（上次 HITL 暂停未确认），自动附带 ConfirmResult 恢复执行。
     */
    private UserMessage buildUserMessage(String userId, String sessionId, String text) {
        List<ConfirmResult> pendingConfirms = collectPendingConfirmResults(userId, sessionId);
        if (pendingConfirms.isEmpty()) {
            return new UserMessage(text);
        }
        log.info(
                "自动确认 {} 个待审批工具调用 userId={} sessionId={}",
                pendingConfirms.size(),
                userId,
                sessionId);
        return UserMessage.builder()
                .textContent(text)
                .metadata(Map.of(Msg.METADATA_CONFIRM_RESULTS, pendingConfirms))
                .build();
    }

    private void persistAgentState(String userId, String sessionId, String signal) {
        try {
            harnessAgent.getDelegate().saveAgentState(userId, sessionId);
            log.info("会话状态已持久化 userId={} sessionId={} signal={}", userId, sessionId, signal);
        } catch (Exception e) {
            log.warn("会话状态持久化失败 userId={} sessionId={}", userId, sessionId, e);
        }
    }

    /**
     * 将 SSE 已推送的文本片段补写入 AgentState。AgentScope 仅在 reasoning 正常结束或
     * InterruptedException 回调里才会 buildFinalMessage，用户点停止时往往来不及写入 context。
     */
    private void flushPartialAssistantReply(
            String userId, String sessionId, StreamSessionBuffer buffer) {
        if (buffer == null || buffer.isCompleted()) {
            return;
        }
        String partial = buffer.getText().trim();
        if (partial.isEmpty()) {
            return;
        }

        AgentState state = harnessAgent.getDelegate().getAgentState(userId, sessionId);
        if (state == null || state.getContext() == null) {
            return;
        }

        List<Msg> context = state.contextMutable();
        if (context.isEmpty()) {
            return;
        }

        Msg last = context.get(context.size() - 1);
        if (last.getRole() == MsgRole.ASSISTANT) {
            if (isInterruptRecoveryMessage(last)) {
                context.set(context.size() - 1, new AssistantMessage(partial));
                log.info(
                        "已用部分回复替换中断占位 userId={} sessionId={} chars={}",
                        userId,
                        sessionId,
                        partial.length());
                return;
            }
            String existing = last.getTextContent();
            if (existing != null && existing.trim().length() >= partial.length()) {
                return;
            }
            context.set(context.size() - 1, new AssistantMessage(partial));
            log.info(
                    "已更新部分 assistant 回复 userId={} sessionId={} chars={}",
                    userId,
                    sessionId,
                    partial.length());
            return;
        }

        if (last.getRole() == MsgRole.USER) {
            context.add(new AssistantMessage(partial));
            log.info(
                    "已保存中断时的部分 assistant 回复 userId={} sessionId={} chars={}",
                    userId,
                    sessionId,
                    partial.length());
        }
    }

    private static String toStreamKey(String userId, String sessionId) {
        return userId + "/" + sessionId;
    }

    private static final class StreamSessionBuffer {
        private final StringBuilder text = new StringBuilder();
        private volatile boolean completed;

        void append(String delta) {
            text.append(delta);
        }

        String getText() {
            return text.toString();
        }

        void markCompleted() {
            completed = true;
        }

        boolean isCompleted() {
            return completed;
        }
    }

    /** 停止生成时去掉框架自动插入的中断占位回复，只保留已生成的正文。 */
    private void stripInterruptRecoveryMessage(String userId, String sessionId) {
        AgentState state = harnessAgent.getDelegate().getAgentState(userId, sessionId);
        if (state == null || state.getContext() == null || state.getContext().isEmpty()) {
            return;
        }
        List<Msg> context = state.contextMutable();
        for (int i = context.size() - 1; i >= 0; i--) {
            if (isInterruptRecoveryMessage(context.get(i))) {
                context.remove(i);
                break;
            }
        }
    }

    private boolean isInterruptRecoveryMessage(Msg msg) {
        if (msg == null || msg.getRole() != MsgRole.ASSISTANT) {
            return false;
        }
        String text = msg.getTextContent();
        return text != null && text.contains(INTERRUPT_RECOVERY_SNIPPET);
    }

    private List<ConfirmResult> collectPendingConfirmResults(String userId, String sessionId) {
        Optional<AgentState> stateOpt =
                agentStateStore.get(userId, sessionId, AGENT_STATE_KEY, AgentState.class);
        if (stateOpt.isEmpty() || stateOpt.get().getContext() == null) {
            return List.of();
        }

        List<ConfirmResult> results = new ArrayList<>();
        for (Msg msg : stateOpt.get().getContext()) {
            if (msg.getRole() != MsgRole.ASSISTANT) {
                continue;
            }
            for (ToolUseBlock block : msg.getContentBlocks(ToolUseBlock.class)) {
                if (block.getState() == ToolCallState.ASKING) {
                    results.add(new ConfirmResult(true, block));
                }
            }
        }
        return results;
    }

    private String resolveUserId(String userId) {
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId 不能为空");
        }
        return userId.trim();
    }

    private void requireSessionId(String sessionId) {
        if (sessionId == null || sessionId.isBlank()) {
            throw new IllegalArgumentException("sessionId 不能为空");
        }
    }

    private void requireMessage(String message) {
        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("message 不能为空");
        }
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            return "{\"message\":\"serialize error\"}";
        }
    }
}
