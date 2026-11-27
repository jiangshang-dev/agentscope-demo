package com.heima.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.heima.config.AgentScopeDemoProperties;
import com.heima.config.AgentScopeDemoProperties.DifyProperties;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

/**
 * 调用本地 Dify 对话应用，并把流式结果转成与 AgentScope 相同的 SSE 事件。
 * 不经过 HarnessAgent。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DifyChatClient {

    private final AgentScopeDemoProperties properties;
    private final ObjectMapper objectMapper;

    /**
     * sessionKey -> Dify conversation_id，用于多轮追问
     */
    private final ConcurrentHashMap<String, String> conversationIds = new ConcurrentHashMap<>();

    /**
     * sessionKey -> 本轮是否已被停止
     */
    private final ConcurrentHashMap<String, AtomicBoolean> cancels = new ConcurrentHashMap<>();

    public void cancel(String sessionKey) {
        AtomicBoolean flag = cancels.get(sessionKey);
        if (flag != null) {
            flag.set(true);
        }
    }

    /**
     * 删除或截断会话后丢掉 Dify 侧的 conversation，避免旧上下文串回来。
     */
    public void forget(String sessionKey) {
        conversationIds.remove(sessionKey);
        cancel(sessionKey);
    }

    public Flux<ServerSentEvent<String>> stream(String sessionKey, String userId, String query) {
        DifyProperties dify = properties.getDify();
        if (dify == null || !dify.isEnabled()) {
            return Flux.just(errorEvent("Dify 未启用"));
        }
        if (dify.getApiKey() == null || dify.getApiKey().isBlank()) {
            return Flux.just(errorEvent("未配置 Dify API Key"));
        }
        String baseUrl = trimSlash(dify.getBaseUrl());
        if (baseUrl.isBlank()) {
            return Flux.just(errorEvent("未配置 Dify 地址"));
        }

        return Flux.create(
                sink -> {
                    AtomicBoolean cancel = new AtomicBoolean(false);
                    cancels.put(sessionKey, cancel);
                    Thread worker =
                            new Thread(
                                    () -> readStream(sink, cancel, sessionKey, userId, query, baseUrl, dify.getApiKey()),
                                    "dify-chat");
                    worker.setDaemon(true);
                    sink.onCancel(
                            () -> {
                                cancel.set(true);
                                worker.interrupt();
                            });
                    sink.onDispose(() -> cancel.set(true));
                    worker.start();
                },
                FluxSink.OverflowStrategy.BUFFER);
    }

    private void readStream(
            FluxSink<ServerSentEvent<String>> sink,
            AtomicBoolean cancel,
            String sessionKey,
            String userId,
            String query,
            String baseUrl,
            String apiKey) {
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("inputs", Map.of());
            body.put("query", query);
            body.put("response_mode", "streaming");
            body.put("user", userId);
            String conversationId = conversationIds.get(sessionKey);
            if (conversationId != null && !conversationId.isBlank()) {
                body.put("conversation_id", conversationId);
            }

            HttpClient client =
                    HttpClient.newBuilder()
                            .connectTimeout(Duration.ofSeconds(10))
                            .version(HttpClient.Version.HTTP_1_1)
                            .build();
            HttpRequest request =
                    HttpRequest.newBuilder(URI.create(baseUrl + "/chat-messages"))
                            .timeout(Duration.ofMinutes(5))
                            .header("Authorization", "Bearer " + apiKey)
                            .header("Content-Type", "application/json")
                            .header("Accept", "text/event-stream")
                            .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                            .build();

            HttpResponse<java.io.InputStream> response =
                    client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                String errorBody = new String(response.body().readAllBytes(), StandardCharsets.UTF_8);
                sink.next(errorEvent("Dify HTTP " + response.statusCode() + ": " + abbreviate(errorBody, 180)));
                sink.complete();
                return;
            }

            boolean ended = false;
            boolean knowledgeDone = false;
            boolean retrievalEmitted = false;
            List<Map<String, Object>> steps = new ArrayList<>();
            List<Map<String, Object>> documents = new ArrayList<>();
            try (BufferedReader reader =
                         new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (cancel.get() || Thread.currentThread().isInterrupted()) {
                        break;
                    }
                    if (!line.startsWith("data:")) {
                        continue;
                    }
                    String json = line.substring(5).trim();
                    if (json.isEmpty() || "[DONE]".equals(json)) {
                        continue;
                    }
                    JsonNode node = objectMapper.readTree(json);
                    rememberConversation(sessionKey, node);
                    String event = node.path("event").asText("");
                    JsonNode data = node.path("data");
                    if ("node_started".equals(event)) {
                        emitNodeStarted(sink, steps, data, knowledgeDone);
                    } else if ("node_finished".equals(event)) {
                        boolean isKnowledge = "knowledge-retrieval".equals(data.path("node_type").asText(""));
                        emitNodeFinished(sink, steps, documents, data, knowledgeDone);
                        if (isKnowledge) {
                            knowledgeDone = true;
                            retrievalEmitted = true;
                            sink.next(retrievalEvent(documents));
                        }
                    } else if ("message".equals(event) || "agent_message".equals(event)) {
                        String answer = node.path("answer").asText("");
                        if (!answer.isEmpty()) {
                            sink.next(textEvent(answer));
                        }
                    } else if ("message_end".equals(event)) {
                        if (documents.isEmpty()) {
                            documents.addAll(readDocuments(node.path("metadata").path("retriever_resources")));
                            if (!documents.isEmpty() || !retrievalEmitted) {
                                sink.next(retrievalEvent(documents));
                            }
                        }
                        ended = true;
                        break;
                    } else if ("error".equals(event)) {
                        sink.next(errorEvent(node.path("message").asText("Dify 调用失败")));
                        ended = true;
                        break;
                    } else if ("workflow_finished".equals(event)) {
                        String status = data.path("status").asText("");
                        if ("failed".equals(status) || "stopped".equals(status)) {
                            String message = data.path("error").asText("Dify 工作流失败");
                            sink.next(errorEvent(message));
                            ended = true;
                            break;
                        }
                    }
                }
            }
            if (!cancel.get()) {
                sink.next(traceEvent(steps, documents));
                sink.next(endEvent());
            }
            sink.complete();
        } catch (Exception e) {
            if (cancel.get()) {
                sink.complete();
                return;
            }
            log.warn("Dify 流式调用失败 sessionKey={}", sessionKey, e);
            sink.error(e);
        } finally {
            cancels.remove(sessionKey, cancel);
        }
    }

    private void emitNodeStarted(
            FluxSink<ServerSentEvent<String>> sink,
            List<Map<String, Object>> steps,
            JsonNode data,
            boolean knowledgeDone) {
        String nodeType = data.path("node_type").asText("");
        if ("start".equals(nodeType) || "answer".equals(nodeType) || nodeType.isBlank()) {
            return;
        }
        String id = data.path("id").asText(data.path("node_id").asText(nodeType));
        String title = stepTitle(nodeType, knowledgeDone);
        String content =
                "knowledge-retrieval".equals(nodeType)
                        ? "正在从软考知识库检索…"
                        : (knowledgeDone ? "正在根据检索到的资料组织回答…" : "正在结合上一轮问题改写检索词…");
        upsertStep(sink, steps, id, title, content, "running");
    }

    private void emitNodeFinished(
            FluxSink<ServerSentEvent<String>> sink,
            List<Map<String, Object>> steps,
            List<Map<String, Object>> documents,
            JsonNode data,
            boolean knowledgeDone) {
        String nodeType = data.path("node_type").asText("");
        if ("start".equals(nodeType) || "answer".equals(nodeType) || nodeType.isBlank()) {
            return;
        }
        String id = data.path("id").asText(data.path("node_id").asText(nodeType));
        String title = stepTitle(nodeType, knowledgeDone);
        String status = data.path("status").asText("succeeded");
        JsonNode outputs = data.path("outputs");
        String content;
        if (!"succeeded".equals(status) && !"success".equals(status)) {
            content = data.path("error").asText("这一步执行失败");
        } else if ("knowledge-retrieval".equals(nodeType)) {
            JsonNode result = outputs.path("result");
            documents.clear();
            documents.addAll(readDocuments(result));
            content = formatRetrieval(firstText(data.path("inputs"), "query"), result);
        } else if ("llm".equals(nodeType) && !knowledgeDone) {
            content = "检索词：\n" + firstText(outputs, "text", "output");
        } else if ("llm".equals(nodeType)) {
            content = "已根据检索资料生成回答";
        } else {
            content = abbreviate(outputs.toString(), 500);
        }
        upsertStep(sink, steps, id, title, withElapsed(content, data), "done");
    }

    private void upsertStep(
            FluxSink<ServerSentEvent<String>> sink,
            List<Map<String, Object>> steps,
            String id,
            String title,
            String content,
            String status) {
        Map<String, Object> step = null;
        for (Map<String, Object> existing : steps) {
            if (id.equals(existing.get("id"))) {
                step = existing;
                break;
            }
        }
        if (step == null) {
            step = new LinkedHashMap<>();
            step.put("id", id);
            steps.add(step);
        }
        step.put("title", title);
        step.put("content", content == null ? "" : content);
        step.put("status", status);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "PROCESS_STEP");
        payload.put("id", id);
        payload.put("title", title);
        payload.put("content", content == null ? "" : content);
        payload.put("status", status);
        sink.next(named("PROCESS_STEP", payload));
    }

    private ServerSentEvent<String> retrievalEvent(List<Map<String, Object>> documents) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "RETRIEVAL");
        payload.put("documents", documents);
        return named("RETRIEVAL", payload);
    }

    private ServerSentEvent<String> traceEvent(
            List<Map<String, Object>> steps, List<Map<String, Object>> documents) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "TRACE");
        payload.put("steps", steps);
        payload.put("documents", documents);
        return named("TRACE", payload);
    }

    private static String stepTitle(String nodeType, boolean knowledgeDone) {
        if ("knowledge-retrieval".equals(nodeType)) {
            return "检索知识库";
        }
        if ("llm".equals(nodeType)) {
            return knowledgeDone ? "生成回答" : "改写检索问题";
        }
        return nodeType;
    }

    private static String formatRetrieval(String query, JsonNode result) {
        StringBuilder sb = new StringBuilder();
        if (query != null && !query.isBlank()) {
            sb.append("检索词：").append(query.trim()).append("\n\n");
        }
        if (result == null || !result.isArray() || result.isEmpty()) {
            sb.append("没有检索到文档。");
            return sb.toString().trim();
        }
        int index = 1;
        for (JsonNode item : result) {
            if (index > 8) {
                break;
            }
            String name = documentName(item);
            sb.append(index++).append(". ").append(name);
            JsonNode score = item.path("score");
            if (!score.isNumber()) {
                score = item.path("metadata").path("score");
            }
            if (score.isNumber()) {
                sb.append("（相关度 ").append(String.format("%.2f", score.asDouble())).append("）");
            }
            sb.append('\n');
            String snippet = abbreviateKeepBreaks(firstText(item, "content", "text"), 320);
            if (snippet.isBlank()) {
                snippet = abbreviateKeepBreaks(firstText(item.path("metadata"), "content"), 320);
            }
            if (!snippet.isBlank()) {
                sb.append(snippet).append("\n\n");
            }
        }
        return sb.toString().trim();
    }

    private static List<Map<String, Object>> readDocuments(JsonNode result) {
        List<Map<String, Object>> documents = new ArrayList<>();
        if (result == null || !result.isArray()) {
            return documents;
        }
        int index = 0;
        for (JsonNode item : result) {
            if (index++ >= 8) {
                break;
            }
            String snippet = abbreviate(firstText(item, "content", "text"), 180);
            if (snippet.isBlank()) {
                snippet = abbreviate(firstText(item.path("metadata"), "content"), 180);
            }
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("name", documentName(item));
            doc.put("snippet", snippet);
            JsonNode score = item.path("score");
            if (!score.isNumber()) {
                score = item.path("metadata").path("score");
            }
            if (score.isNumber()) {
                doc.put("score", score.asDouble());
            }
            documents.add(doc);
        }
        return documents;
    }

    private static String documentName(JsonNode item) {
        String name = firstText(item, "document_name", "title");
        if (name.isBlank()) {
            name = firstText(item.path("metadata"), "document_name", "title");
        }
        return name.isBlank() ? "未命名文档" : name;
    }

    private static String firstText(JsonNode node, String... fields) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return "";
        }
        for (String field : fields) {
            JsonNode value = node.path(field);
            if (value.isTextual() && !value.asText().isBlank()) {
                return value.asText().trim();
            }
        }
        return "";
    }

    private static String withElapsed(String content, JsonNode data) {
        if (!data.path("elapsed_time").isNumber()) {
            return content == null ? "" : content;
        }
        double elapsed = data.path("elapsed_time").asDouble();
        String line = "用时 " + (elapsed < 10 ? String.format("%.1f", elapsed) : String.format("%.0f", elapsed)) + " 秒";
        if (content == null || content.isBlank()) {
            return line;
        }
        return content + "\n" + line;
    }

    private static String abbreviateKeepBreaks(String text, int max) {
        if (text == null) {
            return "";
        }
        String value = text.trim();
        return value.length() <= max ? value : value.substring(0, max) + "…";
    }

    private void rememberConversation(String sessionKey, JsonNode node) {
        String conversationId = node.path("conversation_id").asText("");
        if (!conversationId.isBlank()) {
            conversationIds.put(sessionKey, conversationId);
        }
    }

    private ServerSentEvent<String> textEvent(String delta) {
        return named("TEXT_BLOCK_DELTA", Map.of("type", "TEXT_BLOCK_DELTA", "delta", delta));
    }

    private ServerSentEvent<String> endEvent() {
        return named("AGENT_END", Map.of("type", "AGENT_END", "done", true));
    }

    private ServerSentEvent<String> errorEvent(String message) {
        return named("ERROR", Map.of("type", "ERROR", "message", message == null ? "Dify 调用失败" : message));
    }

    private ServerSentEvent<String> named(String event, Map<String, Object> payload) {
        try {
            return ServerSentEvent.<String>builder()
                    .event(event)
                    .data(objectMapper.writeValueAsString(payload))
                    .build();
        } catch (Exception e) {
            return ServerSentEvent.<String>builder()
                    .event("ERROR")
                    .data("{\"type\":\"ERROR\",\"message\":\"序列化失败\"}")
                    .build();
        }
    }

    private static String trimSlash(String url) {
        if (url == null) {
            return "";
        }
        String value = url.trim();
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }

    private static String abbreviate(String text, int max) {
        if (text == null) {
            return "";
        }
        String oneLine = text.replace('\n', ' ').trim();
        return oneLine.length() <= max ? oneLine : oneLine.substring(0, max);
    }
}
