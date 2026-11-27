package com.heima.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.heima.config.AgentScopeDemoProperties;
import com.heima.config.AgentScopeDemoProperties.InterviewProperties;
import com.heima.dto.ChatDtos.ChatMessageVo;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
 * 面试题知识库：检索 Dify 后，由本地模型出题或按资料解答。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InterviewChatClient {

    private final AgentScopeDemoProperties properties;
    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<String, AtomicBoolean> cancels = new ConcurrentHashMap<>();

    public void cancel(String sessionKey) {
        AtomicBoolean flag = cancels.get(sessionKey);
        if (flag != null) {
            flag.set(true);
        }
    }

    public Flux<ServerSentEvent<String>> stream(
            String sessionKey, String query, List<ChatMessageVo> history) {
        InterviewProperties interview = properties.getInterview();
        if (interview == null || !interview.isEnabled()) {
            return Flux.just(errorEvent("面试题知识库未启用"));
        }
        if (interview.getDatasetId() == null || interview.getDatasetId().isBlank()) {
            return Flux.just(errorEvent("未配置面试题知识库"));
        }
        String datasetKey = readKey(interview.getDatasetKeyFile());
        if (datasetKey.isBlank()) {
            return Flux.just(errorEvent("未配置面试题知识库令牌"));
        }
        return Flux.create(
                sink -> {
                    AtomicBoolean cancel = new AtomicBoolean(false);
                    cancels.put(sessionKey, cancel);
                    Thread worker =
                            new Thread(
                                    () -> answer(sink, cancel, sessionKey, query, history, interview, datasetKey),
                                    "interview-chat");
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

    private void answer(
            FluxSink<ServerSentEvent<String>> sink,
            AtomicBoolean cancel,
            String sessionKey,
            String query,
            List<ChatMessageVo> history,
            InterviewProperties interview,
            String datasetKey) {
        List<Map<String, Object>> steps = new ArrayList<>();
        List<Map<String, Object>> documents = new ArrayList<>();
        try {
            upsertStep(sink, steps, "retrieve", "检索面试题", "正在从面试题知识库查找相关题目…", "running");
            JsonNode records = retrieve(interview, datasetKey, query);
            documents.addAll(toDocuments(records));
            String context = formatContext(records);
            upsertStep(sink, steps, "retrieve", "检索面试题", context.isBlank() ? "没有检索到题目。" : context, "done");
            sink.next(retrievalEvent(documents));
            if (cancel.get()) {
                sink.complete();
                return;
            }
            upsertStep(sink, steps, "answer", "组织回答", "正在根据资料出题或解答…", "running");
            streamModel(sink, cancel, interview, query, history, context);
            upsertStep(sink, steps, "answer", "组织回答", "已根据面试题资料完成本轮", "done");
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
            log.warn("面试题对话失败 sessionKey={}", sessionKey, e);
            sink.error(e);
        } finally {
            cancels.remove(sessionKey, cancel);
        }
    }

    private JsonNode retrieve(InterviewProperties interview, String datasetKey, String query) throws Exception {
        Map<String, Object> retrieval = new LinkedHashMap<>();
        retrieval.put("search_method", "semantic_search");
        retrieval.put("reranking_enable", false);
        retrieval.put("top_k", interview.getTopK() > 0 ? interview.getTopK() : 6);
        retrieval.put("score_threshold_enabled", false);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("query", query);
        body.put("retrieval_model", retrieval);
        HttpRequest request =
                HttpRequest.newBuilder(URI.create(trimSlash(interview.getBaseUrl())
                                + "/datasets/"
                                + interview.getDatasetId()
                                + "/retrieve"))
                        .timeout(Duration.ofSeconds(60))
                        .header("Authorization", "Bearer " + datasetKey)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                        .build();
        HttpResponse<String> response =
                HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException("面试题检索失败 HTTP " + response.statusCode());
        }
        return objectMapper.readTree(response.body()).path("records");
    }

    private void streamModel(
            FluxSink<ServerSentEvent<String>> sink,
            AtomicBoolean cancel,
            InterviewProperties interview,
            String query,
            List<ChatMessageVo> history,
            String context)
            throws Exception {
        List<Map<String, String>> messages = new ArrayList<>();
        messages.add(Map.of("role", "system", "content", systemPrompt(context)));
        if (history != null) {
            int from = Math.max(0, history.size() - 8);
            for (int i = from; i < history.size(); i++) {
                ChatMessageVo message = history.get(i);
                if (message == null || message.getContent() == null || message.getContent().isBlank()) {
                    continue;
                }
                String role = "assistant".equalsIgnoreCase(message.getRole()) ? "assistant" : "user";
                String content = message.getContent().replaceFirst("(?s)^<trace>.*?</trace>\\s*", "");
                if (content.isBlank()) {
                    continue;
                }
                messages.add(Map.of("role", role, "content", content));
            }
        }
        messages.add(Map.of("role", "user", "content", query));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", interview.getModel());
        body.put("temperature", 0.3);
        body.put("stream", true);
        body.put("messages", messages);
        HttpRequest request =
                HttpRequest.newBuilder(URI.create(trimSlash(interview.getLlmBaseUrl()) + "/chat/completions"))
                        .timeout(Duration.ofMinutes(5))
                        .header("Authorization", "Bearer lm-studio")
                        .header("Content-Type", "application/json")
                        .header("Accept", "text/event-stream")
                        .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                        .build();
        HttpResponse<java.io.InputStream> response =
                HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(10))
                        .version(HttpClient.Version.HTTP_1_1)
                        .build()
                        .send(request, HttpResponse.BodyHandlers.ofInputStream());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            String errorBody = new String(response.body().readAllBytes(), StandardCharsets.UTF_8);
            sink.next(errorEvent("本地模型 HTTP " + response.statusCode() + ": " + abbreviate(errorBody, 160)));
            return;
        }
        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (cancel.get() || Thread.currentThread().isInterrupted()) {
                    return;
                }
                if (!line.startsWith("data:")) {
                    continue;
                }
                String json = line.substring(5).trim();
                if (json.isEmpty() || "[DONE]".equals(json)) {
                    continue;
                }
                JsonNode delta =
                        objectMapper
                                .readTree(json)
                                .path("choices")
                                .path(0)
                                .path("delta")
                                .path("content");
                if (delta.isTextual() && !delta.asText().isEmpty()) {
                    sink.next(textEvent(delta.asText()));
                }
            }
        }
    }

    private static String systemPrompt(String context) {
        return """
                你是面试辅导老师。只根据下面的面试题资料和已有对话作答，用中文。
                箭头写成 →，不要输出 LaTeX。

                规则：
                1. 用户要求出题、模拟面试、考我或抽一道题时：只出一道题，不要附答案，出完就停下来等对方作答。题目必须来自资料，可以改成口述题。
                2. 用户正在回答上一道题时：先点评答得对不对，再给出资料中的参考答案，最后补一个追问。
                3. 用户直接提问时：先用一句话给结论，再分点写参考答案，最后给一个可能的追问。
                4. 资料里没有的内容就说明没检索到，不要编造候选人的项目经历。

                资料：
                %s
                """
                .formatted(context.isBlank() ? "（这次没有检索到资料）" : context);
    }

    private static String formatContext(JsonNode records) {
        if (records == null || !records.isArray() || records.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        int index = 1;
        for (JsonNode record : records) {
            if (index > 6) {
                break;
            }
            JsonNode segment = record.path("segment");
            String name = segment.path("document").path("name").asText("未命名文档");
            String content = segment.path("content").asText("");
            sb.append(index++).append(". ").append(name).append('\n').append(content.trim()).append("\n\n");
        }
        return sb.toString().trim();
    }

    private static List<Map<String, Object>> toDocuments(JsonNode records) {
        List<Map<String, Object>> documents = new ArrayList<>();
        if (records == null || !records.isArray()) {
            return documents;
        }
        for (JsonNode record : records) {
            if (documents.size() >= 6) {
                break;
            }
            JsonNode segment = record.path("segment");
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("name", segment.path("document").path("name").asText("未命名文档"));
            doc.put("snippet", abbreviate(segment.path("content").asText(""), 180));
            if (record.path("score").isNumber()) {
                doc.put("score", record.path("score").asDouble());
            }
            documents.add(doc);
        }
        return documents;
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

    private ServerSentEvent<String> textEvent(String delta) {
        return named("TEXT_BLOCK_DELTA", Map.of("type", "TEXT_BLOCK_DELTA", "delta", delta));
    }

    private ServerSentEvent<String> endEvent() {
        return named("AGENT_END", Map.of("type", "AGENT_END", "done", true));
    }

    private ServerSentEvent<String> errorEvent(String message) {
        return named("ERROR", Map.of("type", "ERROR", "message", message == null ? "面试题调用失败" : message));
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

    private static String readKey(String path) {
        if (path == null || path.isBlank()) {
            return "";
        }
        try {
            return Files.readString(Path.of(path)).trim();
        } catch (Exception e) {
            return "";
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
        return oneLine.length() <= max ? oneLine : oneLine.substring(0, max) + "…";
    }
}
