package com.heima.access;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 当前会话的工作根（按 userId+sessionId 绑定，避免 Reactor 切线程后 ThreadLocal 丢失）。
 */
public final class WorkRootContext {

    private WorkRootContext() {}

    public record Snapshot(AccessScope scope, Path root, List<String> localFiles) {}

    private static final ConcurrentHashMap<String, Snapshot> BY_SESSION = new ConcurrentHashMap<>();
    /** 工具线程兜底：RuntimeContext 尚未注入时使用最近一次绑定 */
    private static volatile Snapshot latest;

    public static String key(String userId, String sessionId) {
        return (userId == null ? "" : userId) + "\u0001" + (sessionId == null ? "" : sessionId);
    }

    public static void set(String userId, String sessionId, AccessScope scope, Path root, List<String> localFiles) {
        Snapshot snap = new Snapshot(
                scope == null ? AccessScope.SANDBOX : scope,
                root,
                localFiles == null ? List.of() : List.copyOf(localFiles));
        BY_SESSION.put(key(userId, sessionId), snap);
        latest = snap;
    }

    /** @deprecated 请使用带 session 的 set；仅兼容旧调用 */
    public static void set(AccessScope scope, Path root, List<String> localFiles) {
        Snapshot snap = new Snapshot(
                scope == null ? AccessScope.SANDBOX : scope,
                root,
                localFiles == null ? List.of() : List.copyOf(localFiles));
        latest = snap;
    }

    public static Snapshot get(String userId, String sessionId) {
        Snapshot s = BY_SESSION.get(key(userId, sessionId));
        return s != null ? s : latest;
    }

    public static Snapshot get() {
        return latest;
    }

    public static AccessScope scope(String userId, String sessionId) {
        Snapshot s = get(userId, sessionId);
        return s == null ? AccessScope.SANDBOX : s.scope();
    }

    public static AccessScope scope() {
        Snapshot s = latest;
        return s == null ? AccessScope.SANDBOX : s.scope();
    }

    public static Path root(String userId, String sessionId) {
        Snapshot s = get(userId, sessionId);
        return s == null ? null : s.root();
    }

    public static Path root() {
        Snapshot s = latest;
        return s == null ? null : s.root();
    }

    public static void clear(String userId, String sessionId) {
        BY_SESSION.remove(key(userId, sessionId));
    }

    public static void clear() {
        // 保留 BY_SESSION；仅清 latest 会导致确认后工具丢根，故不主动清空 latest
    }
}
