package com.heima.tools;

import com.heima.access.AccessScope;
import com.heima.access.WorkRootContext;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.hook.RuntimeContextAware;
import io.agentscope.core.tool.Tool;
import io.agentscope.core.tool.ToolParam;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 本地文件工具：读写限制在当前工作根内。
 */
public class LocalFileTools implements RuntimeContextAware {

    private static final List<String> BLOCKED = List.of(
            ".ssh", ".gnupg", ".aws", "id_rsa", "id_ed25519", ".pem", ".key");

    private volatile RuntimeContext runtimeContext;

    @Override
    public void setRuntimeContext(RuntimeContext runtimeContext) {
        this.runtimeContext = runtimeContext;
    }

    @Tool(
            name = "list_files",
            description = "列出工作根下的文件与文件夹。支持递归与 glob。"
                    + " path 相对工作根（默认 .）；pattern 如 *、*.md、**/*；recursive=true 时递归子目录。")
    public String listFiles(
            @ToolParam(name = "path", description = "相对工作根的子路径，默认 .") String path,
            @ToolParam(name = "pattern", description = "glob 模式，默认 *；递归可用 **/* 或 *.java") String pattern,
            @ToolParam(name = "recursive", description = "是否递归子目录，默认 false") Boolean recursive) {
        try {
            Path dir = resolve(blankToDot(path));
            if (!Files.isDirectory(dir)) {
                return "不是目录: " + display(dir);
            }
            String glob = (pattern == null || pattern.isBlank()) ? "*" : pattern.trim();
            boolean deep = Boolean.TRUE.equals(recursive) || glob.contains("**/");
            Stream<Path> stream = deep ? Files.walk(dir) : Files.list(dir);
            try (stream) {
                PathMatcher matcher = dir.getFileSystem().getPathMatcher("glob:" + glob);
                String body = stream
                        .filter(p -> !p.equals(dir))
                        .filter(p -> {
                            Path name = p.getFileName();
                            if (name != null && name.toString().startsWith(".")) {
                                return false;
                            }
                            // 相对 dir 做匹配；简单 * 时匹配文件名
                            Path rel = dir.relativize(p);
                            if (glob.contains("/") || glob.contains("**")) {
                                return matcher.matches(rel) || matcher.matches(rel.getFileName());
                            }
                            return matcher.matches(rel.getFileName() == null ? rel : rel.getFileName());
                        })
                        .sorted(Comparator.comparing(p -> dir.relativize(p).toString()))
                        .limit(400)
                        .map(p -> {
                            String rel = dir.relativize(p).toString().replace('\\', '/');
                            return (Files.isDirectory(p) ? "[D] " : "[F] ") + rel;
                        })
                        .collect(Collectors.joining("\n"));
                return "工作根: " + root()
                        + "\n目录: " + display(dir)
                        + "\npattern=" + glob
                        + (deep ? " recursive" : "")
                        + "\n"
                        + (body.isBlank() ? "(空)" : body);
            }
        } catch (Exception e) {
            return "失败: " + e.getMessage();
        }
    }

    @Tool(name = "read_text_file", description = "读取工作根内文本文件内容")
    public String readTextFile(
            @ToolParam(name = "path", description = "相对工作根的文件路径") String path) {
        try {
            Path file = resolve(path);
            if (!Files.isRegularFile(file)) {
                return "文件不存在: " + display(file);
            }
            long size = Files.size(file);
            if (size > 512_000) {
                return "文件过大(" + size + " bytes)，请换更小的文件或分段说明需求";
            }
            String text = Files.readString(file, StandardCharsets.UTF_8);
            if (text.length() > 80_000) {
                text = text.substring(0, 80_000) + "\n…(截断)";
            }
            return "已读取 " + display(file) + "\n\n" + text;
        } catch (Exception e) {
            return "失败: " + e.getMessage();
        }
    }

    @Tool(name = "write_text_file", description = "写入/覆盖工作根内文本文件；写完请提醒用户打开该目录查看")
    public String writeTextFile(
            @ToolParam(name = "path", description = "相对工作根的文件路径") String path,
            @ToolParam(name = "content", description = "要写入的完整文本内容") String content) {
        try {
            Path file = resolve(path);
            Files.createDirectories(file.getParent());
            Files.writeString(
                    file,
                    content == null ? "" : content,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE);
            return openHint("已写入 " + display(file), file.getParent());
        } catch (Exception e) {
            return "失败: " + e.getMessage();
        }
    }

    @Tool(name = "append_text_file", description = "向工作根内文本文件追加内容")
    public String appendTextFile(
            @ToolParam(name = "path", description = "相对工作根的文件路径") String path,
            @ToolParam(name = "content", description = "追加文本") String content) {
        try {
            Path file = resolve(path);
            Files.createDirectories(file.getParent());
            Files.writeString(
                    file,
                    content == null ? "" : content,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
            return openHint("已追加写入 " + display(file), file.getParent());
        } catch (Exception e) {
            return "失败: " + e.getMessage();
        }
    }

    @Tool(name = "create_folder", description = "在工作根内创建文件夹")
    public String createFolder(
            @ToolParam(name = "path", description = "相对工作根的目录路径") String path) {
        try {
            Path dir = resolve(path);
            Files.createDirectories(dir);
            return openHint("已创建目录 " + display(dir), dir);
        } catch (Exception e) {
            return "失败: " + e.getMessage();
        }
    }

    private static String blankToDot(String path) {
        return path == null || path.isBlank() ? "." : path.trim();
    }

    private Path root() {
        RuntimeContext ctx = runtimeContext;
        Path root = null;
        if (ctx != null) {
            root = WorkRootContext.root(ctx.getUserId(), ctx.getSessionId());
        }
        if (root == null) {
            root = WorkRootContext.root();
        }
        if (root == null) {
            throw new IllegalStateException("工作根未设置");
        }
        return root.toAbsolutePath().normalize();
    }

    private AccessScope currentScope() {
        RuntimeContext ctx = runtimeContext;
        if (ctx != null) {
            return WorkRootContext.scope(ctx.getUserId(), ctx.getSessionId());
        }
        return WorkRootContext.scope();
    }

    private Path resolve(String relative) throws IOException {
        if (relative == null || relative.isBlank()) {
            throw new IllegalArgumentException("路径不能为空");
        }
        String raw = relative.trim();
        Path root = root();
        Path target;
        if (raw.startsWith("~") || Path.of(raw).isAbsolute()) {
            target = Path.of(raw.replaceFirst("^~", System.getProperty("user.home")))
                    .toAbsolutePath()
                    .normalize();
        } else {
            if (raw.contains("..")) {
                throw new IllegalArgumentException("禁止使用 .. 跳出工作根");
            }
            target = root.resolve(raw).toAbsolutePath().normalize();
        }
        if (!target.startsWith(root)) {
            throw new IllegalArgumentException("路径越界，只能操作工作根内: " + root);
        }
        String lower = target.toString().toLowerCase();
        for (String b : BLOCKED) {
            if (lower.contains(b)) {
                throw new IllegalArgumentException("安全拦截：禁止访问敏感路径 (" + b + ")");
            }
        }
        return target;
    }

    private String display(Path path) {
        Path root = root();
        try {
            return root.relativize(path).toString().replace('\\', '/');
        } catch (Exception e) {
            return path.toString();
        }
    }

    private String openHint(String message, Path folder) {
        AccessScope scope = currentScope();
        String tip =
                "\n\n📂 请打开文件夹查看结果：\n"
                        + folder.toAbsolutePath()
                        + "\n（页面可点「打开目录」；沙箱模式对应 workspace/docs）";
        if (scope == AccessScope.RESTRICTED) {
            tip += "\n🔒 当前为受限访问：如需继续修改，请在页面确认或发送「允许」。";
        }
        return message + tip;
    }
}
