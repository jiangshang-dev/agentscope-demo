package com.heima.service;

import com.heima.access.AccessScope;
import com.heima.config.AgentScopeDemoProperties;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * 本机文件选择 / 打开目录（服务端与浏览器同机时可用）。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class LocalFileService {

    private final AgentScopeDemoProperties properties;

    public Path sandboxDocsDir() {
        Path docs = Path.of(properties.getWorkspace()).toAbsolutePath().normalize().resolve("docs");
        try {
            Files.createDirectories(docs);
        } catch (Exception e) {
            log.warn("创建 docs 失败 {}", docs, e);
        }
        return docs;
    }

    public Path resolveWorkRoot(AccessScope scope, String projectDir) {
        if (scope == AccessScope.SANDBOX) {
            return sandboxDocsDir();
        }
        if (projectDir != null && !projectDir.isBlank()) {
            Path p = Path.of(projectDir.trim().replaceFirst("^~", System.getProperty("user.home")))
                    .toAbsolutePath()
                    .normalize();
            if (Files.isDirectory(p)) {
                return p;
            }
        }
        Path fallback = Path.of(properties.getWorkspace())
                .toAbsolutePath()
                .normalize()
                .resolve("project_fallback");
        try {
            Files.createDirectories(fallback);
        } catch (Exception ignored) {
        }
        return fallback;
    }

    public Map<String, Object> pickLocalFiles() {
        List<Path> files = pickFilesViaOsascript();
        Map<String, Object> out = new LinkedHashMap<>();
        if (files.isEmpty()) {
            out.put("cancelled", true);
            out.put("files", List.of());
            out.put("projectDir", "");
            return out;
        }
        Path project = inferProjectDir(files);
        out.put("cancelled", false);
        out.put(
                "files",
                files.stream().map(Path::toString).collect(Collectors.toList()));
        out.put("projectDir", project == null ? "" : project.toString());
        out.put(
                "names",
                files.stream().map(p -> p.getFileName().toString()).collect(Collectors.toList()));
        return out;
    }

    /** 选择操作目录（工作根）：Agent 可列出目录内文件并读写新建。 */
    public Map<String, Object> pickLocalFolder() {
        Path folder = pickFolderViaOsascript();
        Map<String, Object> out = new LinkedHashMap<>();
        if (folder == null) {
            out.put("cancelled", true);
            out.put("projectDir", "");
            out.put("files", List.of());
            return out;
        }
        out.put("cancelled", false);
        out.put("projectDir", folder.toString());
        out.put("files", List.of());
        out.put("message", "已设操作目录，Agent 可在该目录内 list/read/write");
        return out;
    }

    public Map<String, Object> openDirectory(String path) {
        Path target;
        if (path == null || path.isBlank()) {
            target = sandboxDocsDir();
        } else {
            target = Path.of(path.trim().replaceFirst("^~", System.getProperty("user.home")))
                    .toAbsolutePath()
                    .normalize();
        }
        try {
            Files.createDirectories(target);
        } catch (Exception e) {
            return Map.of("ok", false, "message", "路径无效: " + e.getMessage(), "path", target.toString());
        }
        boolean ok = openInFileManager(target);
        return Map.of(
                "ok",
                ok,
                "path",
                target.toString(),
                "message",
                ok ? "已打开: " + target : "无法自动打开，请手动前往: " + target);
    }

    private Path inferProjectDir(List<Path> files) {
        if (files.isEmpty()) {
            return null;
        }
        Path first = files.get(0).getParent();
        boolean same = files.stream().allMatch(f -> first.equals(f.getParent()));
        return same ? first : first;
    }

    private List<Path> pickFilesViaOsascript() {
        String os = System.getProperty("os.name", "").toLowerCase();
        if (!os.contains("mac")) {
            log.warn("当前系统非 macOS，系统选文件对话框不可用");
            return List.of();
        }
        String script =
                """
                set theFiles to choose file with prompt "选择要交给 Agent 处理的本地文件" with multiple selections allowed
                set out to ""
                repeat with f in theFiles
                  set out to out & (POSIX path of f) & ASCII character 30
                end repeat
                return out
                """;
        try {
            Process p = new ProcessBuilder("osascript", "-e", script)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            boolean finished = p.waitFor(120, TimeUnit.SECONDS);
            if (!finished) {
                p.destroyForcibly();
                return List.of();
            }
            if (p.exitValue() != 0) {
                return List.of();
            }
            String out;
            try (BufferedReader reader =
                    new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                out = reader.lines().collect(Collectors.joining("\n"));
            }
            List<Path> paths = new ArrayList<>();
            for (String part : out.split("\u001e", -1)) {
                String s = part.trim();
                if (s.isEmpty()) {
                    continue;
                }
                Path path = Path.of(s).toAbsolutePath().normalize();
                if (Files.isRegularFile(path)) {
                    paths.add(path);
                }
            }
            return paths;
        } catch (Exception e) {
            log.warn("系统选文件失败", e);
            return List.of();
        }
    }

    private Path pickFolderViaOsascript() {
        String os = System.getProperty("os.name", "").toLowerCase();
        if (!os.contains("mac")) {
            log.warn("当前系统非 macOS，系统选文件夹对话框不可用");
            return null;
        }
        String script = "POSIX path of (choose folder with prompt \"选择 Agent 操作目录\")";
        try {
            Process p = new ProcessBuilder("osascript", "-e", script)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            boolean finished = p.waitFor(120, TimeUnit.SECONDS);
            if (!finished) {
                p.destroyForcibly();
                return null;
            }
            if (p.exitValue() != 0) {
                return null;
            }
            String out;
            try (BufferedReader reader =
                    new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                out = reader.lines().collect(Collectors.joining("\n")).trim();
            }
            if (out.isEmpty()) {
                return null;
            }
            Path path = Path.of(out).toAbsolutePath().normalize();
            return Files.isDirectory(path) ? path : null;
        } catch (Exception e) {
            log.warn("系统选文件夹失败", e);
            return null;
        }
    }

    private boolean openInFileManager(Path dir) {
        String os = System.getProperty("os.name", "").toLowerCase();
        try {
            if (os.contains("mac")) {
                new ProcessBuilder("open", dir.toString()).start();
                return true;
            }
            if (os.contains("win")) {
                new ProcessBuilder("explorer", dir.toString()).start();
                return true;
            }
            new ProcessBuilder("xdg-open", dir.toString()).start();
            return true;
        } catch (Exception e) {
            log.warn("打开目录失败 {}", dir, e);
            return false;
        }
    }
}
