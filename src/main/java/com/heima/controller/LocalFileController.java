package com.heima.controller;

import com.heima.dto.ChatDtos.ApiResponse;
import com.heima.service.LocalFileService;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/local-files")
@RequiredArgsConstructor
public class LocalFileController {

    private final LocalFileService localFileService;

    /** 弹出系统文件框（需浏览器与服务同机，如本机启动 Spring Boot） */
    @PostMapping("/pick")
    public ApiResponse<Map<String, Object>> pick() {
        return ApiResponse.ok(localFileService.pickLocalFiles());
    }

    /** 弹出系统文件夹框，设为操作目录（工作根） */
    @PostMapping("/pick-folder")
    public ApiResponse<Map<String, Object>> pickFolder() {
        return ApiResponse.ok(localFileService.pickLocalFolder());
    }

    /** 打开目录；path 为空则打开沙箱 docs */
    @PostMapping("/open")
    public ApiResponse<Map<String, Object>> open(
            @RequestParam(value = "path", required = false) String path) {
        return ApiResponse.ok(localFileService.openDirectory(path));
    }

    @PostMapping("/sandbox-docs")
    public ApiResponse<Map<String, Object>> sandboxDocs() {
        var docs = localFileService.sandboxDocsDir();
        return ApiResponse.ok(Map.of("path", docs.toString()));
    }
}
