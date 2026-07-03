package com.heima.controller;

import com.heima.dto.ChatDtos.ApiResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(IllegalArgumentException.class)
    public ApiResponse<Void> handleIllegalArgument(IllegalArgumentException ex) {
        return ApiResponse.fail(ex.getMessage());
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ApiResponse<Void> handleNoResource(NoResourceFoundException ex) {
        // 静态资源缺失（favicon 等）仅记录 debug，避免刷屏
        log.debug("静态资源不存在: {}", ex.getResourcePath());
        return ApiResponse.fail("资源不存在");
    }

    @ExceptionHandler(Exception.class)
    public ApiResponse<Void> handleException(Exception ex) {
        log.error("请求处理失败", ex);
        return ApiResponse.fail(ex.getMessage() != null ? ex.getMessage() : "服务器内部错误");
    }
}
