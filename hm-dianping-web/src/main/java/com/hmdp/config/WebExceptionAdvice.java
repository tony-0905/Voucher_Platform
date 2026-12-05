package com.hmdp.config;

import com.hmdp.enums.BaseCode;
import com.hmdp.exception.ArgumentException;
import com.hmdp.exception.ArgumentError;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.dto.Result;
import com.hmdp.exception.ChatException;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.validation.BindingResult;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@RestControllerAdvice
public class WebExceptionAdvice {

    @ExceptionHandler(HmdpFrameException.class)
    public Result<Void> handleBiz(HmdpFrameException e) {
        log.warn("业务异常: {}", e.getMessage());
        String message = e.getMessage() == null
                ? BaseCode.SYSTEM_BUSY.getMsg()
                : e.getMessage();
        return Result.fail(message);
    }

    @ExceptionHandler(ArgumentException.class)
    public Result<List<ArgumentError>> handleArgument(ArgumentException e) {
        return Result.fail(e.getErrors());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public Result<List<ArgumentError>> handleValid(MethodArgumentNotValidException e) {
        BindingResult bindingResult = e.getBindingResult();
        List<ArgumentError> errors = bindingResult.getFieldErrors().stream()
                .map(fieldError -> new ArgumentError(
                        fieldError.getField(),
                        fieldError.getDefaultMessage()))
                .collect(Collectors.toList());
        return Result.fail(errors);
    }

    // 聊天是 WebSocket，但 REST 里也可能抛，保留原始文案
    @ExceptionHandler(ChatException.class)
    public Result<Void> handleChat(ChatException e) {
        return Result.fail(e.getMessage());
    }

    @ExceptionHandler(Throwable.class)
    public Result<Void> handleAll(Throwable e, HttpServletRequest request) {
        log.error("未捕获异常 method={} url={}", request.getMethod(),
                request.getRequestURL(), e);
        return Result.fail(BaseCode.SYSTEM_BUSY);
    }
}