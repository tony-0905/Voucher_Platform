package com.hmdp.exception;

import lombok.Getter;

@Getter
public class BaseException extends RuntimeException {

    private final Integer code;

    public BaseException(Integer code, String message) {
        super(message);
        this.code = code;
    }

    public BaseException(String message) {
        this(null, message);
    }

    public BaseException(String message, Throwable cause) {
        super(message, cause);
        this.code = null;
    }
}