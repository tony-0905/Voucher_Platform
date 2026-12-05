package com.hmdp.exception;

import lombok.Getter;

import java.util.List;

@Getter
public class ArgumentException extends BaseException {

    private final List<ArgumentError> errors;

    public ArgumentException(List<ArgumentError> errors) {
        super(400, "参数校验失败");
        this.errors = errors;
    }
}