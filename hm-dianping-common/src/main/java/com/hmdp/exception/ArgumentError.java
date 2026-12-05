package com.hmdp.exception;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class ArgumentError {
    private String argumentName;
    private String message;
}