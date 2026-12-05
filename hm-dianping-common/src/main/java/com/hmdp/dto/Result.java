package com.hmdp.dto;


import com.hmdp.enums.BaseCode;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Result<T> {

    private Boolean success;
    private String errorMsg;
    private T data;
    private Long total;

    public static <T> Result<T> ok() {
        return new Result<>(true, null, null, null);
    }

    public static <T> Result<T> ok(T data) {
        return new Result<>(true, null, data, null);
    }

    public static <T> Result<List<T>> ok(List<T> data, Long total) {
        return new Result<>(true, null, data, total);
    }

    public static <T> Result<T> fail() {
        return new Result<>(false, "系统繁忙，请稍后重试", null, null);
    }

    public static <T> Result<T> fail(String errorMsg) {
        return new Result<>(false, errorMsg, null, null);
    }

    public static <T> Result<T> fail(T data) {
        return new Result<>(false, null, data, null);
    }

    public static <T> Result<T> fail(BaseCode baseCode) {
        return new Result<>(false, baseCode.getMsg(), null, null);
    }
}