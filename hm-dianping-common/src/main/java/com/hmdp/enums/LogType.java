package com.hmdp.enums;


import lombok.Getter;

@Getter
public enum LogType {
    DEDUCT(-1, "扣减"),
    RESTORE(1, "恢复");

    private final int code;
    private final String msg;

    LogType(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code) {
        for (LogType value : values()) {
            if (value.getCode() == code) {
                return value.getMsg();
            }
        }
        return null;
    }



}
