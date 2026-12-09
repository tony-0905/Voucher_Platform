package com.hmdp.enums;


import lombok.Getter;

@Getter
public enum ReconciliationStatus {
    PENDING(1, "待处理"),
    ABNORMAL(2, "异常"),
    INCONSISTENT(3, "不一致"),
    CONSISTENT(4, "一致");

    private final int code;
    private final String msg;


    ReconciliationStatus(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code){
        for(ReconciliationStatus value : values()){
            if(value.getCode() == code){
                return value.getMsg();
            }
        }

        return null;
    }
}
