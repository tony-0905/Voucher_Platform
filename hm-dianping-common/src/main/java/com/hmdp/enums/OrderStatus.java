package com.hmdp.enums;


import lombok.Getter;

@Getter
public enum OrderStatus {
    NORMAL(1, "正常"),
    CANCEL(2, "已取消");


    private final int code;
    private final String msg;


    OrderStatus(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code){
        for(OrderStatus value : values()){
            if(value.getCode() == code){
                return value.getMsg();
            }
        }
        return null;
    }
}
