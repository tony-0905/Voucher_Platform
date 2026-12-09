package com.hmdp.enums;


import lombok.Getter;

@Getter
public enum BusinessType {
    SUCCESS(1, "创建订单成功"),
    TIMEOUT(2, "订单超时"),
    FAIL(3, "订单失败"),
    CANCEL(4, "主动取消");

    private final int code;
    private final String msg;


    BusinessType(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code){
        for(BusinessType value : values()){
            if(value.getCode() == code){
                return value.getMsg();
            }
        }
        return null;

    }
}
