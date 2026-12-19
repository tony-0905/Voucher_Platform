package com.hmdp.enums;

import lombok.Getter;

/**
 * 秒杀券订阅状态
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Getter
public enum SubscribeStatus {
    UNSUBSCRIBED(0, "未订阅"),
    SUBSCRIBED(1, "已订阅"),
    SUCCESS(2, "自动发券成功，已创建订单");

    private final int code;
    private final String msg;

    SubscribeStatus(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code) {
        for (SubscribeStatus value : values()) {
            if (value.getCode() == code) {
                return value.getMsg();
            }
        }
        return null;
    }
}