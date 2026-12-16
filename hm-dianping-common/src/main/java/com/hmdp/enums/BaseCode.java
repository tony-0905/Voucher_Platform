package com.hmdp.enums;

import lombok.Getter;

@Getter
public enum BaseCode {

    SUCCESS(0, "OK"),

    // 10xxx：商铺 / 优惠券 / 秒杀
    SHOP_NOT_EXIST(10001, "店铺不存在"),
    VOUCHER_NOT_EXIST(10002, "优惠券不存在"),
    SECKILL_NOT_BEGIN(10003, "秒杀尚未开始"),
    SECKILL_ENDED(10004, "秒杀已结束"),
    SECKILL_STOCK_INSUFFICIENT(10005, "库存不足"),
    SECKILL_REPEAT_ORDER(10006, "不能重复下单"),
    REQUEST_FREQUENT(10007, "请求过于频繁，请稍后再试"),


    // 20xxx：用户 / 聊天
    USER_NOT_EXIST(20001, "用户不存在"),
    LOGIN_CODE_ERROR(20002, "验证码错误"),
    PHONE_INVALID(20003, "手机号格式无效"),
    NOT_LOGIN(20004, "请先登录"),
    NOT_FRIEND(20005, "你们还不是好友"),

    // 90xxx：系统
    SYSTEM_BUSY(90001, "系统繁忙，请稍后重试"),
    SECKILL_STOCK_NOT_LOADED(10008, "秒杀库存未加载"),
    SECKILL_VOUCHER_OFF_SHELF(10009, "秒杀券已下架"),
    SECKILL_VOUCHER_EXPIRED(10010, "秒杀券已过期");

    private final int code;
    private final String msg;

    BaseCode(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code) {
        for (BaseCode value : values()) {
            if (value.code == code) {
                return value.msg;
            }
        }
        return "";
    }
}
