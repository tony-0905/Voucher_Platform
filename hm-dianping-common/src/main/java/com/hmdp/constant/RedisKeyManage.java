package com.hmdp.constant;

import lombok.Getter;

@Getter
public enum RedisKeyManage {

    LOGIN_CODE("login:code:%s", "登录验证码"),
    LOGIN_TOKEN("login:token:%s", "登录用户"),
    CACHE_SHOP("cache:shop:%s", "商铺缓存"),
    CACHE_SHOP_NULL("cache:shop:null:%s", "商铺空值标记"),
    CACHE_SHOP_TYPE("cache:shop:type", "商铺类型"),
    LOCK_SHOP("lock:shop:%s", "商铺缓存重建锁"),

    SECKILL_ORDER("seckill:user:{%s}", "秒杀下单用户集合"),
    BLOG_LIKED("blog:liked:%s", "博客点赞"),
    FEED("feed:%s", "关注推送"),
    SHOP_GEO("shop:geo:%s", "商铺地理坐标"),

    SECKILL_ACCESS_TOKEN("seckill:access:token:{%s}:%s", "秒杀访问令牌"),
    SECKILL_LIMIT("seckill:limit:%s:{%s}:%s", "秒杀限流计数"),
    // 注意：签到 key 是 "sign:{userId}:{yyyyMM}"，两个占位符
    USER_SIGN("sign:%s:%s", "用户签到（用户id + yyyyMM）"),
    SECKILL_STOCK("seckill:stock:{%s}", "秒杀库存"),
    SECKILL_VOUCHER("seckill:voucher:{%s}", "秒杀券详情缓存"),
    SECKILL_VOUCHER_NULL("seckill:voucher:null:{%s}", "秒杀券空值缓存"),
    SECKILL_TRACE_LOG("seckill:trace:log:{%s}", "秒杀扣减流水"),
    SECKILL_SUBSCRIBE_USER("seckill:subscribe:user:{%s}", "秒杀券订阅用户集合"),
    SECKILL_SUBSCRIBE_ZSET("seckill:subscribe:zset:{%s}", "秒杀券订阅先后队列"),
    SECKILL_USER_LEVEL_MEMBERS("seckill:user:level:{%s}:members", "会员等级用户集合"),
    SECKILL_SUBSCRIBE_STATUS("seckill:subscribe:status:{%s}", "秒杀券订阅状态"),
    SECKILL_SHOP_TOP_BUYERS_DAILY("seckill:shop:topbuyers:daily:{%s}:%s", "店铺每日Top买家"),
    SECKILL_SHOP_TOP_BUYERS_UNION("seckill:shop:topbuyers:union:{%s}:%s", "店铺Top买家临时并集"),
    SECKILL_AUTOISSUE_NOTIFY_DEDUP("seckill:autoissue:notify:dedup:{%s}:%s", "自动发券通知去重"),
    SECKILL_REMINDER_NOTIFY_DEDUP("seckill:reminder:notify:dedup:{%s}:%s", "开抢提醒通知去重");


    private final String key;
    private final String desc;

    RedisKeyManage(String key, String desc) {
        this.key = key;
        this.desc = desc;
    }
}