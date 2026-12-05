package com.hmdp.redis;

import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.List;

public interface RedisCache {

    <T> T get(RedisKeyBuild key, Class<T> type);

    void set(RedisKeyBuild key, Object value);

    void set(RedisKeyBuild key, Object value, Duration ttl);

    boolean setIfAbsent(RedisKeyBuild key, Object value, Duration ttl);

    boolean hasKey(RedisKeyBuild key);

    void del(RedisKeyBuild... keys);

    boolean expire(RedisKeyBuild key, Duration ttl);

    Long incrBy(RedisKeyBuild key, long delta);

    void putHash(RedisKeyBuild key, String hashKey, Object value, Duration ttl);

    <T> T getForHash(RedisKeyBuild key, String hashKey, Class<T> type);

    <T> List<T> getList(RedisKeyBuild key, Class<T> type);

    /**
     * 兜底出口：bitmap 签到、GEO、Stream 这些专用命令暂时还用原生 template。
     * 不要为了“统一”把它们硬塞进这个接口。
     */
    StringRedisTemplate raw();
}