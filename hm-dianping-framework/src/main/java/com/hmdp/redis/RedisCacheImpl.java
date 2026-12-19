package com.hmdp.redis;

import cn.hutool.core.convert.Convert;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class RedisCacheImpl implements RedisCache {

    private final StringRedisTemplate redis;

    public RedisCacheImpl(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public <T> T get(RedisKeyBuild key, Class<T> type) {
        String value = redis.opsForValue().get(key.getRelKey());
        if (StrUtil.isBlank(value)) {
            return null;
        }
        if (String.class.equals(type)) {
            return type.cast(value);
        }
        if (Number.class.isAssignableFrom(type) || Boolean.class.equals(type) || Character.class.equals(type)) {
            return Convert.convert(type, value);
        }
        return JSONUtil.toBean(value, type);
    }

    @Override
    public void set(RedisKeyBuild key, Object value) {
        redis.opsForValue().set(key.getRelKey(), toJson(value));
    }

    @Override
    public void set(RedisKeyBuild key, Object value, Duration ttl) {
        redis.opsForValue().set(key.getRelKey(), toJson(value), ttl);
    }

    @Override
    public boolean setIfAbsent(RedisKeyBuild key, Object value, Duration ttl) {
        Boolean result = redis.opsForValue()
                .setIfAbsent(key.getRelKey(), toJson(value), ttl);
        return Boolean.TRUE.equals(result);
    }

    @Override
    public boolean hasKey(RedisKeyBuild key) {
        return Boolean.TRUE.equals(redis.hasKey(key.getRelKey()));
    }

    @Override
    public void del(RedisKeyBuild... keys) {
        List<String> keyList = Arrays.stream(keys)
                .map(RedisKeyBuild::getRelKey)
                .toList();
        redis.delete(keyList);
    }

    @Override
    public boolean expire(RedisKeyBuild key, Duration ttl) {
        return Boolean.TRUE.equals(
                redis.expire(key.getRelKey(), ttl.toSeconds(), TimeUnit.SECONDS));
    }

    @Override
    public Long incrBy(RedisKeyBuild key, long delta) {
        return redis.opsForValue().increment(key.getRelKey(), delta);
    }

    @Override
    public void putHash(RedisKeyBuild key, String hashKey, Object value, Duration ttl) {
        redis.opsForHash().put(key.getRelKey(), hashKey, toJson(value));
        redis.expire(key.getRelKey(), ttl.toSeconds(), TimeUnit.SECONDS);
    }

    @Override
    public <T> T getForHash(RedisKeyBuild key, String hashKey, Class<T> type) {
        Object value = redis.opsForHash().get(key.getRelKey(), hashKey);
        if (value == null) {
            return null;
        }
        if (String.class.equals(type)) {
            return type.cast(value.toString());
        }
        if (Number.class.isAssignableFrom(type) || Boolean.class.equals(type) || Character.class.equals(type)) {
            return Convert.convert(type, value);
        }
        return JSONUtil.toBean(value.toString(), type);
    }

    @Override
    public <T> List<T> getList(RedisKeyBuild key, Class<T> type) {
        String value = redis.opsForValue().get(key.getRelKey());
        if (StrUtil.isBlank(value)) {
            return new ArrayList<>();
        }
        return JSONUtil.toList(value, type);
    }

    @Override
    public StringRedisTemplate raw() {
        return redis;
    }

    private String toJson(Object value) {
        // String 必须原样存，不能 JSON 序列化成带引号的 "\"abc\""
        if (value instanceof String) {
            return (String) value;
        }
        // 基本类型直接存字面量：Hutool 的 JSONUtil.toJsonStr(Integer) 会序列化成 "{}"
        if (value instanceof Number || value instanceof Boolean || value instanceof Character) {
            return String.valueOf(value);
        }
        return JSONUtil.toJsonStr(value);
    }
}