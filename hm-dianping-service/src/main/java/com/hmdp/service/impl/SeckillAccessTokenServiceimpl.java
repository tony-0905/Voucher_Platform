package com.hmdp.service.impl;

import cn.hutool.core.util.IdUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.SeckillAccessTokenService;
import jakarta.annotation.Resource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;


@Service
public class SeckillAccessTokenServiceimpl implements SeckillAccessTokenService {

    @Value("${seckill.access-token.enabled:true}")
    private boolean enabled;

    @Value("${seckill.access-token.ttl-seconds:30}")
    private long ttlSeconds;

    @Resource
    private StringRedisTemplate redis;

    private static final DefaultRedisScript<Long> CONSUME_SCRIPT;

    static {
        CONSUME_SCRIPT = new DefaultRedisScript<>();
        CONSUME_SCRIPT.setLocation(new ClassPathResource("lua/seckill_access_token.lua"));
        CONSUME_SCRIPT.setResultType(Long.class);
    }

    public boolean isEnabled() {
        return enabled;
    }

    public String issue(Long voucherId, Long userId) {
        String key = tokenKey(voucherId, userId);
        String token = IdUtil.simpleUUID();
        Boolean ok = redis.opsForValue()
                .setIfAbsent(key, token, Duration.ofSeconds(ttlSeconds));
        if (Boolean.TRUE.equals(ok)) {
            return token;
        }
        // 已存在就返回旧的：同一用户 30 秒内重复点“抢”，不该给多张令牌
        String old = redis.opsForValue().get(key);
        return old != null ? old : token;
    }

    public boolean consume(Long voucherId, Long userId, String token) {
        if (token == null || token.isBlank()) {
            return false;
        }
        Long r = redis.execute(
                CONSUME_SCRIPT,
                List.of(tokenKey(voucherId, userId)),
                token);
        return r != null && r == 1L;
    }

    private String tokenKey(Long voucherId, Long userId) {
        return RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_ACCESS_TOKEN, voucherId, userId);
    }
}