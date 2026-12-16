package com.hmdp.service;

import com.hmdp.constant.RedisKeyManage;
import com.hmdp.enums.BaseCode;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.redis.RedisKeyBuild;
import jakarta.annotation.Resource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class SeckillRateLimitService {

    @Resource
    private StringRedisTemplate redis;

    private static final DefaultRedisScript<Long> LIMIT_SCRIPT;

    static {
        LIMIT_SCRIPT = new DefaultRedisScript<>();
        LIMIT_SCRIPT.setLocation(new ClassPathResource("lua/rate_limit_fixed.lua"));
        LIMIT_SCRIPT.setResultType(Long.class);
    }

    /**
     * @param scene  token / order，两套阈值
     * @param max    窗口内最大次数
     * @param window 窗口毫秒数
     */
    public void check(Long voucherId, Long userId, String scene, int max, long window) {
        String key = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_LIMIT, scene, voucherId, userId);
        Long ok = redis.execute(
                LIMIT_SCRIPT,
                List.of(key),
                String.valueOf(max),
                String.valueOf(window));
        if (ok == null || ok == 0L) {
            throw new HmdpFrameException(BaseCode.REQUEST_FREQUENT);
        }
    }
}