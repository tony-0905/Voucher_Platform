package com.hmdp.service.impl;

import com.hmdp.constant.RedisKeyManage;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.IAutoIssueNotifyService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * 自动发券成功通知：第一版只打日志，Redis SET NX EX 去重
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class AutoIssueNotifyServiceImpl implements IAutoIssueNotifyService {

    @Resource
    private RedisCache redisCache;

    @Value("${seckill.autoissue.notify.dedup-seconds:300}")
    private long dedupSeconds;

    @Override
    public void sendAutoIssueNotify(Long voucherId, Long userId, Long orderId) {
        if (voucherId == null || userId == null) {
            log.warn("自动发券通知参数缺失 voucherId={} userId={} orderId={}", voucherId, userId, orderId);
            return;
        }
        RedisKeyBuild dedupKey = RedisKeyBuild.createRedisKey(
                RedisKeyManage.SECKILL_AUTOISSUE_NOTIFY_DEDUP, voucherId, userId);
        boolean first = redisCache.setIfAbsent(dedupKey, "1", Duration.ofSeconds(Math.max(1L, dedupSeconds)));
        if (!first) {
            log.info("自动发券通知已去重，跳过 voucherId={} userId={} orderId={}", voucherId, userId, orderId);
            return;
        }
        log.info("[AUTOISSUE] 自动发券成功通知 voucherId={} userId={} orderId={}", voucherId, userId, orderId);
    }
}
