package com.hmdp.service;

import com.hmdp.constant.RedisKeyManage;
import com.hmdp.entity.RollbackFailureLog;
import com.hmdp.enums.LogType;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.redis.RedisKeyBuild;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Component
public class SeckillRollbackService {

    @Resource
    private StringRedisTemplate redis;

    @Resource
    private SnowflakeIdGenerator idGenerator;

    @Resource
    private IRollbackFailureLogService failureLogService;

    private static final DefaultRedisScript<Long> ROLLBACK;

    static {
        ROLLBACK = new DefaultRedisScript<>();
        ROLLBACK.setLocation(new ClassPathResource("lua/seckillVoucherRollBack.lua"));
        ROLLBACK.setResultType(Long.class);
    }

    /** 扣减后的回滚：把方向反过来，再走同一个 restore */
    public void rollbackAfterDeduct(SeckillVoucherMessage msg, boolean removeUser, String reason) {
        restore(msg.getVoucherId(), msg.getUserId(), msg.getOrderId(),
                msg.getAfterQty(), msg.getBeforeQty(), removeUser, reason);
    }

    /** 恢复库存：beforeQty/afterQty 按“恢复方向”传，别传反 */
    public void restore(Long voucherId, Long userId, Long orderId,
                        Integer beforeQty, Integer afterQty,
                        boolean removeUser, String reason) {
        List<String> keys = List.of(
                RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId).getRelKey(),
                RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_ORDER, voucherId).getRelKey(),
                RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_TRACE_LOG, voucherId).getRelKey());

        String[] args = {
                String.valueOf(voucherId),
                String.valueOf(userId),
                String.valueOf(orderId),
                removeUser ? "1" : "0",
                String.valueOf(idGenerator.nextId()),
                String.valueOf(LogType.RESTORE.getCode()),
                String.valueOf(beforeQty),
                String.valueOf(afterQty - beforeQty),
                String.valueOf(afterQty)
        };

        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                Long r = redis.execute(ROLLBACK, keys, (Object[]) args);
                if (r != null && r == 0L) {
                    return;
                }
            } catch (Exception e) {
                log.warn("Redis 回滚失败，第 {} 次，orderId={}", attempt, orderId, e);
            }
            sleep(200L * attempt);
        }

        // 重试 3 次都失败：落库，交给对账任务 / 人工
        try {
            failureLogService.save(new RollbackFailureLog()
                    .setId(idGenerator.nextId())
                    .setOrderId(orderId)
                    .setUserId(userId)
                    .setVoucherId(voucherId)
                    .setDetail("rollback failed: " + reason)
                    .setRetryAttempts(3)
                    .setSource("SeckillRollbackService")
                    .setCreateTime(LocalDateTime.now())
                    .setUpdateTime(LocalDateTime.now()));
        } catch (Exception e) {
            log.error("回滚失败日志落库失败，orderId={}", orderId, e);
        }
        log.error("Redis 回滚最终失败，已落库，orderId={}", orderId);
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}