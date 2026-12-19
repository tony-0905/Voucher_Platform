package com.hmdp.service.impl;

import cn.hutool.core.util.StrUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.enums.BaseCode;
import com.hmdp.enums.LogType;
import com.hmdp.enums.SubscribeStatus;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.lua.SeckillVoucherDomain;
import com.hmdp.lua.SeckillVoucherOperate;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.mq.SeckillVoucherProducer;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillAutoIssueService;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IUserInfoService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * 库存回流时按订阅先后顺序自动发券，复用秒杀 Lua 与 Kafka 秒杀 topic
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class SeckillAutoIssueServiceImpl implements ISeckillAutoIssueService {

    private static final int MAX_SCAN = 200;
    private static final String AUTO_ISSUE_LOCK_PREFIX = "lock:seckill:autoissue:";

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private IUserInfoService userInfoService;

    @Resource
    private SeckillVoucherOperate seckillVoucherOperate;

    @Resource
    private SeckillVoucherProducer seckillVoucherProducer;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private RedisCache redisCache;

    @Override
    public boolean autoIssueVoucherToEarliestSubscriber(Long voucherId, Long excludeUserId) {
        if (voucherId == null) {
            return false;
        }
        RLock lock = redissonClient.getLock(AUTO_ISSUE_LOCK_PREFIX + voucherId);
        lock.lock();
        try {
            StringRedisTemplate raw = redisCache.raw();
            String subscribeUserKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_USER, voucherId);
            String subscribeZsetKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_ZSET, voucherId);
            RedisKeyBuild statusKey = RedisKeyBuild.createRedisKey(
                    RedisKeyManage.SECKILL_SUBSCRIBE_STATUS, voucherId);

            // 取消订单的用户不再排队等回流：移出订阅队列并删除其状态
            if (excludeUserId != null) {
                String excludeUid = String.valueOf(excludeUserId);
                raw.opsForSet().remove(subscribeUserKey, excludeUid);
                raw.opsForZSet().remove(subscribeZsetKey, excludeUid);
                raw.opsForHash().delete(statusKey.getRelKey(), excludeUid);
            }

            SeckillVoucherFullModel voucher = seckillVoucherService.queryByVoucherId(voucherId);
            if (voucher == null || voucher.getEndTime() == null
                    || !voucher.getEndTime().isAfter(LocalDateTime.now())) {
                return false;
            }

            // 确保 Redis 库存 key 存在（取消订单回滚会删掉库存 key，这里从 DB 重建）
            seckillVoucherService.loadVoucherStock(voucherId);

            String stockKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId).getRelKey();
            String purchasedSetKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_ORDER, voucherId).getRelKey();
            String traceKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_TRACE_LOG, voucherId).getRelKey();
            List<String> keys = List.of(stockKey, purchasedSetKey, traceKey);

            long offset = 0;
            while (offset < MAX_SCAN) {
                Set<String> candidates = raw.opsForZSet().range(subscribeZsetKey, offset, offset);
                if (candidates == null || candidates.isEmpty()) {
                    return false;
                }
                offset++;
                Iterator<String> iterator = candidates.iterator();
                String candidateUid = iterator.hasNext() ? iterator.next() : null;
                if (StrUtil.isBlank(candidateUid)) {
                    continue;
                }
                Long candidateUserId;
                try {
                    candidateUserId = Long.valueOf(candidateUid);
                } catch (NumberFormatException e) {
                    log.warn("订阅队列存在非法 userId voucherId={} userId={}", voucherId, candidateUid);
                    continue;
                }
                if (excludeUserId != null && excludeUserId.equals(candidateUserId)) {
                    continue;
                }
                if (Boolean.TRUE.equals(raw.opsForSet().isMember(purchasedSetKey, candidateUid))) {
                    continue;
                }
                try {
                    userInfoService.verifyUserLevel(voucher, candidateUserId);
                } catch (HmdpFrameException e) {
                    // 等级不够/用户不存在：只跳过，不从订阅队列删除
                    continue;
                }

                long orderId = snowflakeIdGenerator.nextId();
                long traceId = snowflakeIdGenerator.nextId();
                long ttlSeconds = Math.max(1L,
                        Duration.between(LocalDateTime.now(), voucher.getEndTime()).getSeconds()
                                + Duration.ofDays(1).getSeconds());
                String[] args = {
                        String.valueOf(voucherId),
                        candidateUid,
                        String.valueOf(toEpochMilli(voucher.getBeginTime())),
                        String.valueOf(toEpochMilli(voucher.getEndTime())),
                        String.valueOf(voucher.getStatus()),
                        String.valueOf(orderId),
                        String.valueOf(traceId),
                        String.valueOf(LogType.DEDUCT.getCode()),
                        String.valueOf(ttlSeconds)
                };
                SeckillVoucherDomain domain = seckillVoucherOperate.execute(keys, args);
                if (domain == null) {
                    log.error("自动发券执行 Lua 返回空 voucherId={} candidateUserId={}", voucherId, candidateUserId);
                    return false;
                }
                int code = domain.getCode() == null ? -1 : domain.getCode();
                if (code == 0) {
                    SeckillVoucherMessage msg = new SeckillVoucherMessage(
                            UUID.randomUUID().toString(),
                            candidateUserId,
                            voucherId,
                            orderId,
                            traceId,
                            domain.getBeforeQty(),
                            domain.getDeductQty(),
                            domain.getAfterQty(),
                            System.currentTimeMillis(),
                            Boolean.TRUE);
                    seckillVoucherProducer.send(msg);
                    log.info("自动发券命中候选人并入 Kafka voucherId={} userId={} orderId={}",
                            voucherId, candidateUserId, orderId);
                    return true;
                }
                if (code == BaseCode.SECKILL_REPEAT_ORDER.getCode()) {
                    // 候选人已购：继续找下一个
                    continue;
                }
                log.info("自动发券 Lua 扣减未成功，停止扫描 voucherId={} candidateUserId={} code={}",
                        voucherId, candidateUserId, code);
                return false;
            }
            return false;
        } catch (Exception e) {
            log.error("自动发券异常 voucherId={} excludeUserId={}", voucherId, excludeUserId, e);
            return false;
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private long toEpochMilli(LocalDateTime time) {
        if (time == null) {
            return 0L;
        }
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }
}
