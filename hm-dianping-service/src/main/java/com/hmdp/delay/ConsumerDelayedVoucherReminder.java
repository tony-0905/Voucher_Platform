package com.hmdp.delay;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.ITopBuyerService;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBlockingQueue;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 开抢前延迟提醒消费者：到期后重新查券、按等级/Top 买家重算人群、去重通知
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Component
public class ConsumerDelayedVoucherReminder implements ApplicationRunner {

    private final RBlockingQueue<String> queue;

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private ITopBuyerService topBuyerService;

    @Resource
    private RedisCache redisCache;

    @Value("${seckill.reminder.dedup.window-seconds:1800}")
    private long dedupWindowSeconds;

    @Value("${seckill.reminder.default.min-level:1}")
    private int defaultMinLevel;

    @Value("${seckill.reminder.max.users:1000}")
    private int maxUsers;

    @Value("${seckill.reminder.top.buyers.enabled:true}")
    private boolean topBuyersEnabled;

    @Value("${seckill.reminder.top.buyers.days:30}")
    private int topBuyerDays;

    @Value("${seckill.reminder.top.buyers.count:200}")
    private int topBuyerCount;

    @Value("${seckill.reminder.user.level.max:9}")
    private int maxUserLevel;

    private volatile boolean running = true;
    private Thread worker;

    public ConsumerDelayedVoucherReminder(
            @Qualifier("voucherReminderQueue") RBlockingQueue<String> queue) {
        this.queue = queue;
    }

    @Override
    public void run(ApplicationArguments args) {
        worker = new Thread(this::loop, "delay-voucher-reminder");
        worker.setDaemon(true);
        worker.start();
        log.info("开抢前延迟提醒消费者已启动");
    }

    private void loop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            String payload = null;
            try {
                payload = queue.take();
                handleReminder(payload);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.error("处理开抢前延迟提醒失败 payload={}", payload, e);
            }
        }
    }

    private void handleReminder(String payload) {
        DelayedVoucherReminderMessage message =
                JSONUtil.toBean(payload, DelayedVoucherReminderMessage.class);
        if (message == null || message.getVoucherId() == null) {
            log.warn("开抢提醒消息缺少 voucherId，丢弃 payload={}", payload);
            return;
        }
        Long voucherId = message.getVoucherId();
        SeckillVoucherFullModel voucher = seckillVoucherService.queryByVoucherId(voucherId);
        LocalDateTime now = LocalDateTime.now();
        if (voucher == null || voucher.getEndTime() == null || !voucher.getEndTime().isAfter(now)) {
            log.info("开抢提醒跳过：券不存在或已结束 voucherId={}", voucherId);
            return;
        }

        StringRedisTemplate raw = redisCache.raw();
        Set<Long> targetUserIds = new LinkedHashSet<>();
        String allowedLevels = voucher.getAllowedLevels();
        Integer minLevel = voucher.getMinLevel();
        if (StrUtil.isNotBlank(allowedLevels)) {
            String[] parts = allowedLevels.split(",");
            for (String part : parts) {
                if (targetUserIds.size() >= maxUsers) {
                    break;
                }
                String trimmed = part.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                try {
                    addLevelMembers(raw, Integer.valueOf(trimmed), targetUserIds);
                } catch (NumberFormatException e) {
                    log.warn("开抢提醒忽略非法等级配置 voucherId={} allowedLevels={}", voucherId, allowedLevels);
                    return;
                }
            }
        } else {
            int startLevel = defaultMinLevel;
            if (minLevel != null && minLevel > startLevel) {
                startLevel = minLevel;
            }
            if (startLevel < 1) {
                startLevel = 1;
            }
            for (int level = startLevel; level <= maxUserLevel; level++) {
                if (targetUserIds.size() >= maxUsers) {
                    break;
                }
                addLevelMembers(raw, level, targetUserIds);
            }
        }

        if (topBuyersEnabled && voucher.getShopId() != null && targetUserIds.size() < maxUsers) {
            List<Long> topBuyers = topBuyerService.getTopBuyerUserIds(
                    voucher.getShopId(), topBuyerDays, topBuyerCount);
            for (Long topBuyerId : topBuyers) {
                if (topBuyerId == null) {
                    continue;
                }
                targetUserIds.add(topBuyerId);
                if (targetUserIds.size() >= maxUsers) {
                    break;
                }
            }
        }

        int sent = 0;
        int deduped = 0;
        long dedupSeconds = Math.max(1L, dedupWindowSeconds);
        for (Long targetUserId : targetUserIds) {
            RedisKeyBuild dedupKey = RedisKeyBuild.createRedisKey(
                    RedisKeyManage.SECKILL_REMINDER_NOTIFY_DEDUP, voucherId, targetUserId);
            Boolean first = raw.opsForValue().setIfAbsent(
                    dedupKey.getRelKey(), "1", Duration.ofSeconds(dedupSeconds));
            if (!Boolean.TRUE.equals(first)) {
                deduped++;
                continue;
            }
            sent++;
            log.info("[REMINDER] 开抢提醒 voucherId={} userId={} beginTimeEpochMilli={}",
                    voucherId, targetUserId, message.getBeginTimeEpochMilli());
        }
        log.info("开抢提醒处理完成 voucherId={} 目标人数={} 实际通知={} 去重跳过={}",
                voucherId, targetUserIds.size(), sent, deduped);
    }

    private void addLevelMembers(StringRedisTemplate raw, int level, Set<Long> targetUserIds) {
        if (level < 0 || targetUserIds.size() >= maxUsers) {
            return;
        }
        String levelKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_USER_LEVEL_MEMBERS, level);
        Set<String> members = raw.opsForSet().members(levelKey);
        if (members == null || members.isEmpty()) {
            return;
        }
        for (String member : members) {
            if (targetUserIds.size() >= maxUsers) {
                break;
            }
            try {
                targetUserIds.add(Long.valueOf(member));
            } catch (NumberFormatException e) {
                log.warn("等级集合存在非法 userId level={} member={}", level, member);
            }
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
        }
    }
}
