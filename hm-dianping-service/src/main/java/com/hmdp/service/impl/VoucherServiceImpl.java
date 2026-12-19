package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import cn.hutool.json.JSONUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.delay.DelayedVoucherReminderMessage;
import com.hmdp.dto.Result;
import com.hmdp.dto.VoucherReminderTestDto;
import com.hmdp.dto.VoucherStockAddDto;
import com.hmdp.dto.VoucherSubscribeBatchDto;
import com.hmdp.dto.VoucherSubscribeDto;
import com.hmdp.entity.Voucher;
import com.hmdp.enums.BaseCode;
import com.hmdp.enums.SubscribeStatus;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillAutoIssueService;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;
import com.hmdp.utils.UserHolder;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import com.hmdp.vo.GetSubscribeStatusVo;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    private static final String SUBSCRIBE_LOCK_PREFIX = "lock:seckill:subscribe:";

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisCache redisCache;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private ISeckillAutoIssueService seckillAutoIssueService;

    @Resource(name = "voucherReminderDelayedQueue")
    private RDelayedQueue<String> voucherReminderDelayedQueue;

    @Value("${seckill.reminder.ahead-seconds:120}")
    private long reminderAheadSeconds;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        if (shopId == null) {
            return Result.fail("店铺id不能为空");
        }
        // 分片环境下 tb_voucher 与 tb_seckill_voucher 关联键不同，直接 JOIN 会产生重复的未关联行；
        // 这里拆成两次简单查询再在内存里组装，保证券列表不重复且库存/时间字段完整。
        QueryWrapper<Voucher> voucherQuery = new QueryWrapper<>();
        voucherQuery.eq("shop_id", shopId).eq("status", 1);
        List<Voucher> vouchers = getBaseMapper().selectList(voucherQuery);
        if (vouchers == null || vouchers.isEmpty()) {
            return Result.ok(new ArrayList<>());
        }
        List<Long> voucherIds = new ArrayList<>();
        for (Voucher voucher : vouchers) {
            voucherIds.add(voucher.getId());
        }
        List<SeckillVoucher> seckillVouchers = seckillVoucherService.lambdaQuery()
                .in(SeckillVoucher::getVoucherId, voucherIds)
                .list();
        Map<Long, SeckillVoucher> seckillMap = new HashMap<>();
        if (seckillVouchers != null) {
            for (SeckillVoucher seckillVoucher : seckillVouchers) {
                seckillMap.put(seckillVoucher.getVoucherId(), seckillVoucher);
            }
        }
        List<Voucher> availableVouchers = new ArrayList<>();
        LocalDateTime now = LocalDateTime.now();
        for (Voucher voucher : vouchers) {
            SeckillVoucher seckillVoucher = seckillMap.get(voucher.getId());
            if (seckillVoucher != null) {
                // 已结束的秒杀券不再展示在前端可抢购列表里
                if (seckillVoucher.getEndTime() != null && !seckillVoucher.getEndTime().isAfter(now)) {
                    continue;
                }
                voucher.setStock(seckillVoucher.getStock());
                voucher.setBeginTime(seckillVoucher.getBeginTime());
                voucher.setEndTime(seckillVoucher.getEndTime());
            } else if (Integer.valueOf(1).equals(voucher.getType())) {
                // 秒杀券缺少秒杀配置，不展示脏数据
                continue;
            }
            availableVouchers.add(voucher);
        }
        return Result.ok(availableVouchers);
    }

    @Override
    public Long addVoucher(Voucher voucher) {
        voucher.setId(snowflakeIdGenerator.nextId());
        save(voucher);
        return voucher.getId();
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Long addSeckillVoucher(Voucher voucher) {

        Long voucherId = addVoucher(voucher);

        SeckillVoucher seckillVoucher =  new SeckillVoucher();
        seckillVoucher.setId(snowflakeIdGenerator.nextId());
        seckillVoucher.setInitStock(voucher.getStock());
        seckillVoucher.setVoucherId(voucherId);
        seckillVoucher.setStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());

        seckillVoucherService.save(seckillVoucher);

        // 事务提交后再写 Redis：DB 是真相，Redis 只是投影
        RedisKeyBuild stockKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId);
        long ttlSeconds = ttlUntilEnd(seckillVoucher.getEndTime());
        
        TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        redisCache.set(stockKey, String.valueOf(
                                seckillVoucher.getStock()
                        ),Duration.ofSeconds(ttlSeconds));
                        try {
                            sendDelayedVoucherReminder(seckillVoucher);
                        } catch (Exception e) {
                            log.error("发送开抢前延迟提醒失败 voucherId={}", voucherId, e);
                        }
                    }
                }
        );

        return voucherId;


    }

    @Override
    public void subscribe(VoucherSubscribeDto dto) {
        if (dto == null || dto.getVoucherId() == null) {
            throw new HmdpFrameException("参数不能为空");
        }
        Long voucherId = dto.getVoucherId();
        Long userId = UserHolder.getUser().getId();
        String uid = String.valueOf(userId);

        SeckillVoucherFullModel seckillVoucher = seckillVoucherService.queryByVoucherId(voucherId);
        if (seckillVoucher == null || seckillVoucher.getEndTime() == null) {
            throw new HmdpFrameException(BaseCode.VOUCHER_NOT_EXIST);
        }
        LocalDateTime now = LocalDateTime.now();
        if (!seckillVoucher.getEndTime().isAfter(now)) {
            throw new HmdpFrameException(BaseCode.SECKILL_VOUCHER_EXPIRED);
        }
        // 订阅相关 key 到券结束；状态 Hash 多留 1 天方便结束后查询
        long ttlToEnd = Math.max(Duration.between(now, seckillVoucher.getEndTime()).getSeconds(), 1L);
        long statusTtl = ttlToEnd + Duration.ofDays(1).getSeconds();

        String purchasedKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_ORDER, voucherId);
        String subscribeUserKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_USER, voucherId);
        String subscribeZsetKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_ZSET, voucherId);
        RedisKeyBuild statusKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_SUBSCRIBE_STATUS, voucherId);

        RLock lock = redissonClient.getLock(SUBSCRIBE_LOCK_PREFIX + voucherId + ":" + userId);
        lock.lock();
        try {
            StringRedisTemplate raw = redisCache.raw();
            boolean purchased = Boolean.TRUE.equals(raw.opsForSet().isMember(purchasedKey, uid));
            if (purchased) {
                // 已购用户不再排队，顺手清理可能残留的订阅痕迹
                raw.opsForSet().remove(subscribeUserKey, uid);
                raw.opsForZSet().remove(subscribeZsetKey, uid);
                redisCache.putHash(statusKey, uid, SubscribeStatus.SUCCESS.getCode(),
                        Duration.ofSeconds(statusTtl));
                return;
            }

            // SET 负责幂等，只有第一次加入才写入订阅时间
            Long added = raw.opsForSet().add(subscribeUserKey, uid);
            raw.expire(subscribeUserKey, ttlToEnd, TimeUnit.SECONDS);
            boolean firstAdded = added != null && added > 0;
            if (firstAdded) {
                raw.opsForZSet().add(subscribeZsetKey, uid, (double) System.currentTimeMillis());
            } else {
                // SET 已有但 ZSET 丢失时自愈，已有分数则保留原始排队顺序
                Double score = raw.opsForZSet().score(subscribeZsetKey, uid);
                if (score == null) {
                    raw.opsForZSet().add(subscribeZsetKey, uid, (double) System.currentTimeMillis());
                }
            }
            raw.expire(subscribeZsetKey, ttlToEnd, TimeUnit.SECONDS);

            Integer prev = redisCache.getForHash(statusKey, uid, Integer.class);
            if (prev != null && prev == SubscribeStatus.SUCCESS.getCode()) {
                redisCache.expire(statusKey, Duration.ofSeconds(statusTtl));
            } else {
                redisCache.putHash(statusKey, uid, SubscribeStatus.SUBSCRIBED.getCode(),
                        Duration.ofSeconds(statusTtl));
            }
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    @Override
    public void unsubscribe(VoucherSubscribeDto dto) {
        if (dto == null || dto.getVoucherId() == null) {
            throw new HmdpFrameException("参数不能为空");
        }
        Long voucherId = dto.getVoucherId();
        Long userId = UserHolder.getUser().getId();
        String uid = String.valueOf(userId);

        SeckillVoucherFullModel seckillVoucher = seckillVoucherService.queryByVoucherId(voucherId);
        long ttlToEnd = 1L;
        if (seckillVoucher != null && seckillVoucher.getEndTime() != null) {
            ttlToEnd = Math.max(Duration.between(LocalDateTime.now(), seckillVoucher.getEndTime()).getSeconds(), 1L);
        }
        long statusTtl = ttlToEnd + Duration.ofDays(1).getSeconds();

        String purchasedKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_ORDER, voucherId);
        String subscribeUserKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_USER, voucherId);
        String subscribeZsetKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_ZSET, voucherId);
        RedisKeyBuild statusKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_SUBSCRIBE_STATUS, voucherId);

        RLock lock = redissonClient.getLock(SUBSCRIBE_LOCK_PREFIX + voucherId + ":" + userId);
        lock.lock();
        try {
            StringRedisTemplate raw = redisCache.raw();
            raw.opsForSet().remove(subscribeUserKey, uid);
            raw.opsForZSet().remove(subscribeZsetKey, uid);

            boolean purchased = Boolean.TRUE.equals(raw.opsForSet().isMember(purchasedKey, uid));
            int status = purchased ? SubscribeStatus.SUCCESS.getCode() : SubscribeStatus.UNSUBSCRIBED.getCode();
            redisCache.putHash(statusKey, uid, status, Duration.ofSeconds(statusTtl));
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    @Override
    public Integer getSubscribeStatus(VoucherSubscribeDto dto) {
        if (dto == null || dto.getVoucherId() == null) {
            throw new HmdpFrameException("参数不能为空");
        }
        Long voucherId = dto.getVoucherId();
        Long userId = UserHolder.getUser().getId();
        String uid = String.valueOf(userId);

        RedisKeyBuild statusKey = RedisKeyBuild.createRedisKey(
                RedisKeyManage.SECKILL_SUBSCRIBE_STATUS, voucherId);
        String purchasedKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_ORDER, voucherId);
        String subscribeUserKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_USER, voucherId);

        Integer status = redisCache.getForHash(statusKey,uid,Integer.class);
        if(status != null){
            return status;
        }

        StringRedisTemplate raw = redisCache.raw();
        if (Boolean.TRUE.equals(raw.opsForSet().isMember(purchasedKey, uid))) {
            redisCache.putHash(statusKey, uid, SubscribeStatus.SUCCESS.getCode(),
                    Duration.ofSeconds(statusTtlSeconds(voucherId)));
            return SubscribeStatus.SUCCESS.getCode();
        }

        if (Boolean.TRUE.equals(raw.opsForSet().isMember(subscribeUserKey, uid))) {
            return SubscribeStatus.SUBSCRIBED.getCode();
        }
        return SubscribeStatus.UNSUBSCRIBED.getCode();
    }

    private long statusTtlSeconds(Long voucherId) {
        SeckillVoucherFullModel voucher = seckillVoucherService.queryByVoucherId(voucherId);
        if (voucher == null || voucher.getEndTime() == null) {
            return Duration.ofDays(1).getSeconds() + 1L;
        }
        long ttlToEnd = Math.max(
                Duration.between(LocalDateTime.now(), voucher.getEndTime()).getSeconds(), 1L);
        return ttlToEnd + Duration.ofDays(1).getSeconds();
    }

    @Override
    public List<GetSubscribeStatusVo> getSubscribeStatusBatch(VoucherSubscribeBatchDto dto) {
        if(dto == null || dto.getVoucherIdList() ==null){
            throw new HmdpFrameException("参数不能为空");
        }
        List<Long> ids = dto.getVoucherIdList();
        if(ids.isEmpty()){
            return List.of();
        }
        for(Long id : ids){
            if(id ==  null){
               throw new HmdpFrameException("参数不能为空");
            }
        }
        StringRedisTemplate raw = redisCache.raw();
        String uid = String.valueOf(UserHolder.getUser().getId());

        List<String> statusKeys = ids.stream()
                .map(id -> RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_STATUS, id))
                .toList();
        List<Object> cachedValues = raw.executePipelined((RedisCallback<Object>) connection -> {
            byte[] field = raw.getStringSerializer().serialize(uid);
            for (String key : statusKeys) {
                byte[] rawKey = raw.getStringSerializer().serialize(key);
                connection.hashCommands().hGet(rawKey, field);
            }
            return null;
        });


        List<GetSubscribeStatusVo> result = new ArrayList<>(ids.size());
        for (int i = 0; i < ids.size(); i++) {
            Long voucherId = ids.get(i);
            Integer status = parseCachedStatus(cachedValues.get(i));
            if (status != null) {
                result.add(new GetSubscribeStatusVo(voucherId, status));
                continue;
            }
            // 缓存缺失：走单查的兜底逻辑，命中已购要回填 SUCCESS
            Integer resolved = resolveStatusWithoutCache(raw, voucherId, uid);
            result.add(new GetSubscribeStatusVo(voucherId, resolved));
        }
        return result;
    }
    private Integer resolveStatusWithoutCache(StringRedisTemplate raw, Long voucherId, String uid) {
        String purchasedKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_ORDER, voucherId);
        if (Boolean.TRUE.equals(raw.opsForSet().isMember(purchasedKey, uid))) {
            RedisKeyBuild statusKey = RedisKeyBuild.createRedisKey(
                    RedisKeyManage.SECKILL_SUBSCRIBE_STATUS, voucherId);
            redisCache.putHash(statusKey, uid, SubscribeStatus.SUCCESS.getCode(),
                    Duration.ofSeconds(statusTtlSeconds(voucherId)));
            return SubscribeStatus.SUCCESS.getCode();
        }
        String subscribeUserKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_SUBSCRIBE_USER, voucherId);
        if (Boolean.TRUE.equals(raw.opsForSet().isMember(subscribeUserKey, uid))) {
            return SubscribeStatus.SUBSCRIBED.getCode();
        }
        return SubscribeStatus.UNSUBSCRIBED.getCode();
    }
    private Integer parseCachedStatus(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return Integer.valueOf(new String(bytes, StandardCharsets.UTF_8));
        }
        return Integer.valueOf(value.toString());
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result addSeckillVoucherStock(VoucherStockAddDto dto) {
        if (dto == null || dto.getVoucherId() == null || dto.getAddStock() == null || dto.getAddStock() <= 0) {
            return Result.fail("参数错误：voucherId 和 addStock 必须为正数");
        }
        Long voucherId = dto.getVoucherId();
        int addStock = dto.getAddStock();
        boolean updated = seckillVoucherService.addStock(voucherId, addStock);
        if (!updated) {
            return Result.fail("优惠券不存在或增加库存失败");
        }
        TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        try {
                            redisCache.del(RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId));
                        } catch (Exception e) {
                            log.error("增加库存后清理 Redis 库存缓存失败 voucherId={}", voucherId, e);
                        }
                        for (int i = 0; i < addStock; i++) {
                            try {
                                boolean issued = seckillAutoIssueService
                                        .autoIssueVoucherToEarliestSubscriber(voucherId, null);
                                if (!issued) {
                                    break;
                                }
                            } catch (Exception e) {
                                log.error("增加库存后自动发券失败 voucherId={}", voucherId, e);
                                break;
                            }
                        }
                    }
                });
        return Result.ok(true);
    }

    @Override
    public void sendTestVoucherReminder(VoucherReminderTestDto dto) {
        if (dto == null || dto.getVoucherId() == null) {
            throw new HmdpFrameException("参数不能为空");
        }
        long delaySeconds = dto.getDelaySeconds() == null ? 10L : dto.getDelaySeconds();
        if (delaySeconds <= 0) {
            throw new HmdpFrameException("延迟秒数必须大于0");
        }
        Long beginEpoch = null;
        try {
            SeckillVoucherFullModel voucher = seckillVoucherService.queryByVoucherId(dto.getVoucherId());
            if (voucher != null && voucher.getBeginTime() != null) {
                beginEpoch = toEpochMilli(voucher.getBeginTime());
            }
        } catch (Exception e) {
            log.warn("测试提醒查询券失败 voucherId={}", dto.getVoucherId(), e);
        }
        if (beginEpoch == null) {
            beginEpoch = System.currentTimeMillis();
        }
        DelayedVoucherReminderMessage message =
                new DelayedVoucherReminderMessage(dto.getVoucherId(), beginEpoch);
        voucherReminderDelayedQueue.offer(JSONUtil.toJsonStr(message), delaySeconds, TimeUnit.SECONDS);
        log.info("测试开抢提醒已投递 voucherId={} delay={}s", dto.getVoucherId(), delaySeconds);
    }

    private void sendDelayedVoucherReminder(SeckillVoucher seckillVoucher) {
        if (seckillVoucher == null || seckillVoucher.getVoucherId() == null
                || seckillVoucher.getBeginTime() == null) {
            return;
        }
        LocalDateTime now = LocalDateTime.now();
        long secondsUntilBegin = Math.max(Duration.between(now, seckillVoucher.getBeginTime()).getSeconds(), 0L);
        long delaySeconds = secondsUntilBegin - reminderAheadSeconds;
        if (delaySeconds <= 0) {
            return;
        }
        DelayedVoucherReminderMessage message = new DelayedVoucherReminderMessage(
                seckillVoucher.getVoucherId(), toEpochMilli(seckillVoucher.getBeginTime()));
        voucherReminderDelayedQueue.offer(JSONUtil.toJsonStr(message), delaySeconds, TimeUnit.SECONDS);
        log.info("开抢前提醒已投递 voucherId={} delay={}s ahead={}s",
                seckillVoucher.getVoucherId(), delaySeconds, reminderAheadSeconds);
    }

    private long toEpochMilli(LocalDateTime time) {
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    private long ttlUntilEnd(LocalDateTime endTime) {
        long seconds = Duration.between(LocalDateTime.now(), endTime).getSeconds();
        return Math.max(1L, seconds + Duration.ofDays(1).getSeconds());
    }


}
