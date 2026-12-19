package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.cache.SeckillVoucherLocalCache;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.enums.BaseCode;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillVoucherService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * <p>
 * 秒杀优惠券表，与优惠券是一对一关系 服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class SeckillVoucherServiceImpl extends ServiceImpl<SeckillVoucherMapper, SeckillVoucher> implements ISeckillVoucherService {


    @Resource
    private RedisCache redisCache;


    @Resource
    private VoucherMapper voucherMapper;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private SeckillVoucherLocalCache seckillVoucherLocalCache;

    @Override
    public void loadVoucherStock(Long voucherId) {
        RedisKeyBuild stockKey = RedisKeyBuild.createRedisKey(
                RedisKeyManage.SECKILL_STOCK,voucherId
        );
        //卷已经在缓存中存在
        if(redisCache.hasKey(stockKey)){
            return;
        }
        RLock lock = redissonClient.getLock("lock:seckill:stock:" + voucherId);
        lock.lock();
        try {
            if(redisCache.hasKey(stockKey)){
                return;
            }
            SeckillVoucher seckillVoucher = lambdaQuery().
                    eq(SeckillVoucher::getVoucherId,voucherId).one();
            if(seckillVoucher == null){
                throw new HmdpFrameException(BaseCode.VOUCHER_NOT_EXIST);
            }
            redisCache.set(stockKey,String.valueOf(seckillVoucher.getStock()),
                    Duration.ofSeconds(ttlUntilEnd(seckillVoucher.getEndTime())));
        }finally {
            if(lock.isHeldByCurrentThread()){
                lock.unlock();
            }

        }
    }

    @Override
    public SeckillVoucherFullModel queryByVoucherId(Long voucherId) {
        // 先查本地缓存 Caffeine L1
        RedisKeyBuild voucherKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_VOUCHER, voucherId);
        String localKey = voucherKey.getRelKey();
        SeckillVoucherFullModel localCache = seckillVoucherLocalCache.get(localKey);
        if (localCache != null) {
            return localCache;
        }

        // 本地未命中再查 Redis
        SeckillVoucherFullModel cache = redisCache.get(voucherKey, SeckillVoucherFullModel.class);
        if (cache != null) {
            seckillVoucherLocalCache.put(localKey, cache);
            return cache;
        }
        RedisKeyBuild nullKey = RedisKeyBuild.createRedisKey(
                RedisKeyManage.SECKILL_VOUCHER_NULL, voucherId
        );
        if (redisCache.hasKey(nullKey)) {
            seckillVoucherLocalCache.invalidate(localKey);
            throw new HmdpFrameException(BaseCode.VOUCHER_NOT_EXIST);
        }
        // 抢锁重建
        RLock lock = redissonClient.getLock("lock:seckill:voucher:" + voucherId);
        lock.lock();
        try {
            // 再查 Redis 缓存
            cache = redisCache.get(voucherKey, SeckillVoucherFullModel.class);
            if (cache != null) {
                log.info("缓存命中");
                seckillVoucherLocalCache.put(localKey, cache);
                return cache;
            }
            if (redisCache.hasKey(nullKey)) {
                seckillVoucherLocalCache.invalidate(localKey);
                throw new HmdpFrameException(BaseCode.VOUCHER_NOT_EXIST);
            }
            SeckillVoucher seckillVoucher = lambdaQuery().
                    eq(SeckillVoucher::getVoucherId, voucherId).one();

            Voucher voucher = voucherMapper.selectById(voucherId);
            if (seckillVoucher == null || voucher == null) {
                // 查不到也写 Redis：空值标记，短 TTL 挡缓存穿透
                redisCache.set(nullKey, "1", Duration.ofMinutes(5));
                seckillVoucherLocalCache.invalidate(localKey);
                throw new HmdpFrameException(BaseCode.VOUCHER_NOT_EXIST);
            }
            SeckillVoucherFullModel model = new SeckillVoucherFullModel();
            BeanUtil.copyProperties(seckillVoucher, model);
            model.setShopId(voucher.getShopId())
                    .setStatus(voucher.getStatus())
                    .setStock(null);
            Long ttl = Duration.between(LocalDateTime.now(),
                    seckillVoucher.getEndTime()).getSeconds();
            redisCache.set(voucherKey, model, Duration.ofSeconds(Math.max(1L, ttl)));
            seckillVoucherLocalCache.put(localKey, model);

            return model;
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }

    }

    @Override
    public void evictVoucherCache(Long voucherId) {
        if (voucherId == null) {
            return;
        }
        RedisKeyBuild voucherKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_VOUCHER, voucherId);
        RedisKeyBuild nullKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_VOUCHER_NULL, voucherId);
        seckillVoucherLocalCache.invalidate(voucherKey.getRelKey());
        redisCache.del(voucherKey, nullKey);
    }

    @Override
    public boolean rollbackStock(Long voucherId) {
        return getBaseMapper().rollbackStock(voucherId) > 0;
    }

    @Override
    public boolean addStock(Long voucherId, int delta) {
        return getBaseMapper().addStock(voucherId, delta) > 0;
    }

    private long ttlUntilEnd(LocalDateTime endTime) {
        long seconds = Duration.between(LocalDateTime.now(), endTime).getSeconds();
        return Math.max(1L, seconds + Duration.ofDays(1).getSeconds());
    }
}
