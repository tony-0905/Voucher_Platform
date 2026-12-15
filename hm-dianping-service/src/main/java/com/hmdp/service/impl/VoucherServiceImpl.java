package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.dto.Result;
import com.hmdp.entity.Voucher;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import jakarta.annotation.Resource;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisCache redisCache;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 查询优惠券信息
        List<Voucher> vouchers = getBaseMapper().queryVoucherOfShop(shopId);
        // 返回结果
        return Result.ok(vouchers);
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
                    }
                }
        );

        return voucherId;


    }

    private long ttlUntilEnd(LocalDateTime endTime) {
        long seconds = Duration.between(LocalDateTime.now(), endTime).getSeconds();
        return Math.max(1L, seconds + Duration.ofDays(1).getSeconds());
    }


}
