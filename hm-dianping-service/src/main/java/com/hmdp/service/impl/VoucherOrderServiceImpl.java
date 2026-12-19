package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.delay.OrderCancelMessage;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.enums.*;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.exception.VoucherOrderExistException;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.lua.SeckillVoucherDomain;
import com.hmdp.lua.SeckillVoucherOperate;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.mq.SeckillVoucherProducer;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.*;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RDelayedQueue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;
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
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private SeckillRollbackService rollbackService;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Resource(name = "orderCancelDelayedQueue")
    private RDelayedQueue<String> orderCancelDelayedQueue;

    @Resource
    private SeckillVoucherOperate seckillVoucherOperate;

    @Resource
    private SeckillVoucherProducer seckillVoucherProducer;

    @Resource
    private IVoucherOrderRouterService routerService;

    @Resource
    private IVoucherReconcileLogService reconcileLogService;

    @Value("${hmdp.order.cancel-delay-seconds:900}")
    private long cancelDelaySeconds;

    @Override
    public Result seckillVoucher(Long voucherId) {
        // 1. 获取用户
        Long userId = UserHolder.getUser().getId();

        // 1. 券详情（缓存）+ 库存 key 懒加载，必须在 Lua 之前
        SeckillVoucherFullModel sv = seckillVoucherService.queryByVoucherId(voucherId);
        seckillVoucherService.loadVoucherStock(voucherId);

        // 2. 生成订单号和 traceId
        long orderId = snowflakeIdGenerator.nextId();
        long traceId = snowflakeIdGenerator.nextId();
        long ttlSeconds = Math.max(1L,
                Duration.between(LocalDateTime.now(), sv.getEndTime()).getSeconds()
                        + Duration.ofDays(1).getSeconds());

        // 3. Lua 扣减：key 必须是带 hmdp- 前缀的完整 key
        List<String> keys = List.of(
                RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId).getRelKey(),
                RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_ORDER, voucherId).getRelKey(),
                RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_TRACE_LOG, voucherId).getRelKey());

        String[] args = {
                voucherId.toString(),
                userId.toString(),
                String.valueOf(toEpochMilli(sv.getBeginTime())),
                String.valueOf(toEpochMilli(sv.getEndTime())),
                String.valueOf(sv.getStatus()),
                String.valueOf(orderId),
                String.valueOf(traceId),
                String.valueOf(LogType.DEDUCT.getCode()),
                String.valueOf(ttlSeconds)
        };

        SeckillVoucherDomain domain = seckillVoucherOperate.execute(keys, args);
        if (domain == null) {
            throw new HmdpFrameException(BaseCode.SYSTEM_BUSY);
        }
        if (!Integer.valueOf(0).equals(domain.getCode())) {
            // 10003 未开始 / 10004 已结束 / 10005 库存不足 / 10006 已领取 / 10008 库存未加载 ...
            throw new HmdpFrameException(BaseCode.msgOf(domain.getCode()));
        }

        // 4. 发 Kafka：失败时在回调里回滚 Redis
        SeckillVoucherMessage msg = new SeckillVoucherMessage(
                UUID.randomUUID().toString(),
                userId, voucherId, orderId, traceId,
                domain.getBeforeQty(), domain.getDeductQty(), domain.getAfterQty(),
                System.currentTimeMillis(), Boolean.FALSE);
        seckillVoucherProducer.send(msg);

        return Result.ok(orderId);
    }

    private long toEpochMilli(LocalDateTime time) {
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    private void scheduleCancel(VoucherOrder order) {
        Runnable send = () -> {
            OrderCancelMessage message = new OrderCancelMessage(
                    order.getId(), order.getUserId(), order.getVoucherId());
            try {
                orderCancelDelayedQueue.offer(
                        JSONUtil.toJsonStr(message),
                        cancelDelaySeconds,
                        TimeUnit.SECONDS);
                log.info("投递延迟取消消息 orderId={}, delay={}s",
                        order.getId(), cancelDelaySeconds);
            } catch (Exception e) {
                log.error("投递延迟取消消息失败 orderId={}", order.getId(), e);
            }
        };

        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            send.run();
                        }
                    });
        } else {
            send.run();
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean createVoucherOrder(SeckillVoucherMessage msg) {
        // 1. 查重：只查有效订单（status=1）
        Long count = lambdaQuery()
                .eq(VoucherOrder::getUserId, msg.getUserId())
                .eq(VoucherOrder::getVoucherId, msg.getVoucherId())
                .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
                .count();
        if (count > 0) {
            log.info("用户已领取过该券 orderId={}", msg.getOrderId());
            throw new VoucherOrderExistException(msg.getOrderId());
        }

        // 2. 扣 DB 库存：DB 是最终真相
        boolean success = seckillVoucherService.lambdaUpdate()
                .setSql("stock = stock - 1")
                .eq(SeckillVoucher::getVoucherId, msg.getVoucherId())
                .gt(SeckillVoucher::getStock, 0)
                .update();
        if (!success) {
            throw new HmdpFrameException(BaseCode.SECKILL_STOCK_INSUFFICIENT);
        }

        // 3. 写订单
        VoucherOrder order = new VoucherOrder()
                .setId(msg.getOrderId())
                .setUserId(msg.getUserId())
                .setVoucherId(msg.getVoucherId())
                .setStatus(OrderStatus.NORMAL.getCode())
                .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
                .setCreateTime(LocalDateTime.now());
        //保存订单
        save(order);

        // 4. 写路由：和订单同一个事务（分库键都是 user_id，落同一个物理库）
        routerService.save(new VoucherOrderRouter()
                .setId(snowflakeIdGenerator.nextId())
                .setOrderId(order.getId())
                .setUserId(msg.getUserId())
                .setVoucherId(msg.getVoucherId())
                .setCreateTime(LocalDateTime.now())
                .setUpdateTime(LocalDateTime.now()));

        // 5. 写对账流水：和订单同一个事务
        reconcileLogService.saveDeductLog(msg);

        // 6. 延迟取消队列（事务提交后投递）
        scheduleCancel(order);

        return true;
    }

    @Override
    public Result getOrder(Long orderId) {
        Long userId = UserHolder.getUser().getId();
        VoucherOrderRouter  router = routerService.getByOrderId(orderId);
        if(router == null){
            return Result.fail("订单不存在");
        }
        if (!router.getUserId().equals(userId)) {
            return Result.fail("订单不属于当前用户,无权查看");
        }
        VoucherOrder order = lambdaQuery()
                .eq(VoucherOrder::getId, orderId)
                .eq(VoucherOrder::getUserId,userId)
                .eq(VoucherOrder::getVoucherId, router.getVoucherId())
                .one();
        return order == null ? Result.fail("订单创建中请稍后") : Result.ok(order);

    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result cancelOrder(Long orderId) {
        Long userId = UserHolder.getUser().getId();
        VoucherOrderRouter router = routerService.getByOrderId(orderId);
        if (router == null) {
            return Result.fail("订单不存在");
        }
        if (!router.getUserId().equals(userId)) {
            return Result.fail("无权取消");
        }
        VoucherOrder order = lambdaQuery()
                .eq(VoucherOrder::getId, orderId)
                .eq(VoucherOrder::getUserId, userId)
                .eq(VoucherOrder::getVoucherId, router.getVoucherId())
                .one();
        if (order == null || !Integer.valueOf(OrderStatus.NORMAL.getCode()).equals(order.getStatus())) {
            return Result.fail("订单不存在或已取消");
        }
        doCancel(order, BusinessType.CANCEL, "user cancel");
        return Result.ok(true);
    }

    private void doCancel(VoucherOrder order, BusinessType businessType, String detail) {
        Long voucherId = order.getVoucherId();
        Long userId = order.getUserId();

        // 1. 订单状态：正常(1) → 已取消(2)。条件更新，防并发重复取消
        boolean updated = lambdaUpdate()
                .set(VoucherOrder::getStatus, OrderStatus.CANCEL.getCode())
                .set(VoucherOrder::getUpdateTime, LocalDateTime.now())
                .eq(VoucherOrder::getId, order.getId())
                .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
                .update();
        if (!updated) {
            throw new HmdpFrameException("取消失败，请重试");
        }

        // 2. DB 库存 +1（带 stock < init_stock 上限）
        SeckillVoucher sv = seckillVoucherService.lambdaQuery()
                .eq(SeckillVoucher::getVoucherId, voucherId)
                .one();
        if (sv == null) {
            throw new HmdpFrameException(BaseCode.VOUCHER_NOT_EXIST);
        }
        int stockBefore = sv.getStock();
        if (!seckillVoucherService.rollbackStock(voucherId)) {
            throw new HmdpFrameException("恢复库存失败");
        }

        // 3. 写恢复流水（恢复方向：before=恢复前库存，after=恢复后库存）
        reconcileLogService.saveRestoreLog(order.getId(), userId, voucherId,
                snowflakeIdGenerator.nextId(), stockBefore, stockBefore + 1,
                businessType, detail);

        // 4. Redis 恢复放到事务提交后：DB 没提交成功就不改 Redis
        TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        rollbackService.restore(voucherId, userId, order.getId(),
                                stockBefore, stockBefore + 1, true, detail);
                    }
                });
    }



    @Override
    @Transactional(rollbackFor = Exception.class)
    public void cancelIfUnpaid(Long orderId) {
        VoucherOrderRouter router = routerService.getByOrderId(orderId);
        if (router == null) {
            log.info("延迟取消：路由不存在，跳过 orderId={}", orderId);
            return;
        }
        VoucherOrder order = lambdaQuery()
                .eq(VoucherOrder::getId, orderId)
                .eq(VoucherOrder::getUserId, router.getUserId())
                .eq(VoucherOrder::getVoucherId, router.getVoucherId())
                .one();
        if (order == null || !Integer.valueOf(OrderStatus.NORMAL.getCode()).equals(order.getStatus())) {
            log.info("延迟取消：订单无需取消 orderId={}", orderId);
            return;
        }
        doCancel(order, BusinessType.TIMEOUT, "timeout cancel");
    }
}
