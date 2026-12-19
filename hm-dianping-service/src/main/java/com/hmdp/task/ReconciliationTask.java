package com.hmdp.task;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.enums.LogType;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Slf4j
@Component
public class ReconciliationTask {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private StringRedisTemplate redis;

    @Resource
    private RedissonClient redisson;

    /** 每 5 分钟跑一次；多实例下用 Redisson 锁保证只有一个实例在干活 */
    @Scheduled(cron = "0 */5 * * * ?")// 每 5 分钟跑一次对账
    public void run() {
        RLock lock = redisson.getLock("lock:reconcile:seckill");
        if (!lock.tryLock()) {
            return;
        }
        try {
            List<SeckillVoucher> list = seckillVoucherService.list();
            for (SeckillVoucher sv : list) {
                try {
                    reconcile(sv.getVoucherId());
                } catch (Exception e) {
                    log.error("对账失败 voucherId={}", sv.getVoucherId(), e);
                }
            }
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void reconcile(Long voucherId) {
        String traceKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_TRACE_LOG, voucherId).getRelKey();
        Map<Object, Object> traceMap = redis.opsForHash().entries(traceKey);
        if (traceMap.isEmpty()) {
            return;
        }

        for (Map.Entry<Object, Object> e : traceMap.entrySet()) {
            String traceId = String.valueOf(e.getKey());
            JSONObject trace = JSONUtil.parseObj(String.valueOf(e.getValue()));
            if (trace.getInt("logType") != LogType.DEDUCT.getCode()) {
                continue;   // 只看扣减流水；恢复流水不需要对账
            }

            Long orderId = trace.getLong("orderId");
            Long userId = trace.getLong("userId");

            // 用 id + userId + voucherId 查订单：分库分表键齐全，精确命中 1 张表
            VoucherOrder order = voucherOrderService.lambdaQuery()
                    .eq(VoucherOrder::getId, orderId)
                    .eq(VoucherOrder::getUserId, userId)
                    .eq(VoucherOrder::getVoucherId, voucherId)
                    .one();
            if (order != null) {
                continue;   // 订单已落库，正常
            }

            // 给消费者 10s + 2s 缓冲，别把正在处理的订单误判
            long ts = trace.getLong("ts");
            if (System.currentTimeMillis() - ts < 12_000L) {
                continue;
            }

            log.error("对账发现 Redis 扣减但 DB 无订单，voucherId={}, orderId={}, userId={}",
                    voucherId, orderId, userId);

            // 1. 删库存 key：下次请求 loadVoucherStock 从 DB 重载真实库存
            String stockKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId).getRelKey();
            redis.delete(stockKey);

            // 2. 放开用户资格
            String userKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_ORDER, voucherId).getRelKey();
            redis.opsForSet().remove(userKey, String.valueOf(userId));

            // 3. 删掉这条脏流水
            redis.opsForHash().delete(traceKey, traceId);
        }
    }
}