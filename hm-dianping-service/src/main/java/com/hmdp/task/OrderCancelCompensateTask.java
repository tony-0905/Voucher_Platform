package com.hmdp.task;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.enums.OrderStatus;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.service.IVoucherOrderService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 订单超时取消的 DB 兜底扫描：
 * RocketMQ 延迟消息负责准点取消；若建单 afterCommit 发送失败、Broker 丢消息或重试耗尽进 DLQ，
 * 本任务扫描超过 timeout 仍为 NORMAL 的订单，调用幂等的 cancelIfUnpaid 补偿取消（DB 库存+1、恢复流水、Redis 恢复）。
 */
@Slf4j
@Component
public class OrderCancelCompensateTask {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private RedissonClient redisson;

    @Value("${hmdp.order.cancel-scan.timeout-seconds:900}")
    private long timeoutSeconds;

    @Value("${hmdp.order.cancel-scan.batch-size:200}")
    private int batchSize;

    @Value("${hmdp.order.cancel-scan.since:}")
    private String since;

    /** 多实例用 Redisson 锁避免重复扫；单批最多 batchSize 条，扫不完下轮继续 */
    @Scheduled(fixedDelayString = "${hmdp.order.cancel-scan.interval-ms:60000}",
            initialDelayString = "${hmdp.order.cancel-scan.initial-delay-ms:30000}")
    public void scanAndCancel() {
        RLock lock = redisson.getLock("lock:order:cancel:compensate");
        if (!lock.tryLock()) {
            return;
        }
        try {
            LocalDateTime deadline = LocalDateTime.now().minusSeconds(timeoutSeconds);
            int limit = Math.max(1, Math.min(batchSize, 1000));
            // 不带分片键：ShardingSphere 广播到 4 张订单物理表，再按 create_time 归并取前 limit 条
            var query = voucherOrderService.lambdaQuery()
                    .select(VoucherOrder::getId, VoucherOrder::getCreateTime)
                    .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
                    .lt(VoucherOrder::getCreateTime, deadline);
            if (StringUtils.hasText(since)) {
                query.ge(VoucherOrder::getCreateTime, LocalDateTime.parse(since.trim()));
            }
            List<VoucherOrder> stale = query
                    .orderByAsc(VoucherOrder::getCreateTime)
                    .last("LIMIT " + limit)
                    .list();
            if (stale.isEmpty()) {
                return;
            }
            log.info("订单超时兜底扫描：发现 {} 条未支付订单（createTime < {}），开始补偿取消", stale.size(), deadline);
            int processed = 0;
            for (VoucherOrder order : stale) {
                try {
                    voucherOrderService.cancelIfUnpaid(order.getId());
                    processed++;
                } catch (HmdpFrameException e) {
                    // 与 RocketMQ 延迟消息/人工取消并发时，条件更新失败；订单已不是正常状态，下一轮不会再扫到
                    log.info("订单超时兜底取消跳过 orderId={}, reason={}", order.getId(), e.getMessage());
                } catch (Exception e) {
                    log.error("订单超时兜底取消失败，下一轮继续重试 orderId={}", order.getId(), e);
                }
            }
            log.info("订单超时兜底扫描完成：命中 {} 条，处理 {} 条", stale.size(), processed);
        } catch (Exception e) {
            log.error("订单超时兜底扫描异常", e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
