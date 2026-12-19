package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.exception.VoucherOrderExistException;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillRollbackService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SeckillVoucherConsumer {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private SeckillRollbackService rollbackService;

    @Value("${hmdp.kafka.message-timeout-ms:30000}")
    private long messageTimeoutMs;

    @KafkaListener(topics = "${hmdp.kafka.topic.seckill-voucher}")
    public void onMessage(String value, Acknowledgment ack) {

        // 毒消息（JSON 解析失败 / 空消息）：重试也没用，直接 ack 丢弃，避免触发默认重试阻塞分区
        SeckillVoucherMessage msg;
        try {
            msg = JSONUtil.toBean(value, SeckillVoucherMessage.class);
            if (msg == null || msg.getOrderId() == null) {
                throw new IllegalArgumentException("消息体为空或缺 orderId");
            }
        } catch (Exception e) {
            log.error("秒杀消息解析失败，直接丢弃并 ack：{}", value, e);
            ack.acknowledge();
            return;
        }

        log.info("收到秒杀消息：{}", value);
        long delay = System.currentTimeMillis() - msg.getProducerTime();
        if (delay > messageTimeoutMs) {
            log.warn("秒杀消息延迟 {}ms（阈值 {}ms），丢弃，orderId={}", delay, messageTimeoutMs, msg.getOrderId());
            rollbackService.rollbackAfterDeduct(msg, true, "timeout");
            ack.acknowledge();
            return;
        }

        try {
            voucherOrderService.createVoucherOrder(msg);
        } catch (VoucherOrderExistException e) {
            // 订单已存在：之前其实成功了（重复消费/重试），不能 srem 用户
            log.warn("订单已存在，跳过，orderId={}", msg.getOrderId());
            rollbackService.rollbackAfterDeduct(msg, false, "order exist");
            ack.acknowledge();
            return;
        } catch (Exception e) {
            log.error("创建订单失败，orderId={}", msg.getOrderId(), e);
            rollbackService.rollbackAfterDeduct(msg, true, "consume failed");
            // 失败已补偿，ack 掉；不 ack 会重新投递 → 重复补偿
            ack.acknowledge();
            return;
        }

        // 订单已提交成功，后续清理订阅/统计 Top 买家/通知都是旁路，失败不影响订单与 ACK
        try {
            voucherOrderService.afterConsumeSuccess(msg);
        } catch (Exception e) {
            log.error("消费成功后续处理失败，不影响已落库订单 orderId={}", msg.getOrderId(), e);
        }
        ack.acknowledge();
    }
}
