package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.service.SeckillRollbackService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SeckillVoucherProducer {

    @Resource
    private KafkaTemplate<String, String> kafkaTemplate;

    @Resource
    private SeckillRollbackService rollbackService;

    @Value("${hmdp.kafka.topic.seckill-voucher}")
    private String topic;

    public void send(SeckillVoucherMessage msg) {
        String json = JSONUtil.toJsonStr(msg);
        try {
            // key 用 userId：同一用户进同一分区，天然串行，减少同用户并发重复下单
            kafkaTemplate.send(topic, String.valueOf(msg.getUserId()), json)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("发送秒杀消息失败，orderId={}", msg.getOrderId(), ex);
                            // Redis 已经扣了，消息没发出去 → 必须回滚
                            rollback(msg, "send failed");
                        }
                    });
        } catch (Exception ex) {
            // 与 plus 的 AbstractProducerHandler 对齐：send() 同步抛异常（如 max.block.ms 超时）也回滚 Redis
            log.error("发送秒杀消息同步异常，orderId={}", msg.getOrderId(), ex);
            rollback(msg, "send failed sync");
        }
    }

    private void rollback(SeckillVoucherMessage msg, String reason) {
        try {
            rollbackService.rollbackAfterDeduct(msg, true, reason);
        } catch (Exception e) {
            log.error("发送失败后回滚也失败，orderId={}", msg.getOrderId(), e);
        }
    }
}