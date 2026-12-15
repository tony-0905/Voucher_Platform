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
        // key 用 userId：同一用户进同一分区，天然串行，减少同用户并发重复下单
        kafkaTemplate.send(topic, String.valueOf(msg.getUserId()), json)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("发送秒杀消息失败，orderId={}", msg.getOrderId(), ex);
                        // Redis 已经扣了，消息没发出去 → 必须回滚
                        try {
                            rollbackService.rollbackAfterDeduct(msg, true, "send failed");
                        } catch (Exception e) {
                            log.error("发送失败后回滚也失败，orderId={}", msg.getOrderId(), e);
                        }
                    }
                });
    }
}