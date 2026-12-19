package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.delay.OrderCancelMessage;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * 订单取消延迟消息生产者：RocketMQ 4.x 延迟消息。
 * setDelayTimeLevel(level) 告诉 broker 先暂存到 SCHEDULE 主题，到期后再投递到原 topic；
 * 级别和延迟时间由 broker messageDelayLevel 配置决定（本项目 15 = 15 分钟，测试用 1 = 1 秒）。
 */
@Slf4j
@Component
public class RocketMqOrderCancelProducer {

    @Resource
    private DefaultMQProducer orderCancelProducer;

    @Value("${rocketmq.topic}")
    private String topic;

    @Value("${hmdp.order.cancel-delay-level:15}")
    private int delayLevel;

    public void sendDelay(OrderCancelMessage message) {
        Message msg = new Message(
                topic,
                "order-cancel",
                String.valueOf(message.getOrderId()),
                JSONUtil.toJsonStr(message).getBytes(StandardCharsets.UTF_8));
        msg.setDelayTimeLevel(delayLevel);
        try {
            SendResult result = orderCancelProducer.send(msg);
            log.info("RocketMQ 延迟取消消息已发送 orderId={}, delayLevel={}, msgId={}, status={}",
                    message.getOrderId(), delayLevel, result.getMsgId(), result.getSendStatus());
        } catch (Exception e) {
            log.error("RocketMQ 延迟取消消息发送失败 orderId={}", message.getOrderId(), e);
            throw new RuntimeException("RocketMQ 延迟取消消息发送失败 orderId=" + message.getOrderId(), e);
        }
    }
}
