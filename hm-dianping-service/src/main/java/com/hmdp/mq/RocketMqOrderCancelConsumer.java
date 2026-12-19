package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.delay.OrderCancelMessage;
import com.hmdp.service.IVoucherOrderService;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 订单取消延迟消息消费者：RocketMQ 到期投递后，调用幂等的 cancelIfUnpaid 关闭未支付订单。
 * 用 ApplicationRunner 保证 Spring 全部初始化完成后再启动 consumer。
 */
@Slf4j
@Component
public class RocketMqOrderCancelConsumer implements ApplicationRunner, MessageListenerConcurrently {

    @Value("${rocketmq.name-server}")
    private String nameServer;

    @Value("${rocketmq.consumer-group}")
    private String consumerGroup;

    @Value("${rocketmq.topic}")
    private String topic;

    @Resource
    private IVoucherOrderService voucherOrderService;

    private DefaultMQPushConsumer consumer;

    @Override
    public void run(ApplicationArguments args) {
        try {
            consumer = new DefaultMQPushConsumer(consumerGroup);
            consumer.setNamesrvAddr(nameServer);
            consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            consumer.subscribe(topic, "*");
            consumer.registerMessageListener(this);
            consumer.start();
            log.info("RocketMQ 延迟取消消费者已启动, namesrv={}, group={}, topic={}",
                    nameServer, consumerGroup, topic);
        } catch (Exception e) {
            log.error("RocketMQ 延迟取消消费者启动失败, group={}, topic={}", consumerGroup, topic, e);
        }
    }

    @Override
    public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
        for (MessageExt msg : msgs) {
            String body = null;
            try {
                body = new String(msg.getBody(), StandardCharsets.UTF_8);
                OrderCancelMessage m = JSONUtil.toBean(body, OrderCancelMessage.class);
                if (m == null || m.getOrderId() == null) {
                    log.error("RocketMQ 延迟取消消息非法（缺 orderId），丢弃 msgId={}, body={}", msg.getMsgId(), body);
                    continue;
                }
                log.info("收到 RocketMQ 延迟取消消息 orderId={}, msgId={}, reconsumeTimes={}",
                        m.getOrderId(), msg.getMsgId(), msg.getReconsumeTimes());
                voucherOrderService.cancelIfUnpaid(m.getOrderId());
            } catch (Exception e) {
                // 业务异常：让 RocketMQ 稍后重投；cancelIfUnpaid 幂等，重复消费安全
                log.error("处理 RocketMQ 延迟取消消息失败，返回重试 msgId={}, body={}", msg.getMsgId(), body, e);
                return ConsumeConcurrentlyStatus.RECONSUME_LATER;
            }
        }
        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
    }

    @PreDestroy
    public void stop() {
        if (consumer != null) {
            consumer.shutdown();
            log.info("RocketMQ 延迟取消消费者已关闭");
        }
    }
}
