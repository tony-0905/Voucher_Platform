package com.hmdp.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RocketMQ 生产者配置：订单超时取消延迟消息用。
 * 直接用 rocketmq-client 4.9.7 原生 API，不引 rocketmq-spring-boot-starter。
 */
@Slf4j
@Configuration
public class RocketMqConfig {

    @Value("${rocketmq.name-server}")
    private String nameServer;

    @Value("${rocketmq.producer-group}")
    private String producerGroup;

    @Bean(destroyMethod = "shutdown")
    public DefaultMQProducer orderCancelProducer() throws MQClientException {
        DefaultMQProducer producer = new DefaultMQProducer(producerGroup);
        producer.setNamesrvAddr(nameServer);
        producer.setSendMsgTimeout(3000);
        producer.start();
        log.info("RocketMQ 延迟取消生产者已启动, namesrv={}, group={}", nameServer, producerGroup);
        return producer;
    }
}
