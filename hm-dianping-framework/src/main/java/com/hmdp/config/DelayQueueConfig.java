package com.hmdp.config;

import org.redisson.api.RBlockingQueue;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DelayQueueConfig {

    public static final String ORDER_CANCEL_QUEUE = "hmdp:delay:order:cancel";
    public static final String VOUCHER_REMINDER_QUEUE = "hmdp:delay:voucher:reminder";

    @Bean
    public RBlockingQueue<String> orderCancelQueue(RedissonClient client) {
        return client.getBlockingQueue(ORDER_CANCEL_QUEUE, StringCodec.INSTANCE);
    }

    @Bean
    public RDelayedQueue<String> orderCancelDelayedQueue(
            RedissonClient client,
            @Qualifier("orderCancelQueue") RBlockingQueue<String> queue) {
        return client.getDelayedQueue(queue);
    }

    @Bean
    public RBlockingQueue<String> voucherReminderQueue(RedissonClient client) {
        return client.getBlockingQueue(VOUCHER_REMINDER_QUEUE, StringCodec.INSTANCE);
    }

    @Bean
    public RDelayedQueue<String> voucherReminderDelayedQueue(
            RedissonClient client,
            @Qualifier("voucherReminderQueue") RBlockingQueue<String> queue) {
        return client.getDelayedQueue(queue);
    }
}
