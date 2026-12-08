package com.hmdp.delay;

import cn.hutool.json.JSONUtil;
import com.hmdp.delay.OrderCancelMessage;
import com.hmdp.service.IVoucherOrderService;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBlockingQueue;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class OrderCancelDelayConsumer implements ApplicationRunner {

    private final RBlockingQueue<String> queue;
    private final IVoucherOrderService voucherOrderService;

    private volatile boolean running = true;
    private Thread worker;

    public OrderCancelDelayConsumer(
            @Qualifier("orderCancelQueue") RBlockingQueue<String> queue,
            IVoucherOrderService voucherOrderService) {
        this.queue = queue;
        this.voucherOrderService = voucherOrderService;
    }

    @Override
    public void run(ApplicationArguments args) {
        worker = new Thread(this::loop, "delay-order-cancel");
        worker.setDaemon(true);
        worker.start();
        log.info("订单延迟取消消费者已启动");
    }

    private void loop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            String payload = null;
            try {
                payload = queue.take();
                OrderCancelMessage message =
                        JSONUtil.toBean(payload, OrderCancelMessage.class);
                log.info("收到延迟取消消息 orderId={}", message.getOrderId());
                voucherOrderService.cancelIfUnpaid(message.getOrderId());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.error("延迟取消订单失败, payload={}", payload, e);
            }
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
        }
    }
}