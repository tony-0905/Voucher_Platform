package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.redis.RedisKeyBuild;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Redis Outbox 转发器：
 * Lua 扣减库存时把消息原子写入 Redis Stream（hmdp-seckill:outbox），
 * 本组件后台消费该 Stream，把消息转发到 Kafka，成功才 XACK + XDEL，失败留在 PEL 重试。
 */
@Slf4j
@Component
public class SeckillOutboxRelay {

    private static final String GROUP = "mq-relay";
    private static final String CONSUMER = "relay-1";

    @Resource
    private StringRedisTemplate redis;

    @Resource
    private KafkaTemplate<String, String> kafkaTemplate;

    @Value("${hmdp.kafka.topic.seckill-voucher}")
    private String topic;

    private volatile boolean running = true;
    private Thread worker;
    private String outboxKey;

    @PostConstruct
    public void start() {
        outboxKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_OUTBOX).getRelKey();
        // 消费组不存在就创建（offset=0）；已存在会抛 BUSYGROUP，忽略即可
        try {
            redis.opsForStream().createGroup(outboxKey, ReadOffset.from("0"), GROUP);
        } catch (Exception e) {
            log.info("Outbox 消费组已存在，跳过创建: {}", e.getMessage());
        }
        worker = new Thread(this::loop, "seckill-outbox-relay");
        worker.setDaemon(true);
        worker.start();
        log.info("Redis Outbox relay 启动, stream={}", outboxKey);
    }

    @PreDestroy
    public void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
        }
    }

    private void loop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                // 1. 优先处理自己 PEL 里未确认的（上次发送失败 / 重启遗留）
                if (drainPending()) {
                    continue;
                }
                // 2. 再读新消息（阻塞 1 秒）
                List<MapRecord<String, Object, Object>> records = redis.opsForStream().read(
                        Consumer.from(GROUP, CONSUMER),
                        StreamReadOptions.empty().count(50).block(Duration.ofSeconds(1)),
                        StreamOffset.create(outboxKey, ReadOffset.lastConsumed()));
                if (records == null || records.isEmpty()) {
                    continue;
                }
                for (MapRecord<String, Object, Object> record : records) {
                    if (!relayOne(record)) {
                        break; // 发送失败：留着 pending，下一轮先重试 pending
                    }
                }
            } catch (Exception e) {
                if (!running) {
                    break;
                }
                log.warn("Outbox relay 循环异常: {}", e.getMessage());
                sleep(1000);
            }
        }
    }

    /** 返回 true 表示本轮处理过 pending（调用方先不读新消息，优先重试旧消息） */
    private boolean drainPending() {
        boolean any = false;
        for (int i = 0; i < 20 && running; i++) {
            List<MapRecord<String, Object, Object>> pending = redis.opsForStream().read(
                    Consumer.from(GROUP, CONSUMER),
                    StreamReadOptions.empty().count(50),
                    StreamOffset.create(outboxKey, ReadOffset.from("0")));
            if (pending == null || pending.isEmpty()) {
                break;
            }
            any = true;
            for (MapRecord<String, Object, Object> record : pending) {
                if (!relayOne(record)) {
                    sleep(1000);
                    return true;
                }
            }
        }
        return any;
    }

    /** 转发一条：成功 XACK + XDEL 返回 true；失败不 ack 不删，返回 false */
    private boolean relayOne(MapRecord<String, Object, Object> record) {
        try {
            String payload = String.valueOf(record.getValue().get("payload"));
            String userId = JSONUtil.parseObj(payload).getStr("userId");
            kafkaTemplate.send(topic, userId, payload).get(3, TimeUnit.SECONDS);
            redis.opsForStream().acknowledge(outboxKey, GROUP, record.getId());
            redis.opsForStream().delete(outboxKey, record.getId());
            return true;
        } catch (Exception e) {
            log.warn("Outbox 转发 Kafka 失败，留待重试 recordId={}, err={}", record.getId(), e.getMessage());
            return false;
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}