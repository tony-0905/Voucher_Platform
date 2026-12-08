package com.hmdp.id;

import jakarta.annotation.Resource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnowflakeIdGeneratorTest {

    private static final long WORKER_ID = 1L;
    private static final long DATA_CENTER_ID = 1L;

    private static final long EPOCH = 1288834974657L;
    private static final int SEQ_BITS = 12;
    private static final int WORKER_SHIFT = 12;
    private static final int DC_SHIFT = 17;
    private static final int TS_SHIFT = 22;
    private static final long MAX_SEQ = (1L << SEQ_BITS) - 1;
    private static final long MAX_NODE = (1L << 5) - 1;

    private final SnowflakeIdGenerator generator =
            new SnowflakeIdGenerator(WORKER_ID, DATA_CENTER_ID);

    @Test
    void singleThreadIdsShouldBeUnique() {
        int count = 100_000;
        Set<Long> ids = new HashSet<>(count * 2);

        for (int i = 0; i < count; i++) {
            long id = generator.nextId();
            assertTrue(ids.add(id), "出现重复 ID，序号=" + i + "，id=" + id);
        }

        assertEquals(count, ids.size());
    }

    @Test
    void multiThreadIdsShouldBeUnique() throws Exception {
        int threadCount = 10;
        int perThread = 10_000;

        ExecutorService pool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<List<Long>>> futures = new ArrayList<>(threadCount);

        try {
            for (int t = 0; t < threadCount; t++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    List<Long> local = new ArrayList<>(perThread);
                    for (int i = 0; i < perThread; i++) {
                        local.add(generator.nextId());
                    }
                    return local;
                }));
            }

            start.countDown();

            Set<Long> ids = new HashSet<>(threadCount * perThread * 2);
            for (Future<List<Long>> future : futures) {
                for (Long id : future.get(30, TimeUnit.SECONDS)) {
                    assertTrue(ids.add(id), "并发场景出现重复 ID：" + id);
                }
            }

            assertEquals(threadCount * perThread, ids.size());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void idShouldCarryExpectedBits() {
        long before = System.currentTimeMillis();
        long id = generator.nextId();
        long after = System.currentTimeMillis();

        assertTrue(id > 0, "ID 必须是正数");

        long timestamp = (id >>> TS_SHIFT) + EPOCH;
        assertTrue(timestamp >= before && timestamp <= after,
                "时间戳位解出来的时间不在生成区间内：" + timestamp);

        assertEquals(WORKER_ID, (id >>> WORKER_SHIFT) & MAX_NODE);
        assertEquals(DATA_CENTER_ID, (id >>> DC_SHIFT) & MAX_NODE);

        long sequence = id & MAX_SEQ;
        assertTrue(sequence >= 0 && sequence <= MAX_SEQ, "序列号越界：" + sequence);
    }

    @Test
    void idsShouldIncreaseInSingleThread() {
        long previous = generator.nextId();

        for (int i = 0; i < 10_000; i++) {
            long current = generator.nextId();
            assertTrue(current > previous,
                    "单线程内 ID 没有递增，previous=" + previous + "，current=" + current);
            previous = current;
        }
    }

    @Test
    void idShouldBe19Digits() {
        long id = generator.nextId();
        assertEquals(19, String.valueOf(id).length(), "雪花 ID 应为 19 位：" + id);
    }

    @Test
    void invalidWorkerOrDataCenterShouldBeRejected() {
        assertThrows(IllegalArgumentException.class, () -> new SnowflakeIdGenerator(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new SnowflakeIdGenerator(32, 0));
        assertThrows(IllegalArgumentException.class, () -> new SnowflakeIdGenerator(0, -1));
        assertThrows(IllegalArgumentException.class, () -> new SnowflakeIdGenerator(0, 32));
    }



}
