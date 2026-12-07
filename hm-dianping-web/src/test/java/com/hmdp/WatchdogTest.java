package com.hmdp;

import com.hmdp.lock.LockType;
import com.hmdp.lock.ServiceLockTool;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
public class WatchdogTest {

    @Resource
    private ServiceLockTool serviceLockTool;

    @Resource
    private StringRedisTemplate redis;

    @Test
    void watchdogShouldRenew() throws Exception {
        RLock lock = serviceLockTool.getLock(
                LockType.Reentrant, "watchdog-test", new String[]{"1"});

        assertTrue(lock.tryLock());
        try {
            for (int i = 1; i <= 4; i++) {
                Thread.sleep(10_000);
                Long ttl = redis.getExpire(lock.getName(), TimeUnit.SECONDS);
                System.out.println("第 " + (i * 10) + " 秒 TTL=" + ttl);
                assertTrue(ttl != null && ttl > 0);
            }
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    @Test
    public void TestServiceLock() throws InterruptedException {
        RLock lock = serviceLockTool.getLock(
                LockType.Reentrant, "lease-test", new String[]{"1"});

        assertTrue(lock.tryLock(0, 5, TimeUnit.SECONDS));
        Thread.sleep(7_000);
        assertEquals(-2, lock.remainTimeToLive());

    }



}
