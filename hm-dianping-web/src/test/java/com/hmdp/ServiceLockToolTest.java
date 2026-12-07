package com.hmdp;

import com.hmdp.exception.HmdpFrameException;
import com.hmdp.lock.ServiceLockTool;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertThrows;

@SpringBootTest
class ServiceLockToolTest {

    @Resource
    private ServiceLockTool serviceLockTool;



    @Test
    void lockTimeoutShouldThrowRequestFrequent() throws Exception {
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Thread t1 = new Thread(() -> serviceLockTool.execute(() -> {
            locked.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "test-lock", new String[]{"1"}, 1));
        t1.start();

        locked.await();
        assertThrows(HmdpFrameException.class, () ->
                serviceLockTool.execute(() -> { }, "test-lock", new String[]{"1"}, 1)
        );

        release.countDown();
        t1.join();
    }
}