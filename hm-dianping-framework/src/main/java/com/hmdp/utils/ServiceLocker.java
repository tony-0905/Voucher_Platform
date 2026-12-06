package com.hmdp.utils;

import org.redisson.api.RLock;

import java.util.concurrent.TimeUnit;

public interface ServiceLocker {

    RLock getLock(String lockKey);

    boolean tryLock(String lockKey, long waitTime, TimeUnit unit);

    boolean tryLock(String lockKey, long waitTime, long leaseTime, TimeUnit unit);

    void unlock(String lockKey);
}