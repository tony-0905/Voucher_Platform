package com.hmdp.lock;



import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.util.concurrent.TimeUnit;

public class RedissonReentrantLocker implements ServiceLocker {

    private final RedissonClient redissonClient;

    public RedissonReentrantLocker(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
    }


    @Override
    public RLock getLock(String lockKey) {
        return redissonClient.getLock(lockKey);
    }


    @Override
    public boolean tryLock(String lockKey, long waitTime, TimeUnit unit) {
        try {
            return getLock(lockKey).tryLock(waitTime,unit);
        }catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public boolean tryLock(String lockKey, long waitTime, long leaseTime, TimeUnit unit) {
        try{
            return getLock(lockKey).tryLock(waitTime,leaseTime,unit);
        }catch (InterruptedException e){
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public void unlock(String lockKey) {
        RLock lock = redissonClient.getLock(lockKey);
        if(lock.isHeldByCurrentThread()){
            lock.unlock();
        }
    }
}