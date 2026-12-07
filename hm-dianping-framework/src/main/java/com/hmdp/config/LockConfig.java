package com.hmdp.config;

import com.hmdp.lock.RedissonReentrantLocker;
import com.hmdp.lock.ServiceLockFactory;
import com.hmdp.lock.ServiceLockTool;
import com.hmdp.lock.ServiceLocker;
import org.redisson.api.RedissonClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class LockConfig {

    @Bean
    public ServiceLocker reentrantLocker(RedissonClient redissonClient) {
        return new RedissonReentrantLocker(redissonClient);
    }

    @Bean
    public ServiceLockFactory serviceLockFactory(ServiceLocker reentrantLocker) {
        return new ServiceLockFactory(reentrantLocker);
    }

    @Bean
    public ServiceLockTool serviceLockTool(ServiceLockFactory factory) {
        return new ServiceLockTool(factory);
    }
}