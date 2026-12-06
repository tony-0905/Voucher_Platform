package com.hmdp.config;


import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
@Configuration
public class RedissonConfig {

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient(RedisProperties redisProperties){
        Config config = new Config();

        config.useSingleServer().setAddress("redis://" +redisProperties.getHost()+
                ":" + redisProperties.getPort())
                .setDatabase(redisProperties.getDatabase())

                .setConnectTimeout(2000)
                .setTimeout(3000);
        config.setLockWatchdogTimeout(30_000);

        return Redisson.create(config);

    }
}
