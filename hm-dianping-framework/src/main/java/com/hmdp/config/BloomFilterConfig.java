package com.hmdp.config;

import com.hmdp.bloom.BloomFilterHandler;
import org.redisson.api.RedissonClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class BloomFilterConfig {

    private final RedissonClient redissonClient;
    private final BloomFilterProperties properties;

    public BloomFilterConfig(RedissonClient redissonClient, BloomFilterProperties properties) {
        this.redissonClient = redissonClient;
        this.properties = properties;
    }

    @Bean
    public BloomFilterHandler shopBloomFilter() throws IllegalAccessException {
        return create("shop");
    }

    @Bean
    public BloomFilterHandler voucherBloomFilter() throws IllegalAccessException {
        return create("voucher");
    }

    private BloomFilterHandler create(String key) throws IllegalAccessException {
        BloomFilterProperties.Filter cfg = properties.getFilters().get(key);
        if (cfg == null) {
            throw new IllegalStateException("缺少布隆过滤器配置: hmdp.bloom.filters." + key);
        }
        return new BloomFilterHandler(redissonClient, cfg.getName(),
                cfg.getExpectedInsertions(), cfg.getFalseProbability());
    }
}