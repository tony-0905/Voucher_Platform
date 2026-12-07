package com.hmdp.bloom;

import cn.hutool.core.util.StrUtil;
import com.hmdp.redis.RedisKeyBuild;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;

@Slf4j
public class BloomFilterHandler {

    private final RBloomFilter<String> filter;

    public BloomFilterHandler(RedissonClient client, String name,
                              Long expectedInsertions, Double falseProbability) throws IllegalAccessException {
        long insertions = expectedInsertions == null ? 20000L : expectedInsertions;
        double probability = falseProbability == null ? 0.01D : falseProbability;

        String realName = RedisKeyBuild.prefixed(name);
        this.filter = client.getBloomFilter(realName);

        if(StrUtil.isBlank(name)){
            throw new IllegalAccessException("布隆过滤器名称不能为空");
        }

        if (filter.tryInit(insertions, probability)) {
            log.info("布隆过滤器 {} 初始化成功，expectedInsertions={}, falseProbability={}",
                    realName, insertions, probability);
        } else {
            log.warn("布隆过滤器 {} 已存在，沿用已有参数 expectedInsertions={}, falseProbability={}",
                    realName, filter.getExpectedInsertions(), filter.getFalseProbability());
        }
    }

    public boolean add(String value) {
        return filter.add(value);
    }

    public boolean contains(String value) {
        return filter.contains(value);
    }

    public long count() {
        return filter.count();
    }
}