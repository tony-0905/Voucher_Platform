package com.hmdp.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.hmdp.model.SeckillVoucherFullModel;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 秒杀券详情本地缓存（L1）：只缓存只读配置，stock 恒为 null
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Component
public class SeckillVoucherLocalCache {

    @Value("${hmdp.cache.voucher-local.max-size:10000}")
    private long maxSize;

    @Value("${hmdp.cache.voucher-local.max-ttl-seconds:60}")
    private long maxTtlSeconds;

    private Cache<String, SeckillVoucherFullModel> cache;

    @PostConstruct
    public void init() {
        final long ttlCap = Math.max(1L, maxTtlSeconds);
        this.cache = Caffeine.newBuilder()
                .maximumSize(Math.max(1L, maxSize))
                .recordStats()
                .expireAfter(new Expiry<String, SeckillVoucherFullModel>() {
                    @Override
                    public long expireAfterCreate(String key, SeckillVoucherFullModel value, long currentTime) {
                        long ttlSeconds = ttlCap;
                        if (value != null && value.getEndTime() != null) {
                            long remaining = Duration.between(LocalDateTime.now(), value.getEndTime()).getSeconds();
                            ttlSeconds = Math.min(Math.max(remaining, 1L), ttlCap);
                        }
                        return TimeUnit.SECONDS.toNanos(Math.max(1L, ttlSeconds));
                    }

                    @Override
                    public long expireAfterUpdate(String key, SeckillVoucherFullModel value,
                                                  long currentTime, long currentDuration) {
                        return currentDuration;
                    }

                    @Override
                    public long expireAfterRead(String key, SeckillVoucherFullModel value,
                                                long currentTime, long currentDuration) {
                        return currentDuration;
                    }
                })
                .build();
    }

    public SeckillVoucherFullModel get(String key) {
        if (cache == null || key == null) {
            return null;
        }
        return cache.getIfPresent(key);
    }

    public void put(String key, SeckillVoucherFullModel value) {
        if (cache != null && key != null && value != null) {
            cache.put(key, value);
        }
    }

    public void invalidate(String key) {
        if (cache != null && key != null) {
            cache.invalidate(key);
        }
    }

    public void invalidateAll() {
        if (cache != null) {
            cache.invalidateAll();
        }
    }

    public Map<String, Object> stats() {
        Map<String, Object> result = new LinkedHashMap<>();
        if (cache == null) {
            return result;
        }
        CacheStats stats = cache.stats();
        result.put("hitCount", stats.hitCount());
        result.put("missCount", stats.missCount());
        result.put("hitRate", stats.hitRate());
        result.put("evictionCount", stats.evictionCount());
        result.put("estimatedSize", cache.estimatedSize());
        return result;
    }
}
