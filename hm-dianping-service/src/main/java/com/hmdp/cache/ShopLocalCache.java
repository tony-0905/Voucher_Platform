package com.hmdp.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.hmdp.entity.Shop;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 店铺详情本地缓存（L1）：TTL 同时受本地上限与 Redis 逻辑过期时间约束
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Component
public class ShopLocalCache {

    @Value("${hmdp.cache.shop-local.max-size:10000}")
    private long maxSize;

    @Value("${hmdp.cache.shop-local.max-ttl-seconds:60}")
    private long maxTtlSeconds;

    private Cache<String, ShopCacheEntry> cache;

    @PostConstruct
    public void init() {
        final long ttlCap = Math.max(1L, maxTtlSeconds);
        this.cache = Caffeine.newBuilder()
                .maximumSize(Math.max(1L, maxSize))
                .recordStats()
                .expireAfter(new Expiry<String, ShopCacheEntry>() {
                    @Override
                    public long expireAfterCreate(String key, ShopCacheEntry value, long currentTime) {
                        long ttlSeconds = ttlCap;
                        if (value != null && value.getLogicalExpireTime() != null) {
                            long remaining = Duration.between(
                                    LocalDateTime.now(), value.getLogicalExpireTime()).getSeconds();
                            ttlSeconds = Math.min(Math.max(remaining, 1L), ttlCap);
                        }
                        return TimeUnit.SECONDS.toNanos(Math.max(1L, ttlSeconds));
                    }

                    @Override
                    public long expireAfterUpdate(String key, ShopCacheEntry value,
                                                  long currentTime, long currentDuration) {
                        return currentDuration;
                    }

                    @Override
                    public long expireAfterRead(String key, ShopCacheEntry value,
                                                long currentTime, long currentDuration) {
                        return currentDuration;
                    }
                })
                .build();
    }

    public ShopCacheEntry get(String key) {
        if (cache == null || key == null) {
            return null;
        }
        return cache.getIfPresent(key);
    }

    public void put(String key, Shop shop, LocalDateTime logicalExpireTime) {
        if (cache == null || key == null || shop == null) {
            return;
        }
        if (logicalExpireTime != null && !logicalExpireTime.isAfter(LocalDateTime.now())) {
            return;
        }
        cache.put(key, new ShopCacheEntry(shop, logicalExpireTime));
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
