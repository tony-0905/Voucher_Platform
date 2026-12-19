package com.hmdp.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.hmdp.entity.ShopType;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 店铺类型列表本地缓存（L1）
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Component
public class ShopTypeLocalCache {

    @Value("${hmdp.cache.shop-type-local.max-size:16}")
    private long maxSize;

    @Value("${hmdp.cache.shop-type-local.ttl-seconds:300}")
    private long ttlSeconds;

    private Cache<String, List<ShopType>> cache;

    @PostConstruct
    public void init() {
        this.cache = Caffeine.newBuilder()
                .maximumSize(Math.max(1L, maxSize))
                .expireAfterWrite(Math.max(1L, ttlSeconds), TimeUnit.SECONDS)
                .recordStats()
                .build();
    }

    public List<ShopType> get(String key) {
        if (cache == null || key == null) {
            return null;
        }
        return cache.getIfPresent(key);
    }

    public void put(String key, List<ShopType> shopTypes) {
        if (cache == null || key == null || shopTypes == null || shopTypes.isEmpty()) {
            return;
        }
        List<ShopType> snapshot = Collections.unmodifiableList(new ArrayList<>(shopTypes));
        cache.put(key, snapshot);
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
