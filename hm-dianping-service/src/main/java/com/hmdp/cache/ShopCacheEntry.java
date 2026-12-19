package com.hmdp.cache;

import com.hmdp.entity.Shop;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 店铺本地缓存快照：保留 Redis 逻辑过期时间，避免破坏原有逻辑过期语义
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ShopCacheEntry {

    private Shop shop;

    private LocalDateTime logicalExpireTime;
}
