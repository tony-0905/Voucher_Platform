package com.hmdp;

import com.hmdp.entity.Shop;
import com.hmdp.bloom.BloomFilterHandler;
import com.hmdp.service.IShopService;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Order(1)@Component
public class BloomFilterDataInit {

    private final IShopService shopService;
    private final BloomFilterHandler shopBloomFilter;

    public BloomFilterDataInit(IShopService shopService,
                               @Qualifier("shopBloomFilter") BloomFilterHandler shopBloomFilter) {
        this.shopService = shopService;
        this.shopBloomFilter = shopBloomFilter;
    }

    @PostConstruct                    // ← 只改这里
    public void init() {              // ← 方法名随便
        long count = shopBloomFilter.count();
        if (count > 0) {
            log.info("商铺布隆过滤器已有数据，跳过初始化，当前元素数约 {}", count);
            return;
        }
        List<Shop> shops = shopService.list();
        for (Shop shop : shops) {
            shopBloomFilter.add(String.valueOf(shop.getId()));
        }
        log.info("初始化商铺布隆过滤器完成，共 {} 条", shops.size());
    }
}