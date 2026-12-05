package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.json.JSON;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.service.IShopService;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisConstants;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import jakarta.annotation.Resource;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;


@SpringBootTest
class ShopServiceImplTest {
    @Resource
    private StringRedisTemplate redis;
    @Resource
    private CacheClient cacheClient;

    @Resource
    private IShopService shopService;


    @Test
    public void s() {
        int id = 1;
        //1.用工具类解决缓存穿透
        Shop shop = cacheClient.queryWithPassThrough(RedisConstants.CACHE_SHOP_KEY, id, Shop.class, shopService::getById,
                RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
        System.out.println(JSONUtil.toJsonStr(shop));
        //用工具类-逻辑过期时间来解决缓存击穿
        System.out.println(shop.toString());
//        Shop shop = cacheClient.queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, id, Shop.class, this::getById,
//                RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);

        //7.返回



    }


    @Test
    public void f(){
        Shop shopById = shopService.getById(1);
        System.out.println(shopById.toString());

    }


}