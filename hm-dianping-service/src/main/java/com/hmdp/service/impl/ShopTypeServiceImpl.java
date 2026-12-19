package com.hmdp.service.impl;


import com.hmdp.cache.ShopTypeLocalCache;
import com.hmdp.constant.CacheTtl;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;

import org.springframework.stereotype.Service;

import jakarta.annotation.Resource;
import java.util.List;


/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {
 
    @Resource
    private RedisCache redisCache;

    @Resource
    private ShopTypeLocalCache shopTypeLocalCache;

    @Override
    public Result getshiplist() {

        //组织key
        RedisKeyBuild key = RedisKeyBuild.createRedisKey(
                RedisKeyManage.CACHE_SHOP_TYPE
        );
        String cacheKey = key.getRelKey();

        //先查本地缓存 Caffeine L1
        List<ShopType> localCache = shopTypeLocalCache.get(cacheKey);
        if (localCache != null && !localCache.isEmpty()) {
            return Result.ok(localCache);
        }

        //查询 Redis 缓存
        if(redisCache.hasKey(key)){
            List<ShopType> redisCacheList = redisCache.getList(key, ShopType.class);
            if (redisCacheList != null && !redisCacheList.isEmpty()) {
                shopTypeLocalCache.put(cacheKey, redisCacheList);
                return Result.ok(redisCacheList);
            }
        }

        //缓存中不存在，进行查表

        List<ShopType> shopTypes = query().orderByAsc("sort").list();
        if(shopTypes == null || shopTypes.isEmpty()){
            return Result.fail("店铺类型不存在");
        }
        redisCache.set(key, shopTypes,
                CacheTtl.SHOP_TYPE);
        shopTypeLocalCache.put(cacheKey, shopTypes);

        return Result.ok(shopTypes);
    }

    @Override
    public void evictShopTypeCache() {
        RedisKeyBuild key = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_TYPE);
        shopTypeLocalCache.invalidate(key.getRelKey());
        redisCache.del(key);
    }
}
