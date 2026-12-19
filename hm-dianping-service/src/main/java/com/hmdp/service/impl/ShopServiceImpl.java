package com.hmdp.service.impl;


import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.bloom.BloomFilterHandler;
import com.hmdp.cache.ShopCacheEntry;
import com.hmdp.cache.ShopLocalCache;
import com.hmdp.constant.CacheTtl;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.enums.BaseCode;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.lock.DistributedLockConstants;
import com.hmdp.lock.LockType;
import com.hmdp.lock.ServiceLockTool;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisData;
import com.hmdp.utils.SystemConstants;

import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;

import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import jakarta.annotation.Resource;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {
    @Resource
    private StringRedisTemplate redis;
    @Resource
    private RedisCache redisCache;
    @Resource(name = "shopBloomFilter")
    private BloomFilterHandler shopBloomFilter;

    //锁
    @Resource
    private ServiceLockTool serviceLockTool;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Resource
    private ShopLocalCache shopLocalCache;

    @Value("${hmdp.cache.shop-logical-seconds:1200}")
    private long shopLogicalSeconds;

    @Override
    public Result queryGetByid(Long id) {

        // 0. 先查本地缓存 Caffeine L1（只保存逻辑未过期的快照）
        RedisKeyBuild cacheKey = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP, id);
        RedisKeyBuild nullKey = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL, id);
        ShopCacheEntry localEntry = shopLocalCache.get(cacheKey.getRelKey());
        if (localEntry != null && localEntry.getShop() != null) {
            return Result.ok(localEntry.getShop());
        }

        // 1. 先查正常缓存（逻辑过期包装）
        RedisData cacheData = redisCache.get(cacheKey, RedisData.class);
        Shop shop = toShop(cacheData);
        if (shop != null) {
            if (cacheData.getExpireTime() != null
                    && cacheData.getExpireTime().isAfter(LocalDateTime.now())) {
                shopLocalCache.put(cacheKey.getRelKey(), shop, cacheData.getExpireTime());
                return Result.ok(shop);
            }
            // 逻辑已过期：先返回旧值，只有一个线程尝试重建
            tryRebuildShopCache(id, cacheKey, nullKey);
            return Result.ok(shop);
        }

        //怒龙过滤器不存在
        if(!shopBloomFilter.contains(String.valueOf(id))){
            return Result.fail(BaseCode.SHOP_NOT_EXIST);
        }

        if(redisCache.hasKey(nullKey)){
            return Result.fail(BaseCode.SHOP_NOT_EXIST);
        }

        //加锁
       try {
           return rebuildShopCache(id, cacheKey, nullKey);
       }catch (InterruptedException e){
           Thread.currentThread().interrupt();
           return Result.fail("系统繁忙，请稍后再试");
       }
    }

    private Result rebuildShopCache(Long id, RedisKeyBuild cacheKey, RedisKeyBuild nullKey)
            throws InterruptedException {

        RLock lock = serviceLockTool.getLock(
                LockType.Reentrant,
                DistributedLockConstants.REBUILD_SHOP_CACHE,
                new String[]{String.valueOf(id)});

        boolean locked = false;
        try {
            locked = lock.tryLock(1, TimeUnit.SECONDS);

            // 没抢到锁：别人在重建，重试读缓存，不要递归
            if (!locked) {
                for (int i = 0; i < 3; i++) {
                    Shop cached = toShop(redisCache.get(cacheKey, RedisData.class));
                    if (cached != null) {
                        return Result.ok(cached);
                    }
                    Thread.sleep(100);
                }
                return Result.fail(BaseCode.SHOP_NOT_EXIST);
            }

            // 双重检查：等锁期间别人可能已经写好
            RedisData latest = redisCache.get(cacheKey, RedisData.class);
            if (latest != null && latest.getExpireTime() != null
                    && latest.getExpireTime().isAfter(LocalDateTime.now())) {
                Shop cached = toShop(latest);
                if (cached != null) {
                    return Result.ok(cached);
                }
            }
            if (redisCache.hasKey(nullKey)) {
                return Result.fail(BaseCode.SHOP_NOT_EXIST);
            }

            Shop shop = getById(id);
            if (shop == null) {
                shopLocalCache.invalidate(cacheKey.getRelKey());
                redisCache.set(nullKey, "1", jitter(CacheTtl.SHOP_NULL, 60));
                return Result.fail(BaseCode.SHOP_NOT_EXIST);
            }

            writeShopCache(cacheKey, shop);
            return Result.ok(shop);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    /**
     * 逻辑过期：一个线程重建，其他线程直接返回旧值。
     */
    private void tryRebuildShopCache(Long id, RedisKeyBuild cacheKey, RedisKeyBuild nullKey) {
        RLock lock = serviceLockTool.getLock(
                LockType.Reentrant,
                DistributedLockConstants.REBUILD_SHOP_CACHE,
                new String[]{String.valueOf(id)});

        boolean locked = false;
        try {
            locked = lock.tryLock();
            if (!locked) {
                return;
            }

            RedisData latest = redisCache.get(cacheKey, RedisData.class);
            if (latest != null && latest.getExpireTime() != null
                    && latest.getExpireTime().isAfter(LocalDateTime.now())) {
                return;
            }

            Shop fresh = getById(id);
            if (fresh == null) {
                redisCache.del(cacheKey);
                shopLocalCache.invalidate(cacheKey.getRelKey());
                redisCache.set(nullKey, "1", jitter(CacheTtl.SHOP_NULL, 60));
                return;
            }
            writeShopCache(cacheKey, fresh);
        } catch (Exception e) {
            // 重建失败时仍有旧值可返回，不能把请求打成 500
            log.error("逻辑过期重建失败，返回旧值 shopId={}", id, e);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private Shop toShop(RedisData data) {
        if (data == null || data.getData() == null) {
            return null;
        }
        return JSONUtil.toBean(JSONUtil.toJsonStr(data.getData()), Shop.class);
    }

    private void writeShopCache(RedisKeyBuild cacheKey, Shop shop) {
        RedisData data = new RedisData();
        data.setData(shop);
        data.setExpireTime(LocalDateTime.now().plusSeconds(shopLogicalSeconds));

        long physicalSeconds = shopLogicalSeconds * 4 + 3600;
        redisCache.set(cacheKey, data, Duration.ofSeconds(physicalSeconds));
        shopLocalCache.put(cacheKey.getRelKey(), shop, data.getExpireTime());
    }

    private Duration jitter(Duration base, long maxExtraSeconds) {
        return base.plusSeconds(ThreadLocalRandom.current().nextLong(maxExtraSeconds));
    }





    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result updateShop(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空");
        }

        Shop old = getById(id);
        if (old == null) {
            return Result.fail("店铺不存在");
        }

        updateById(shop);

        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            evictShopCache(id);
                            syncShopGeo(old, shop);
                        }
                    });
        } else {
            evictShopCache(id);
            syncShopGeo(old, shop);
        }

        return Result.ok();
    }

    @Override
    public void evictShopCache(Long id) {
        if (id == null) {
            return;
        }
        RedisKeyBuild cacheKey = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP, id);
        RedisKeyBuild nullKey = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL, id);
        shopLocalCache.invalidate(cacheKey.getRelKey());
        redisCache.del(cacheKey, nullKey);
    }

    /**
     * 更新店铺后同步 GEO 坐标，避免附近商铺仍按旧位置排序。
     * updateById 只更新非空字段，这里用旧值补齐未传的坐标和类型。
     */
    private void syncShopGeo(Shop old, Shop updated) {
        Double x = updated.getX() != null ? updated.getX() : old.getX();
        Double y = updated.getY() != null ? updated.getY() : old.getY();
        Long newTypeId = updated.getTypeId() != null ? updated.getTypeId() : old.getTypeId();
        Long oldTypeId = old.getTypeId();

        if (x == null || y == null || newTypeId == null) {
            return;
        }

        boolean typeChanged = !Objects.equals(oldTypeId, newTypeId);
        boolean coordChanged = !Objects.equals(x, old.getX()) || !Objects.equals(y, old.getY());

        if (typeChanged && oldTypeId != null) {
            redis.opsForGeo().remove(
                    RedisConstants.SHOP_GEO_KEY + oldTypeId,
                    String.valueOf(old.getId()));
        }

        if (coordChanged || typeChanged) {
            redis.opsForGeo().add(
                    RedisConstants.SHOP_GEO_KEY + newTypeId,
                    new Point(x, y),
                    String.valueOf(old.getId()));
        }
    }

    @Override
    public Result queryShopType(Integer typeId, Integer current, Double x, Double y) {
        //判断是否需要根据坐标查询
        if(x==null || y==null){
            Page<Shop> page =
                    query().eq("type_id",typeId)
                            .page(new Page<>(current, SystemConstants.DEFAULT_PAGE_SIZE));
            return Result.ok(page.getRecords());
        }

        //根据current 计算分页参数

        int from = (current-1) * SystemConstants.DEFAULT_PAGE_SIZE;
        int end = current * SystemConstants.DEFAULT_PAGE_SIZE;
        String key= RedisConstants.SHOP_GEO_KEY + typeId;
        //查询redis，按照距离排序 --得到Ship Id distance
        GeoResults<RedisGeoCommands.GeoLocation<String>> results = redis.opsForGeo()
                .search(key, GeoReference.fromCoordinate(x, y), new Distance(5000), RedisGeoCommands.GeoSearchCommandArgs
                        .newGeoSearchArgs().includeDistance().limit(end));//范围5km
        //4.解析出id
        if(results==null ){
            return Result.ok(Collections.emptyList());
        }
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> list = results.getContent();

        if(list.size()<=from){
            //没有下一页
            return Result.ok(Collections.emptyList());
        }


        List<Long> ids = new ArrayList<>(list.size());
        Map<String,Distance> distanceMap = new HashMap<>(list.size());
         //截取from到end 部分
        list.stream().skip(from).forEach(result ->{
            //获取商铺id

            String shopId = result.getContent().getName();
            ids.add(Long.valueOf(shopId));
            //获取距离
            Distance distance = result.getDistance();

            distanceMap.put(shopId,distance);

        });

        //根据id 查询shop
        String idStr = StrUtil.join(",",ids);
        List<Shop> shops = query().in("id", ids)
                .last("order by field(id," + idStr + ")").list();

        for(Shop shop : shops){
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        //返回


        return Result.ok(shops);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result saveShop(Shop shop) {
        Long id = snowflakeIdGenerator.nextId();
        shop.setId(id);
        if(!save(shop)){
            return Result.fail("新增店铺失败");
        }

        evictShopCache(id);
        shopBloomFilter.add(String.valueOf(id));

        // 坐标存在就同步 GEO
        if (shop.getX() != null && shop.getY() != null && shop.getTypeId() != null) {
            redis.opsForGeo().add(
                    RedisConstants.SHOP_GEO_KEY + shop.getTypeId(),
                    new Point(shop.getX(), shop.getY()),
                    String.valueOf(id));
        }



        return Result.ok(id);
    }
}
