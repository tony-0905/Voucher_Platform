package com.hmdp.service.impl;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.bloom.BloomFilterHandler;
import com.hmdp.constant.CacheTtl;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.enums.BaseCode;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.SystemConstants;

import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.redis.connection.ReactiveGeoCommands;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import jakarta.annotation.Resource;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {
    @Resource
    private StringRedisTemplate redis;
    @Resource
    private RedisCache redisCache;
    @Resource(name = "shopBloomFilter")
    private BloomFilterHandler shopBloomFilter;

    @Override
    public Result queryGetByid(Long id) {

        // 1. 先查正常缓存
        RedisKeyBuild cacheKey = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP, id);
        Shop shop = redisCache.get(cacheKey, Shop.class);
        if (shop != null) {
            return Result.ok(shop);
        }

        if(!shopBloomFilter.contains(String.valueOf(id))){
            return Result.fail(BaseCode.SHOP_NOT_EXIST);
        }

        // 2. 再查空值缓存，防止缓存穿透
        RedisKeyBuild nullKey = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL, id);
        if (redisCache.hasKey(nullKey)) {
            return Result.fail(BaseCode.SHOP_NOT_EXIST);
        }

        // 3. 缓存都没有，查数据库
        shop = getById(id);
        if (shop == null) {
            redisCache.set(nullKey, "1", CacheTtl.SHOP_NULL);
            return Result.fail(BaseCode.SHOP_NOT_EXIST);
        }


        redisCache.set(cacheKey, shop, CacheTtl.SHOP);
        return Result.ok(shop);
    }





    @Override
    @Transactional
    public Result updateShop(Shop shop) {
        //1.更新数据库
        updateById(shop);
        //2.删除缓存
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空");
        }
        redisCache.del(RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP, id),
                RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL, id));

        return Result.ok();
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
                .search(key, GeoReference.fromCoordinate(x, y), new Distance(5000), RedisGeoCommands.GeoRadiusCommandArgs
                        .newGeoRadiusArgs().includeDistance().limit(end));//范围5km
        //4.解析出id
        if(results==null ){
            return Result.ok();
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
    public Result saveShop(Shop shop) {
        if(!save(shop)){
            return Result.fail("新增店铺失败");
        }

        shopBloomFilter.add(String.valueOf(shop.getId()));
        return Result.ok(shop.getId());
    }
}
