package com.hmdp.service.impl;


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
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {
 
    @Resource
    private RedisCache redisCache;
    @Override
    public Result getshiplist() {

        //组织key
        RedisKeyBuild key = RedisKeyBuild.createRedisKey(
                RedisKeyManage.CACHE_SHOP_TYPE
        );

        //查询缓存
        if(redisCache.hasKey(key)){
            return Result.ok(redisCache.getList(key, ShopType.class));
        }

        //缓存中不存在，进行查表

        List<ShopType> shopTypes = query().orderByAsc("sort").list();
        if(shopTypes == null || shopTypes.isEmpty()){
            return Result.fail("店铺类型不存在");
        }
        redisCache.set(key, shopTypes,
                CacheTtl.SHOP_TYPE);

        return Result.ok(shopTypes);
    }
}
