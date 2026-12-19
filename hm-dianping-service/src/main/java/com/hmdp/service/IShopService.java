package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IShopService extends IService<Shop> {

    Result queryGetByid(Long id);

    Result updateShop(Shop shop);

    void evictShopCache(Long id);

    Result queryShopType(Integer typeId, Integer current, Double x, Double y);

    Result saveShop(Shop shop);
}
