package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.baomidou.mybatisplus.extension.service.IService;

import java.util.List;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IShopTypeService extends IService<ShopType> {

    Result getshiplist();

    void evictShopTypeCache();
}
