package com.hmdp.controller;

import com.hmdp.cache.SeckillVoucherLocalCache;
import com.hmdp.cache.ShopLocalCache;
import com.hmdp.cache.ShopTypeLocalCache;
import com.hmdp.dto.Result;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IShopService;
import com.hmdp.service.IShopTypeService;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 本地缓存清理与统计（测试/运维用，需登录；生产可再加权限控制）
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@RestController
@RequestMapping("/cache")
public class CacheAdminController {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private IShopService shopService;

    @Resource
    private IShopTypeService shopTypeService;

    @Resource
    private SeckillVoucherLocalCache seckillVoucherLocalCache;

    @Resource
    private ShopLocalCache shopLocalCache;

    @Resource
    private ShopTypeLocalCache shopTypeLocalCache;

    @PostMapping("/evict/voucher/{voucherId}")
    public Result evictVoucher(@PathVariable("voucherId") Long voucherId) {
        seckillVoucherService.evictVoucherCache(voucherId);
        return Result.ok();
    }

    @PostMapping("/evict/shop/{shopId}")
    public Result evictShop(@PathVariable("shopId") Long shopId) {
        shopService.evictShopCache(shopId);
        return Result.ok();
    }

    @PostMapping("/evict/shop-type")
    public Result evictShopType() {
        shopTypeService.evictShopTypeCache();
        return Result.ok();
    }

    @GetMapping("/stats")
    public Result<Map<String, Object>> stats() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("voucherLocal", seckillVoucherLocalCache.stats());
        result.put("shopLocal", shopLocalCache.stats());
        result.put("shopTypeLocal", shopTypeLocalCache.stats());
        return Result.ok(result);
    }
}
