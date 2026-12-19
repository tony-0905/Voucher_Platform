package com.hmdp.service;

import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.entity.SeckillVoucher;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 * 秒杀优惠券表，与优惠券是一对一关系 服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface ISeckillVoucherService extends IService<SeckillVoucher> {

    void loadVoucherStock(Long voucherId);
    SeckillVoucherFullModel queryByVoucherId(Long voucherId);
    boolean rollbackStock(Long voucherId);
    boolean addStock(Long voucherId, int delta);
    void evictVoucherCache(Long voucherId);
}
