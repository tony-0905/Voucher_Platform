package com.hmdp.service;

import java.util.List;

/**
 * 店铺 Top 买家统计
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface ITopBuyerService {

    void recordPurchase(Long voucherId, Long userId);

    void recordCancel(Long voucherId, Long userId, java.time.LocalDateTime orderCreateTime);

    List<Long> getTopBuyerUserIds(Long shopId, int days, int count);
}
