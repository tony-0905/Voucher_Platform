package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.mq.message.SeckillVoucherMessage;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IVoucherOrderService extends IService<VoucherOrder> {

    Result seckillVoucher(Long voucherId);

    void cancelIfUnpaid(Long orderId);

    boolean createVoucherOrder(SeckillVoucherMessage msg);

    void afterConsumeSuccess(SeckillVoucherMessage msg);

    Result getOrder(Long orderId);

    Result cancelOrder(Long orderId);

    Result getOrderIdByVoucherId(Long voucherId);

    Result cancelOrderByVoucherId(Long voucherId);
}
