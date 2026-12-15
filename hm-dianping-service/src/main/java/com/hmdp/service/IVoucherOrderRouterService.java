package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.mq.message.SeckillVoucherMessage;

public interface IVoucherOrderRouterService extends IService<VoucherOrderRouter> {
    VoucherOrderRouter getByOrderId(Long orderId);

}
