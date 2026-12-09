package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.mapper.VoucherOrderRouterMapper;
import com.hmdp.service.IVoucherOrderRouterService;
import org.springframework.stereotype.Service;

@Service
public class IVoucherOrderRouterServiceimpl extends ServiceImpl<VoucherOrderRouterMapper, VoucherOrderRouter> implements IVoucherOrderRouterService {
    @Override
    public VoucherOrderRouter getByOrderId(Long orderId) {
        return lambdaQuery().eq(VoucherOrderRouter::getOrderId, orderId).one();
    }
}
