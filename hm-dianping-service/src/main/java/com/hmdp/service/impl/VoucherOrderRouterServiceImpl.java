package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.enums.BaseCode;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.VoucherOrderRouterMapper;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.service.IVoucherOrderRouterService;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Service;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.enums.OrderStatus;
import com.hmdp.enums.ReconciliationStatus;
import com.hmdp.exception.VoucherOrderExistException;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.service.IVoucherOrderRouterService;
import com.hmdp.service.IVoucherReconcileLogService;
import org.springframework.transaction.annotation.Transactional;
import org.xml.sax.SAXNotRecognizedException;

import java.time.LocalDateTime;

@Service
public class VoucherOrderRouterServiceImpl extends ServiceImpl<VoucherOrderRouterMapper, VoucherOrderRouter> implements IVoucherOrderRouterService {


    @Override
    public VoucherOrderRouter getByOrderId(Long orderId) {
        return lambdaQuery().eq(VoucherOrderRouter::getOrderId, orderId).one();
    }

}
