package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.enums.BusinessType;
import com.hmdp.enums.LogType;
import com.hmdp.enums.ReconciliationStatus;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.VoucherOrderRouterMapper;
import com.hmdp.service.IVoucherReconcileLogService;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class VoucherReconcileLogServiceImpl extends ServiceImpl<VoucherOrderRouterMapper, VoucherOrderRouter>
implements IVoucherReconcileLogService {

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;
    @Override
    public boolean saveDeductLog(SeckillVoucherMessage msg) {
        VoucherOrderRouter log = new VoucherOrderRouter().setId(snowflakeIdGenerator.nextId())
                .setOrderId(msg.getOrderId())
                .setUserId(msg.getUserId())
                .setVoucherId(msg.getVoucherId())
                .setMessageId(msg.getMessageId())
                .setDetail("order created")
                .setBeforeQty(msg.getBeforeQty())     // 扣减方向：正向
                .setChangeQty(msg.getChangeQty())
                .setAfterQty(msg.getAfterQty())
                .setTraceId(msg.getTraceId())
                .setLogType(LogType.DEDUCT.getCode())
                .setBusinessType(BusinessType.SUCCESS.getCode())
                .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
                .setCreateTime(LocalDateTime.now())
                .setUpdateTime(LocalDateTime.now());
        return save(log);
    }

    @Override
    public boolean saveRestoreLog(SeckillVoucherMessage msg) {
        VoucherOrderRouter log = new VoucherOrderRouter().setId(snowflakeIdGenerator.nextId())
                .setOrderId(msg.getOrderId())
                .setUserId(msg.getUserId())
                .setVoucherId(msg.getVoucherId())
                .setMessageId(msg.getMessageId())
                .setDetail("order created")
                .setBeforeQty(msg.getBeforeQty())     // 扣减方向：正向
                .setChangeQty(msg.getChangeQty())
                .setAfterQty(msg.getAfterQty())
                .setTraceId(msg.getTraceId())
                .setLogType(LogType.RESTORE.getCode())
                .setBusinessType(BusinessType.SUCCESS.getCode())
                .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
                .setCreateTime(LocalDateTime.now())
                .setUpdateTime(LocalDateTime.now());

        return save(log);
    }
}
