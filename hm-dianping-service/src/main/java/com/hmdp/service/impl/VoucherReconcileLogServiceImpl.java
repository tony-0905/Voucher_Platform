package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.VoucherReconcileLog;
import com.hmdp.enums.BusinessType;
import com.hmdp.enums.LogType;
import com.hmdp.enums.ReconciliationStatus;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.VoucherReconcileLogMapper;
import com.hmdp.mq.message.SeckillVoucherMessage;
import com.hmdp.service.IVoucherReconcileLogService;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class VoucherReconcileLogServiceImpl
        extends ServiceImpl<VoucherReconcileLogMapper, VoucherReconcileLog>
        implements IVoucherReconcileLogService {

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Override
    public boolean saveDeductLog(SeckillVoucherMessage msg) {
        VoucherReconcileLog log = new VoucherReconcileLog()
                .setId(snowflakeIdGenerator.nextId())
                .setOrderId(msg.getOrderId())
                .setUserId(msg.getUserId())
                .setVoucherId(msg.getVoucherId())
                .setMessageId(msg.getMessageId())
                .setDetail("order created")
                .setBeforeQty(msg.getBeforeQty())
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
    public boolean saveRestoreLog(SeckillVoucherMessage msg, BusinessType businessType, String detail) {
        VoucherReconcileLog log = new VoucherReconcileLog()
                .setId(snowflakeIdGenerator.nextId())
                .setOrderId(msg.getOrderId())
                .setUserId(msg.getUserId())
                .setVoucherId(msg.getVoucherId())
                .setMessageId(msg.getMessageId())
                .setDetail(detail)
                // 恢复是反着来的：变更前 = 扣减后的数量，变更后 = 扣减前的数量
                .setBeforeQty(msg.getAfterQty())
                .setChangeQty(msg.getChangeQty())
                .setAfterQty(msg.getBeforeQty())
                .setTraceId(msg.getTraceId())
                .setLogType(LogType.RESTORE.getCode())
                .setBusinessType(businessType.getCode())
                .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
                .setCreateTime(LocalDateTime.now())
                .setUpdateTime(LocalDateTime.now());
        return save(log);
    }

    @Override
    public boolean saveRestoreLog(Long orderId, Long userId, Long voucherId, Long traceId, Integer beforeQty, Integer afterQty, BusinessType businessType, String detail) {
        VoucherReconcileLog log = new VoucherReconcileLog()
                .setId(snowflakeIdGenerator.nextId())
                .setOrderId(orderId)
                .setUserId(userId)
                .setVoucherId(voucherId)
                .setDetail(detail)
                .setBeforeQty(beforeQty)
                .setChangeQty(afterQty - beforeQty)
                .setAfterQty(afterQty)
                .setTraceId(traceId)
                .setLogType(LogType.RESTORE.getCode())
                .setBusinessType(businessType.getCode())
                .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
                .setCreateTime(LocalDateTime.now())
                .setUpdateTime(LocalDateTime.now());
        return save(log);


    }
}