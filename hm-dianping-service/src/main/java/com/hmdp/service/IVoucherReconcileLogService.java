package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.entity.VoucherReconcileLog;
import com.hmdp.enums.BusinessType;
import com.hmdp.mq.message.SeckillVoucherMessage;

public interface IVoucherReconcileLogService extends IService<VoucherReconcileLog> {

    boolean saveDeductLog(SeckillVoucherMessage msg);

    boolean saveRestoreLog(SeckillVoucherMessage msg, BusinessType businessType, String detail);

    boolean saveRestoreLog(Long orderId, Long userId, Long voucherId, Long traceId,
                           Integer beforeQty, Integer afterQty,
                           BusinessType businessType, String detail);

}