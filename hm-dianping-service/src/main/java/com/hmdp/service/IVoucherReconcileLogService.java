package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.entity.VoucherOrderRouter;
import com.hmdp.lock.ServiceLock;
import org.springframework.stereotype.Service;

@Service
public interface IVoucherReconcileLogService extends IService<VoucherOrderRouter> {
    boolean saveDeductLog(SeckillVoucherMessage msg);

    boolean saveRestoreLog(SeckillVoucherMessage msg);

}
