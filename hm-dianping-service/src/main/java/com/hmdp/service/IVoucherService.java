package com.hmdp.service;

import com.hmdp.dto.VoucherReminderTestDto;
import com.hmdp.dto.VoucherStockAddDto;
import com.hmdp.dto.VoucherSubscribeBatchDto;
import com.hmdp.dto.VoucherSubscribeDto;
import com.hmdp.dto.Result;
import com.hmdp.entity.Voucher;
import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.vo.GetSubscribeStatusVo;

import java.util.List;

public interface IVoucherService extends IService<Voucher> {

    Result queryVoucherOfShop(Long shopId);

    Long addVoucher(Voucher voucher);

    Long addSeckillVoucher(Voucher voucher);

    void subscribe(VoucherSubscribeDto dto);

    void unsubscribe(VoucherSubscribeDto dto);

    Integer getSubscribeStatus(VoucherSubscribeDto dto);
    List<GetSubscribeStatusVo> getSubscribeStatusBatch(VoucherSubscribeBatchDto dto);

    Result addSeckillVoucherStock(VoucherStockAddDto dto);

    void sendTestVoucherReminder(VoucherReminderTestDto dto);
}