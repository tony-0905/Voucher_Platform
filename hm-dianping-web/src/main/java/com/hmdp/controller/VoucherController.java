package com.hmdp.controller;


import com.hmdp.dto.Result;
import com.hmdp.dto.VoucherReminderTestDto;
import com.hmdp.dto.VoucherStockAddDto;
import com.hmdp.dto.VoucherSubscribeBatchDto;
import com.hmdp.dto.VoucherSubscribeDto;
import com.hmdp.entity.Voucher;
import com.hmdp.service.IVoucherService;
import com.hmdp.vo.GetSubscribeStatusVo;
import org.springframework.web.bind.annotation.*;

import jakarta.annotation.Resource;

import java.util.List;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@RestController
@RequestMapping("/voucher")
public class VoucherController {

    @Resource
    private IVoucherService voucherService;

    /**
     * 新增普通券
     * @param voucher 优惠券信息
     * @return 优惠券id
     */
    @PostMapping
    public Result addVoucher(@RequestBody Voucher voucher) {

        return Result.ok(voucherService.addVoucher(voucher));
    }

    /**
     * 新增秒杀券
     * @param voucher 优惠券信息，包含秒杀信息
     * @return 优惠券id
     */
    @PostMapping("seckill")
    public Result addSeckillVoucher(@RequestBody Voucher voucher) {
        return Result.ok(voucherService.addSeckillVoucher(voucher));
    }

    /**
     * 查询店铺的优惠券列表
     * @param shopId 店铺id
     * @return 优惠券列表
     */
    @GetMapping("/list/{shopId}")
    public Result queryVoucherOfShop(@PathVariable("shopId") Long shopId) {
        // service 已经返回 Result，不能再包一层 Result.ok，否则 data 里会嵌套 {success,data}
        return voucherService.queryVoucherOfShop(shopId);
    }
    @PostMapping("/subscribe")
    public Result subscribe(@RequestBody VoucherSubscribeDto dto) {
        voucherService.subscribe(dto);
        return Result.ok();
    }

    @PostMapping("/unsubscribe")
    public Result unsubscribe(@RequestBody VoucherSubscribeDto dto) {
        voucherService.unsubscribe(dto);
        return Result.ok();
    }

    /**
     * 查询当前用户对单张秒杀券的订阅状态
     *
     * @param dto 包含 voucherId
     * @return 0 未订阅 / 1 已订阅 / 2 自动发券成功
     */
    @PostMapping("/get/subscribe/status")
    public Result<Integer> getSubscribeStatus(@RequestBody VoucherSubscribeDto dto) {
        return Result.ok(voucherService.getSubscribeStatus(dto));
    }

    /**
     * 批量查询当前用户对多张秒杀券的订阅状态
     *
     * @param dto 包含 voucherIdList
     * @return 与请求顺序一致的订阅状态列表
     */
    @PostMapping("/get/subscribe/status/batch")
    public Result<List<GetSubscribeStatusVo>> getSubscribeStatusBatch(
            @RequestBody VoucherSubscribeBatchDto dto) {
        return Result.ok(voucherService.getSubscribeStatusBatch(dto));
    }

    /**
     * 增加秒杀券库存，提交后触发库存回流自动发券
     */
    @PostMapping("/stock/add")
    public Result addSeckillVoucherStock(@RequestBody VoucherStockAddDto dto) {
        return voucherService.addSeckillVoucherStock(dto);
    }

    /**
     * 测试开抢前延迟提醒（仅测试环境使用）
     */
    @PostMapping("/delay/voucher/reminder")
    public Result sendTestVoucherReminder(@RequestBody VoucherReminderTestDto dto) {
        voucherService.sendTestVoucherReminder(dto);
        return Result.ok();
    }
}
