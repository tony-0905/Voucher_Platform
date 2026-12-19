package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillOrderQueryDto;
import com.hmdp.dto.VoucherOrderVoucherDto;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillAccessTokenService;
import com.hmdp.service.SeckillRateLimitService;
import com.hmdp.task.ReconciliationTask;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@RestController
@RequestMapping("/voucher-order")
public class VoucherOrderController {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private SeckillAccessTokenService accessTokenService;

    @Resource
    private SeckillRateLimitService rateLimitService;
    @Resource
    private ReconciliationTask reconciliationTask;

    /** 手动触发一次对账（测试/运维用） */
    @PostMapping("/reconciliation/run")
    public Result runReconciliation() {
        reconciliationTask.run();
        return Result.ok();
    }

    /** 领一次性秒杀令牌（用户维度限流：5 次 / 10 秒） */
    @GetMapping("/seckill/token/{id}")
    public Result issueToken(@PathVariable("id") Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        rateLimitService.check(voucherId, userId, "token", 5, 10_000);
        return Result.ok(accessTokenService.issue(voucherId, userId));
    }

    /** 秒杀下单（必须带 accessToken；用户维度限流：3 次 / 5 秒） */
    @PostMapping("/seckill/{id}")
    public Result seckillVoucher(@PathVariable("id") Long voucherId,
                                 @RequestParam(name = "accessToken", required = false) String accessToken) {
        Long userId = UserHolder.getUser().getId();
        rateLimitService.check(voucherId, userId, "order", 3, 5_000);
        if (accessTokenService.isEnabled()
                && !accessTokenService.consume(voucherId, userId, accessToken)) {
            return Result.fail("令牌校验失败或已失效");
        }
        return voucherOrderService.seckillVoucher(voucherId);
    }

    /** 查询订单（异步落单可能还在创建中，前端轮询） */
    @GetMapping("/{orderId}")
    public Result getOrder(@PathVariable("orderId") Long orderId) {
        return voucherOrderService.getOrder(orderId);
    }

    /** 取消订单（只能取消自己的正常订单） */
    @PostMapping("/cancel/{orderId}")
    public Result cancelOrder(@PathVariable("orderId") Long orderId) {
        return voucherOrderService.cancelOrder(orderId);
    }

    /** plus 前端：按订单号轮询秒杀订单是否创建成功 */
    @PostMapping("/get/seckill/voucher/order-id")
    public Result getSeckillOrderId(@RequestBody SeckillOrderQueryDto dto) {
        if (dto == null || dto.getOrderId() == null) {
            return Result.fail("订单号不能为空");
        }
        return voucherOrderService.getOrder(dto.getOrderId());
    }

    /** plus 前端：查询当前用户对某张券的有效订单号（已购/已自动发券返回订单号，否则 data 为空） */
    @PostMapping("/get/seckill/voucher/order-id/by/voucher-id")
    public Result getSeckillOrderIdByVoucherId(@RequestBody VoucherOrderVoucherDto dto) {
        if (dto == null || dto.getVoucherId() == null) {
            return Result.fail("优惠券id不能为空");
        }
        return voucherOrderService.getOrderIdByVoucherId(dto.getVoucherId());
    }

    /** plus 前端：按优惠券id取消当前用户的有效订单 */
    @PostMapping("/cancel")
    public Result cancelOrderByVoucherId(@RequestBody VoucherOrderVoucherDto dto) {
        if (dto == null || dto.getVoucherId() == null) {
            return Result.fail("优惠券id不能为空");
        }
        return voucherOrderService.cancelOrderByVoucherId(dto.getVoucherId());
    }
}
