package com.hmdp.dto;

import lombok.Data;

/**
 * 按订单号查询秒杀订单请求
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Data
public class SeckillOrderQueryDto {

    private Long orderId;
}
