package com.hmdp.dto;

import lombok.Data;

/**
 * 秒杀券增加库存请求
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Data
public class VoucherStockAddDto {

    private Long voucherId;

    private Integer addStock;
}
