package com.hmdp.model;

import lombok.Data;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 秒杀券详情缓存模型（stock 恒为 null，真实库存只看 seckill:stock:{id}）
 */
@Data
@Accessors(chain = true)
public class SeckillVoucherFullModel implements Serializable {

    private static final long serialVersionUID = 1L;

    private Long id;
    private Long voucherId;
    private Integer initStock;
    /** 缓存里不用，恒为 null */
    private Integer stock;
    private String allowedLevels;
    private Integer minLevel;
    private LocalDateTime beginTime;
    private LocalDateTime endTime;
    private Long shopId;
    private Integer status;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}