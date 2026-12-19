package com.hmdp.vo;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 秒杀券订阅状态
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class GetSubscribeStatusVo {
    private Long voucherId;
    private Integer subscribeStatus;
}