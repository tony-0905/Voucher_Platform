package com.hmdp.dto;

import lombok.Data;

/**
 * 开抢前提醒测试请求
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Data
public class VoucherReminderTestDto {

    private Long voucherId;

    private Long delaySeconds;
}
