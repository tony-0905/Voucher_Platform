package com.hmdp.delay;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 开抢前延迟提醒消息（beginTime 用 epoch 毫秒，避免 LocalDateTime 序列化格式问题）
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DelayedVoucherReminderMessage {

    private Long voucherId;

    private Long beginTimeEpochMilli;
}
