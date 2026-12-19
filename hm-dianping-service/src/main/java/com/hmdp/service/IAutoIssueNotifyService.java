package com.hmdp.service;

/**
 * 自动发券成功通知
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IAutoIssueNotifyService {

    void sendAutoIssueNotify(Long voucherId, Long userId, Long orderId);
}
