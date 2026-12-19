package com.hmdp.service;

/**
 * 库存回流时自动发券给最早订阅候选人
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface ISeckillAutoIssueService {

    boolean autoIssueVoucherToEarliestSubscriber(Long voucherId, Long excludeUserId);
}
