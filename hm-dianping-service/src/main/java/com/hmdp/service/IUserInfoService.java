package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.UserInfo;
import com.hmdp.model.SeckillVoucherFullModel;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IUserInfoService extends IService<UserInfo> {

    UserInfo getByUserId(Long userId);

    Result<Void> updateUserLevel(Long id, Integer newLevel);

    /**
     * 校验用户等级是否满足秒杀券的 allowedLevels / minLevel 限制
     */
    void verifyUserLevel(SeckillVoucherFullModel voucher, Long userId);
}
