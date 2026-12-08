package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.entity.UserPhone;

public interface IUserPhoneService extends IService<UserPhone> {
    UserPhone getByUserId(Long userId);
}
