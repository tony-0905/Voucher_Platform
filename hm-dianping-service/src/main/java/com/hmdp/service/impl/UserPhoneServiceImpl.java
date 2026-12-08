package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.entity.UserPhone;
import com.hmdp.mapper.UserPhoneMapper;
import com.hmdp.service.IUserPhoneService;
import org.springframework.stereotype.Service;

@Service
public class UserPhoneServiceImpl extends ServiceImpl<UserPhoneMapper, UserPhone>
        implements IUserPhoneService {

    @Override
    public UserPhone getByUserId(Long userId) {
        return lambdaQuery().eq(UserPhone::getUserId, userId).one();
    }
}
