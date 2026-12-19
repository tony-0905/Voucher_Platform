package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.bean.copier.CopyOptions;
import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.RandomUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.constant.RedisKeyManage;
import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.User;
import com.hmdp.entity.UserInfo;
import com.hmdp.entity.UserPhone;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.UserMapper;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.IUserInfoService;
import com.hmdp.service.IUserPhoneService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RegexUtils;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;

import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.BitFieldSubCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.USER_SIGN_KEY;
import static com.hmdp.utils.SystemConstants.USER_NICK_NAME_PREFIX;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class UserServiceImpl extends ServiceImpl<UserMapper, User> implements IUserService {
    @Autowired
    private StringRedisTemplate redis;



    @Resource
    private IUserPhoneService userPhoneService;

    @Resource
    private IUserInfoService userInfoService;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;



    @Override
    public Result sendCode(String phone) {
        String code;
        code = "898989";
        //1.校验手机号
        if (RegexUtils.isPhoneInvalid(phone)) {
            //2.不符合返回错误信息
            return Result.fail("手机号格式无效~喵~");
        }


        //3.符合生成验证码

//        String code1 =RandomUtil.randomNumbers(6);
        //4.保存到session
//        session.setAttribute("code", code);
        //存到redis
        redis.opsForValue().set(RedisConstants.LOGIN_CODE_KEY +phone,  code,
                RedisConstants.LOGIN_CODE_TTL, TimeUnit.MINUTES);
        //5.发送验证码

        log.info("给手机号：" + phone);
        log.info("发送验证码：" + code );
        return Result.ok();
    }

    @Override
    public Result login(LoginFormDTO loginForm) {
        //1.校验手机号
        String phone = loginForm.getPhone();
        if(RegexUtils.isPhoneInvalid(phone)){
            //2.不符合返回错误信息
            return Result.fail("手机号格式无效");
        }

        //3.校验验证码--从redis查询
        String cache_code = redis.opsForValue().get(RedisConstants.LOGIN_CODE_KEY + phone);
        String user_code = loginForm.getCode();//用户输入的验证码
        if(cache_code == null || !cache_code.equals(user_code)){
            return Result.fail("验证码错误");
        }

        //4.符合返回结果,根据手机号查询用户

        UserPhone userPhone =  userPhoneService.lambdaQuery().eq(
                UserPhone::getPhone,phone
        ).one();

        User user;
        if(userPhone == null){
            user = ((IUserService) AopContext.currentProxy()).createNewUser(phone);
        }else {
            user = getById(userPhone.getUserId());
        }
        if(user == null){
            return Result.fail("用户不存在");
        }

        //7.保存用户信息得到session
        //7.1生成随机token，作为登录令牌
        String  token = UUID.randomUUID().toString(true);
        log.info(RedisConstants.LOGIN_USER_KEY + "  token:{}", token);
        //7.2讲user对象转化为hash存储
        UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);//user当中的所有属性复制到userDao中的有的属性
//        session.setAttribute("user", userDTO);
        Map<String, Object> usermap = BeanUtil.beanToMap(userDTO,new HashMap<>(),
                CopyOptions.create().setIgnoreCase(true).setFieldValueEditor((fieldName,fieldValue)->
                        fieldValue.toString()));

        String loginKey = RedisConstants.LOGIN_USER_KEY + token;
        redis.opsForHash().putAll(loginKey, usermap);
//        7.4设置有效期-30分钟
        redis.expire(loginKey, RedisConstants.LOGIN_USER_TTL, TimeUnit.MINUTES);
        //8.返回token

        return Result.ok(token);

    }

    @Override
    public Result sign() {
        // 1.获取当前登录用户
        Long userId = UserHolder.getUser().getId();
        // 2.获取日期
        LocalDateTime now = LocalDateTime.now();
        // 3.拼接key
        String keySuffix = now.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = USER_SIGN_KEY + userId + keySuffix;
        // 4.获取今天是本月的第几天
        int dayOfMonth = now.getDayOfMonth();
        // 5.写入Redis SETBIT key offset 1
        redis.opsForValue().setBit(key,
                dayOfMonth - 1, true);
        return Result.ok();
    }

    @Override
    public Result signCount() {
        // 1.获取当前登录用户
        Long userId = UserHolder.getUser().getId();
        // 2.获取日期
        LocalDateTime now = LocalDateTime.now();
        // 3.拼接key
        String keySuffix = now.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = USER_SIGN_KEY + userId + keySuffix;
        // 4.获取今天是本月的第几天
        int dayOfMonth = now.getDayOfMonth();
        // 5.获取本月截止今天为止的所有的签到记录，返回的是一个十进制的数字 BITFIELD sign:5:202203 GET u14 0
        List<Long> result = redis.opsForValue().bitField(
                key,
                BitFieldSubCommands.create()
                        .get(BitFieldSubCommands.BitFieldType.unsigned(dayOfMonth)).valueAt(0)
        );
        if (result == null || result.isEmpty()) {
            // 没有任何签到结果
            return Result.ok(0);
        }
        Long num = result.get(0);
        if (num == null || num == 0) {
            return Result.ok(0);
        }
        // 6.循环遍历
        int count = 0;
        while (true) {
            // 6.1.让这个数字与1做与运算，得到数字的最后一个bit位  // 判断这个bit位是否为0
            if ((num & 1) == 0) {
                // 如果为0，说明未签到，结束
                break;
            }else {
                // 如果不为0，说明已签到，计数器+1
                count++;
            }
            // 把数字右移一位，抛弃最后一个bit位，继续下一个bit位
            num >>>= 1;
        }
        return Result.ok(count);
    }

    @Override
    @Transactional
    public User createNewUser(String phone) {
        Long userId = snowflakeIdGenerator.nextId();

        User user = new User();
        user.setPhone(phone);
        user.setId(userId);
        user.setNickName(USER_NICK_NAME_PREFIX + RandomUtil.randomString(10));
        save(user);

        UserInfo info = new UserInfo();
        info.setId(snowflakeIdGenerator.nextId());
        info.setUserId(userId);
        info.setLevel(1);
        userInfoService.save(info);

        UserPhone userPhone =  new UserPhone();
        userPhone.setId(snowflakeIdGenerator.nextId());
        userPhone.setUserId(userId);
        userPhone.setPhone(phone);
        userPhoneService.save(userPhone);

        // 事务提交后再写 Redis 等级集合，避免事务回滚留下脏成员；失败只记日志，后续可由回填脚本修复
        addUserToLevelSetAfterCommit(userId, info.getLevel());

        return user;
    }

    private void addUserToLevelSetAfterCommit(Long userId, Integer level) {
        if (userId == null || level == null || level <= 0) {
            return;
        }
        String levelSetKey = RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_USER_LEVEL_MEMBERS, level);
        String uid = String.valueOf(userId);
        Runnable action = () -> {
            try {
                redis.opsForSet().add(levelSetKey, uid);
            } catch (Exception e) {
                log.error("注册后维护等级集合失败 userId={} level={}", userId, level, e);
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }

    @Override
    public Result logout(String token) {
        if(StrUtil.isBlank(token)){
            return Result.fail("还未登录，牲口");
        }
        redis.delete(RedisConstants.LOGIN_USER_KEY+token);
        return Result.ok();
    }
}
