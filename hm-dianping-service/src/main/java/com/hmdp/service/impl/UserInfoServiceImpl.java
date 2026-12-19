package com.hmdp.service.impl;

import com.hmdp.constant.RedisKeyManage;
import com.hmdp.dto.Result;
import com.hmdp.entity.UserInfo;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.lock.LockType;
import com.hmdp.lock.ServiceLockTool;
import com.hmdp.mapper.UserInfoMapper;
import com.hmdp.model.SeckillVoucherFullModel;
import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisKeyBuild;
import com.hmdp.service.IUserInfoService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import cn.hutool.core.util.StrUtil;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashSet;
import java.util.Set;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Slf4j
@Service
public class UserInfoServiceImpl extends ServiceImpl<UserInfoMapper, UserInfo> implements IUserInfoService {

    @Resource
    private RedisCache redisCache;

    @Resource
    private ServiceLockTool serviceLockTool;

    @Override
    public UserInfo getByUserId(Long userId) {
        return lambdaQuery().eq(UserInfo::getUserId, userId).one();
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result<Void> updateUserLevel(Long userId, Integer newLevel) {
        if (userId == null || newLevel == null
                || newLevel < 0 || newLevel > 9) {
            return Result.fail("等级必须是0~9");
        }
        RLock lock = serviceLockTool.getLock(
                LockType.Reentrant,
                "update_user_level",
                new String[]{String.valueOf(userId)});
        lock.lock();
        try {
            UserInfo userInfo = getByUserId(userId);
            if (userInfo == null) {
                return Result.fail("用户信息不存在");
            }
            int oldLevel = userInfo.getLevel() == null ? 0 : userInfo.getLevel();
            if (oldLevel == newLevel) {
                return Result.ok();
            }
            boolean updated = lambdaUpdate()
                    .set(UserInfo::getLevel, newLevel)
                    .eq(UserInfo::getUserId, userId)
                    .update();
            if (!updated) {
                return Result.fail("更新等级失败");
            }
            // Redis 倒排集合是派生索引：先删旧等级、再加新等级；失败只记日志，不回滚 DB
            try {
                if (oldLevel > 0) {
                    redisCache.raw().opsForSet().remove(levelSetKey(oldLevel), String.valueOf(userId));
                }
                if (newLevel > 0) {
                    redisCache.raw().opsForSet().add(levelSetKey(newLevel), String.valueOf(userId));
                }
            } catch (Exception e) {
                log.error("维护用户等级集合失败 userId={} oldLevel={} newLevel={}",
                        userId, oldLevel, newLevel, e);
            }
            return Result.ok();
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    @Override
    public void verifyUserLevel(SeckillVoucherFullModel voucher, Long userId) {
        if (voucher == null) {
            return;
        }
        String allowedLevels = voucher.getAllowedLevels();
        Integer minLevel = voucher.getMinLevel();
        boolean hasAllowed = StrUtil.isNotBlank(allowedLevels);
        if (!hasAllowed && minLevel == null) {
            return;
        }
        UserInfo userInfo = getByUserId(userId);
        if (userInfo == null) {
            throw new HmdpFrameException("用户不存在");
        }
        int level = userInfo.getLevel() == null ? 0 : userInfo.getLevel();
        if (hasAllowed) {
            Set<Integer> allowedSet = new HashSet<>();
            String[] parts = allowedLevels.split(",");
            for (String part : parts) {
                String trimmed = part.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                try {
                    allowedSet.add(Integer.valueOf(trimmed));
                } catch (NumberFormatException e) {
                    log.error("优惠券 allowedLevels 配置非法 voucherId={} allowedLevels={}",
                            voucher.getVoucherId(), allowedLevels, e);
                    throw new HmdpFrameException("优惠券等级配置错误");
                }
            }
            if (allowedSet.isEmpty()) {
                log.error("优惠券 allowedLevels 配置为空 voucherId={} allowedLevels={}",
                        voucher.getVoucherId(), allowedLevels);
                throw new HmdpFrameException("优惠券等级配置错误");
            }
            if (!allowedSet.contains(level)) {
                throw new HmdpFrameException("当前会员级别不满足参与条件");
            }
        }
        if (minLevel != null && level < minLevel) {
            throw new HmdpFrameException("当前会员级别不满足参与条件");
        }
    }

    private String levelSetKey(Integer level) {
        return RedisKeyBuild.rawKey(RedisKeyManage.SECKILL_USER_LEVEL_MEMBERS, level);
    }
}
