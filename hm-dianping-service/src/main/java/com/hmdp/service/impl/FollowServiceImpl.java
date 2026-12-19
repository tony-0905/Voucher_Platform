package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Follow;
import com.hmdp.entity.User;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.FollowMapper;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.Resource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * <p>
 *  关注服务实现
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Service
public class FollowServiceImpl extends ServiceImpl<FollowMapper, Follow> implements IFollowService {

    @Resource
    private FollowMapper followMapper;

    @Resource
    private StringRedisTemplate redis;

    @Resource
    private IUserService iUserService;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result follow(Long followUserId, Boolean isFollow) {
        if (followUserId == null) {
            return Result.fail("关注用户id不能为空");
        }
        Long userId = UserHolder.getUser().getId();
        if (userId.equals(followUserId)) {
            return Result.fail("不能关注自己");
        }
        String followsKey = "follows:" + userId;
        if (Boolean.TRUE.equals(isFollow)) {
            long count = query()
                    .eq("user_id", userId)
                    .eq("follow_user_id", followUserId)
                    .count();
            if (count > 0) {
                redis.opsForSet().add(followsKey, String.valueOf(followUserId));
                return Result.ok();
            }
            Follow follow = new Follow();
            follow.setId(snowflakeIdGenerator.nextId());
            follow.setUserId(userId);
            follow.setFollowUserId(followUserId);
            boolean success = save(follow);
            if (!success) {
                return Result.fail("关注失败");
            }
            redis.opsForSet().add(followsKey, String.valueOf(followUserId));
            return Result.ok();
        }
        followMapper.remove(userId, followUserId);
        redis.opsForSet().remove(followsKey, String.valueOf(followUserId));
        return Result.ok();
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result unfollow(Long followUserId) {
        return follow(followUserId, Boolean.FALSE);
    }

    @Override
    public Result getFollows(Long userId) {
        if (userId == null) {
            return Result.fail("用户id不能为空");
        }
        List<Follow> follows = query()
                .eq("user_id", userId)
                .orderByDesc("create_time")
                .list();
        List<Long> userIds = new ArrayList<>();
        if (follows != null) {
            for (Follow follow : follows) {
                if (follow.getFollowUserId() != null) {
                    userIds.add(follow.getFollowUserId());
                }
            }
        }
        return Result.ok(buildUserDtoList(userIds));
    }

    @Override
    public Result getFans(Long userId) {
        if (userId == null) {
            return Result.fail("用户id不能为空");
        }
        List<Follow> follows = query()
                .eq("follow_user_id", userId)
                .orderByDesc("create_time")
                .list();
        List<Long> userIds = new ArrayList<>();
        if (follows != null) {
            for (Follow follow : follows) {
                if (follow.getUserId() != null) {
                    userIds.add(follow.getUserId());
                }
            }
        }
        return Result.ok(buildUserDtoList(userIds));
    }

    private List<UserDTO> buildUserDtoList(List<Long> userIds) {
        List<UserDTO> result = new ArrayList<>();
        if (userIds == null || userIds.isEmpty()) {
            return result;
        }
        List<User> users = iUserService.listByIds(userIds);
        if (users == null || users.isEmpty()) {
            return result;
        }
        Map<Long, User> userMap = new HashMap<>();
        for (User user : users) {
            userMap.put(user.getId(), user);
        }
        for (Long userId : userIds) {
            User user = userMap.get(userId);
            if (user == null) {
                continue;
            }
            UserDTO dto = BeanUtil.copyProperties(user, UserDTO.class);
            result.add(dto);
        }
        return result;
    }

    @Override
    public Result isFollow(Long followUserId) {
        Long userId = UserHolder.getUser().getId();
        long count = query().eq("user_id", userId).eq("follow_user_id", followUserId).count();
        return Result.ok(count > 0);
    }

    @Override
    public Result followCommons(Long id) {
        Long userId = UserHolder.getUser().getId();
        String key = "follows:" + userId;
        String key2 = "follows:" + id;
        Set<String> keys = redis.opsForSet().intersect(key, key2);
        if (keys == null || keys.isEmpty()) {
            return Result.ok(Collections.emptyList());
        }
        List<Long> ids = new ArrayList<>();
        for (String keyMember : keys) {
            ids.add(Long.valueOf(keyMember));
        }
        return Result.ok(buildUserDtoList(ids));
    }

    @Override
    public boolean isFriend(Long userId, Long friendId) {
        long count1 = query().eq("user_id", userId).eq("follow_user_id", friendId).count();
        long count2 = query().eq("user_id", friendId).eq("follow_user_id", userId).count();
        return count1 > 0 && count2 > 0;
    }

    @Override
    public List<Long> friendIds(Long userId) {
        return followMapper.selectFriendIds(userId);
    }
}
