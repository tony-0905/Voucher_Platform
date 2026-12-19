package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.Follow;
import com.baomidou.mybatisplus.extension.service.IService;

import java.util.List;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IFollowService extends IService<Follow> {

    Result follow(Long followUserId, Boolean isFollow);

    Result unfollow(Long followUserId);

    Result getFollows(Long userId);

    Result getFans(Long userId);

    Result isFollow(Long followUserId);

    Result followCommons(Long id);

    boolean isFriend(Long userId, Long friendId);

    List<Long> friendIds(Long userId);
}
