package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Follow;
import com.hmdp.entity.User;
import com.hmdp.mapper.FollowMapper;
import com.hmdp.service.IFollowService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.service.IUserService;
import com.hmdp.utils.UserHolder;
import net.sf.jsqlparser.expression.LongValue;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class FollowServiceImpl extends ServiceImpl<FollowMapper, Follow> implements IFollowService {

    @Resource
    private FollowMapper followMapper;
    @Resource
    private StringRedisTemplate redis;
    @Resource
    private IUserService iUserService;

    @Override
    public Result follow(Long followUserId, Boolean isFollow) {
        Follow follow = new Follow();
        Long userId = UserHolder.getUser().getId();
        //判断是关注还是取关

        if(isFollow){
            //关注，慈宁赠数据
            follow.setUserId(userId);
            follow.setFollowUserId(followUserId);
            boolean issucess = save(follow);

            if(issucess){
                //把关注目标的用户id放进set集合
                String key  = "follows:" + userId.toString();
                redis.opsForSet().add(key,followUserId.toString());
            }
        }else {
            //去管，删数据
            followMapper.remove(userId,followUserId);
            String key  = "follows:";

            //移除关注用户id，
            redis.opsForSet().remove(key+userId.toString(),followUserId.toString());

        }



        return Result.ok();
    }

    @Override
    public Result isFollow(Long followUserId) {
        Long userId = UserHolder.getUser().getId();
        Integer count = query().eq("user_id", userId).eq("follow_user_id", followUserId).count();


        //count > 0证明关注了,否则没有
        return Result.ok(count > 0);
    }

    @Override
    public Result followCommons(Long id) {
        //获取当前用户
        Long userId = UserHolder.getUser().getId();
        String key  = "follows:" + userId.toString();

        String key2 = "follows:" + id;
        //求交集

        Set<String> keys = redis.opsForSet().intersect(key, key2);
        if (keys == null || keys.isEmpty()) {
            // 无交集
            return Result.ok(Collections.emptyList());
        }

        List<Long> ids = keys.stream().map(Long::valueOf).
                collect(Collectors.toList());

        Stream<UserDTO> userDTOStream = iUserService.listByIds(ids)
                .stream()
                .map(user -> BeanUtil.copyProperties(user, UserDTO.class));


        return Result.ok(userDTOStream);
    }


    @Override
    public boolean isFriend(Long userId, Long friendId) {
        Integer count1 = query().eq("user_id", userId).eq("follow_user_id", friendId).count();
        Integer count2 = query().eq("user_id", friendId).eq("follow_user_id", userId).count();
        return count1 > 0 && count2 > 0;
    }

    @Override
    public List<Long> friendIds(Long userId) {
        return followMapper.selectFriendIds(userId);
    }
}
