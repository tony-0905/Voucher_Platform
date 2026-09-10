package com.hmdp.mapper;

import com.hmdp.entity.Follow;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Delete;

import java.util.List;

import org.apache.ibatis.annotations.Select;
import java.util.List;
/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface FollowMapper extends BaseMapper<Follow> {

    @Delete("delete from tb_follow where user_id = #{userId} " +
            "and follow_user_id = #{followUserId}")
    void remove(Long userId, Long followUserId);


    @Select("select f1.follow_user_id from tb_follow f1 " +
            "join tb_follow f2 on f1.follow_user_id = f2.user_id " +
            "and f2.follow_user_id = f1.user_id " +
            "where f1.user_id = #{userId}")
    List<Long> selectFriendIds(Long userId);

}
