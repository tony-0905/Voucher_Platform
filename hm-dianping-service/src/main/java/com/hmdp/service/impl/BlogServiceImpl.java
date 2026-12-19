package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Blog;
import com.hmdp.entity.Follow;
import com.hmdp.entity.User;
import com.hmdp.id.SnowflakeIdGenerator;
import com.hmdp.mapper.BlogMapper;
import com.hmdp.service.IBlogService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.SystemConstants;
import com.hmdp.utils.UserHolder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;

import jakarta.annotation.Resource;
import java.time.ZoneOffset;
import java.util.*;
import java.util.stream.Collectors;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@Service
public class BlogServiceImpl extends ServiceImpl<BlogMapper, Blog> implements IBlogService {



    @Resource
    private IUserService  userService;
    @Resource
    private StringRedisTemplate redis;
    @Resource
    private IFollowService iFollowService;
    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;


    @Override
    public Result queryBlog(Integer current) {
        // 根据用户查询
        Page<Blog> page = query()
                .orderByDesc("liked")
                .page(new Page<>(current, SystemConstants.MAX_PAGE_SIZE));
        // 获取当前页数据
        List<Blog> records = page.getRecords();
        // 查询用户
        records.forEach(blog->{
            this.queryBlogUser(blog);
            this.isBlogLiked(blog);
        });

        return Result.ok(records);
    }

    @Override
    public Result qyeryBlogById(Long id) {

        Blog blog = getById(id);

        if(blog==null){
            return  Result.fail("笔记不存在");
        }

        queryBlogUser(blog);
        //查询blog是否被点赞
        isBlogLiked(blog);
        return Result.ok(blog);
    }

    private void isBlogLiked(Blog blog) {
        //1.获取用户
        UserDTO userDao = UserHolder.getUser();
        if(userDao==null){
            log.error("用户未登录！");
            return;
        }
        Long userID = userDao.getId();

        //2.判断当前登录的用户是否已点赞
        String key = "blog:liked:"+blog.getId();
        Double score = redis.opsForZSet().score(key, userID.toString());
        blog.setIsLike(score!=null);
    }

    @Override
    public Result queryMyBlog(Integer current) {
        // 获取登录用户
        UserDTO user = UserHolder.getUser();
        // 根据用户查询
        Page<Blog> page = query()
                .eq("user_id", user.getId()).page(new Page<>(current,
                        SystemConstants.MAX_PAGE_SIZE));
        // 获取当前页数据
        List<Blog> records = page.getRecords();
        return Result.ok(records);
    }

    @Override
    public Result likeBlog(Long id) {
//        // 修改点赞数量--相当于update，eq ==  where id = {id}
//        blogService.update()
//                .setSql("liked = liked + 1").eq("id", id).update();

        //1.获取用户
        Long userID = UserHolder.getUser().getId();

        //2.判断当前登录的用户是否已点赞
        String key = "blog:liked:"+id;
        Double score = redis.opsForZSet().score(key, userID.toString());
        if(score==null) {
            //3.如果未点赞，可以点赞
            boolean issucsess = update().setSql("liked = liked + 1").eq("id", id).update();
            //3.1数据库+1
            //3.3保存用户到redis的set集合
            if(issucsess){
                redis.opsForZSet().add(key,userID.toString(),System.currentTimeMillis());
            }
        }else {

            //4.如果已点赞，取消点赞
            boolean issucsess = update().setSql("liked = liked -1").eq("id", id).update();

            //4.1数据库-1
            //4.1把用户从redis的set集合删除
            redis.opsForZSet().remove(key,userID.toString());
        }
        return Result.ok();

    }
    /*
    long id
     */

    @Override
    public Result queryblogLikes(Long id) {
        //查询前五个点赞的用户  redis z range 0-4
        String key = "blog:liked:"+id;
        Set<String> setUser = redis.opsForZSet().range(key, 0, 4);
        if(setUser==null || setUser.isEmpty()){
            return Result.ok(Collections.emptyList());
        }

        //解析除用户id
        List<Long> ids = setUser.stream().map(Long::valueOf).collect(Collectors.toList());
        //根据用户id查询用户
        String strjoin = StrUtil.join(",", ids);
        List<UserDTO> userDaos = userService.query().in("id",ids)
                .last("order by field(id,"+strjoin+")").list()
                .stream()
                .map(user -> BeanUtil.copyProperties(user, UserDTO.class))
                .collect(Collectors.toList());


        //返回




        return Result.ok(userDaos) ;
    }

    @Override
    public Result savaBlog(Blog blog) {
        // 获取登录用户
        UserDTO user = UserHolder.getUser();
        blog.setUserId(user.getId());
        if (blog.getId() == null) {
            blog.setId(snowflakeIdGenerator.nextId());
        }
        // 保存探店博文
        boolean issucess = this.save(blog);

        if(!issucess){
            return Result.fail("新增笔记失败");
        }

        //查当前用户关注的所有粉丝select * from tb_follow where follow_id =
        List<Follow> followUserIds = iFollowService.query().eq("follow_user_id",
                user.getId()).list();

        for (Follow  follow : followUserIds){
            // 粉丝id：follow 表里 user_id 是关注者（粉丝），follow_user_id 是被关注的作者
            Long userID = follow.getUserId();
            //推送粉丝id
            String key = "feed:"+userID;
            redis.opsForZSet().add(key,blog.getId().toString(),
                    System.currentTimeMillis());

        }

        // 返回id

        return Result.ok(blog.getId());
    }

    @Override
    public Result queryBlogFollow(Long max, Integer offset) {
        
        UserDTO user = UserHolder.getUser();//获取当前用户
        
        String key = "feed:" + user.getId();
        //查询收件箱
        Set<ZSetOperations.TypedTuple<String>> typedTuples = redis.opsForZSet().reverseRangeByScoreWithScores(
                key, 0, max
                , offset, 3
        );
        if(typedTuples==null || typedTuples.isEmpty()){
            return Result.ok("你关注的用户没有发博客！");
        }


        
        //解析数据：blogId,score
        long minTime = 0;
        List<Long> ids = new ArrayList<>(typedTuples.size());//创建id的list集合
        int ofs = 1;

        for (ZSetOperations.TypedTuple<String> tuple : typedTuples){


            //获取id
            ids.add(Long.valueOf(tuple.getValue()));

            long time = tuple.getScore().longValue();

            if(time==minTime){
                ofs++;

            }else {
                minTime = time;
                ofs=1;
            }


        }

        String idStr = StrUtil.join(",", ids);
        List<Blog> blogList = query().in("id",ids)
                .last("order by field(id,"+idStr+")").list();


        for(Blog blog:blogList){
            //判断blog的点赞情况
            queryBlogUser(blog);
            //查询blog是否被点赞
            isBlogLiked(blog);

        }

        //返回blog和offset
        //封装返回结果
        ScrollResult r = new ScrollResult();
        r.setList(blogList);
        r.setMinTime(minTime);
        r.setOffset(ofs);
        
        return Result.ok(r);
        
        
        
    }

    private void queryBlogUser(Blog blog){
        Long userId = blog.getUserId();
        User user = userService.getById(userId);
        blog.setName(user.getNickName());
        blog.setIcon(user.getIcon());
    }


}
