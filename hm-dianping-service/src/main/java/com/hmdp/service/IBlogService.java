package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.Blog;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface IBlogService extends IService<Blog> {

    Result queryBlog(Integer current);

    Result qyeryBlogById(Long id);

    Result queryMyBlog(Integer current);

    Result likeBlog(Long id);

    Result queryblogLikes(Long id);

    Result savaBlog(Blog blog);

    Result queryBlogFollow(Long max, Integer offset);
}
