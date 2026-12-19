package com.hmdp.controller;


import com.hmdp.dto.Result;
import com.hmdp.service.IFollowService;
import org.springframework.web.bind.annotation.*;

import jakarta.annotation.Resource;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
@RestController
@RequestMapping("/follow")
public class FollowController {

    @Resource
    private IFollowService iFollowService;
    @PutMapping("/{id}/{isFollow}")
    public Result followquery(@PathVariable("id") Long followUserId,@PathVariable("isFollow")Boolean isFollow){


        return iFollowService.follow(followUserId,isFollow);
    }

    @GetMapping("/or/not/{id}")
    public Result isFollow(@PathVariable("id") Long followUserId){


        return iFollowService.isFollow(followUserId);
    }

    @GetMapping("/common/{id}")
    public Result queryCommonUser(@PathVariable("id")Long id){

        return iFollowService.followCommons(id);
    }

}
