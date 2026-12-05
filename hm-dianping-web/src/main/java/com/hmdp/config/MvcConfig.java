package com.hmdp.config;

import com.hmdp.utils.LoginInterceptor;
import com.hmdp.utils.RefreshTokenInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Controller;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import jakarta.annotation.Resource;

@Configuration
public class MvcConfig implements WebMvcConfigurer {
    @Resource
    private StringRedisTemplate redis;
    @Override
    public void addInterceptors(InterceptorRegistry registry) {
//        registry.addInterceptor(new LoginInterceptor())
//                .excludePathPatterns(
//                        "/user/code", "/user/login", "/blog/hot",
//                        "/shop/**", "/shop-type/**", "/upload/**", "/voucher/**"
//                ).order(1);//根据业务逻辑先放行这些接
        registry.addInterceptor(new RefreshTokenInterceptor(redis))
                .addPathPatterns("/**").order(0);//order控制先后顺序

        registry.addInterceptor(new LoginInterceptor())
                .excludePathPatterns(
                        "/user/code", "/user/login", "/blog/hot",
                        "/shop/**", "/shop-type/**", "/upload/**", "/voucher/**",
                        "/chat-test.html"
                ).order(1);

    }




}
