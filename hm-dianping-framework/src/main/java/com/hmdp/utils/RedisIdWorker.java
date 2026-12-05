package com.hmdp.utils;


import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.stereotype.Component;

import jakarta.annotation.Resource;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.TimeUnit;

@Component
public class RedisIdWorker {

    /*
    全局id生成器
    String keyPrefix//业务前缀
     */

    private static final long BEGIN_TIMESTAMP = 1767225600L;
    /*
    序列号位数
     */
    private static final long COUNT_BITS = 32;
    @Resource
    private StringRedisTemplate redis;
    public long nextId(String keyPrefix){
        // 生成时间
        LocalDateTime now = LocalDateTime.now();
        long second = now.toEpochSecond(ZoneOffset.UTC);
        long timeStep = second - BEGIN_TIMESTAMP;

        //生成序列号
        //2.1获取当前时间天数
        String format = now.format(DateTimeFormatter.ofPattern("yyyy:MM::dd"));
        String key = "icr:" + keyPrefix + ":" + format;
        Long count = redis.opsForValue().increment(key);//加format当前日期是因为方便统计和可以防止订单溢出
//        redis.expire(key,24L, TimeUnit.HOURS);
        //拼接并返回


        return timeStep<<COUNT_BITS | count;
    }




}
