package com.hmdp.utils;

import cn.hutool.core.lang.UUID;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;


import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;


public class SimpleRedisLock implements ILcok{

    private String name;
//    @Resource
    private StringRedisTemplate redis;

//    public SimpleRedisLock(String name, StringRedisTemplate redis) {
//    }
//
//    public SimpleRedisLock(String name, StringRedisTemplate redis) {
//        this.redis = redis;
//        this.name = name;
//    }

    public SimpleRedisLock(String name, StringRedisTemplate redis) {
        this.name = name;
        this.redis = redis;
    }

    private static final String  key_prefix = "lock:";
    private static final String  id_prefix = UUID.randomUUID().toString( true)+"-";
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT;
    static {
        UNLOCK_SCRIPT = new DefaultRedisScript<>();
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);
    }

    @Override
    public boolean tryLock(Long timeoutSec) {
        //获取锁
        String threadId = id_prefix+Thread.currentThread().getId();
        String key = key_prefix+name;
        Boolean success = redis.opsForValue().
                setIfAbsent(key, threadId ,
                        timeoutSec, TimeUnit.SECONDS);

        //判断空指针
        return Boolean.TRUE.equals(success);
    }

//    @Override
//    public void unlock() {
//        //判断线程表示是否一致
//        String threadId = id_prefix+Thread.currentThread().getId();
//        String key = key_prefix+name;
//        String id = redis.opsForValue().get(key);
//        //释放锁
//        if(threadId.equals(id)){
//            redis.delete(key_prefix+name);
//        }
//
//    }
     @Override
     public void unlock() {
         String key = key_prefix+name;
         String threadId = id_prefix+Thread.currentThread().getId();
         redis.execute(UNLOCK_SCRIPT,
                Collections.singletonList(key),//转换单一集合
                threadId//线程标识
         );

     }
}
