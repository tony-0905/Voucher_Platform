package com.hmdp.lua;

import cn.hutool.json.JSONUtil;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
public class SeckillVoucherOperate {

    @Resource
    private StringRedisTemplate redis;

    private DefaultRedisScript<String> script;

    @PostConstruct//bean 初始化时执行
    public void init() {
        script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(
                new ClassPathResource("lua/seckillVoucher.lua")));
        script.setResultType(String.class);
    }

    public SeckillVoucherDomain execute(List<String> keys, String[] args) {
        String json = redis.execute(script, keys, (Object[]) args);
        if (json == null) {
            log.error("秒杀脚本返回 null");
            return null;
        }
        return JSONUtil.toBean(json, SeckillVoucherDomain.class);
    }
}