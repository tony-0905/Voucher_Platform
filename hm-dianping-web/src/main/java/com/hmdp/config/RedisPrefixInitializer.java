package com.hmdp.config;

import com.hmdp.redis.RedisKeyBuild;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;

public class RedisPrefixInitializer
        implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    @Override
    public void initialize(ConfigurableApplicationContext context) {
        String prefix = context.getEnvironment()
                .getProperty("hmdp.redis.prefix", "");
        RedisKeyBuild.setPrefix(prefix);
    }
}