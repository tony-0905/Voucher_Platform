package com.hmdp;

import com.hmdp.config.RedisPrefixInitializer;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@MapperScan("com.hmdp.mapper")
@EnableAspectJAutoProxy(exposeProxy = true)
@EnableScheduling
public class HmDianPingApplication {

    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(HmDianPingApplication.class);
        app.addInitializers(new RedisPrefixInitializer());
        app.run(args);
    }
}
