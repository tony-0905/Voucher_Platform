package com.hmdp.config;


import com.hmdp.id.SnowflakeIdGenerator;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class IdGeneratorConfig {
    @Bean
    public SnowflakeIdGenerator snowflakeIdGenerator(
            @Value("${hmdp.id.worker-id}") long workerId,
            @Value("${hmdp.id.data-center-id}") long dataCenterId
    ){
        return new SnowflakeIdGenerator(workerId, dataCenterId);

    }




}
