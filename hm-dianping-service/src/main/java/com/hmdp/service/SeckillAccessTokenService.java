package com.hmdp.service;



public interface SeckillAccessTokenService {

    boolean isEnabled();
    String issue(Long voucherId, Long userId);
    boolean consume(Long voucherId, Long userId, String token);


}
