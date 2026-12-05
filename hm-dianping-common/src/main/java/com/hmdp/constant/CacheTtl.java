package com.hmdp.constant;

import java.time.Duration;

public final class CacheTtl {

    private CacheTtl() {
    }

    public static final Duration LOGIN_CODE = Duration.ofMinutes(2);
    public static final Duration LOGIN_TOKEN = Duration.ofMinutes(30);
    public static final Duration SHOP = Duration.ofMinutes(30);
    public static final Duration SHOP_NULL = Duration.ofMinutes(5);
    public static final Duration SHOP_TYPE = Duration.ofMinutes(60);
    public static final Duration SHOP_LOCK = Duration.ofSeconds(5);
}
