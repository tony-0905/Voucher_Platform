package com.hmdp.redis;

import cn.hutool.core.util.StrUtil;
import com.hmdp.constant.RedisKeyManage;
import lombok.Getter;

import java.util.Objects;

@Getter
public final class RedisKeyBuild {

    /**
     * 环境前缀，最终形态是 "hmdp-"。为空时不加前缀。
     */
    private static volatile String prefix = "";

    private final String relKey;

    private RedisKeyBuild(String relKey) {
        this.relKey = relKey;
    }

    public static void setPrefix(String p) {
        if (StrUtil.isBlank(p)) {
            prefix = "";
            return;
        }
        String normalized = p.endsWith("-") ? p.substring(0, p.length() - 1) : p;
        prefix = StrUtil.isBlank(normalized) ? "" : normalized + "-";
    }

    public static RedisKeyBuild createRedisKey(RedisKeyManage manage, Object... args) {
        return new RedisKeyBuild(rawKey(manage, args));
    }

    /**
     * 无占位符 / 基础设施 key 用这个，返回值直接给 redis-cli 或 Stream API。
     */
    public static String rawKey(RedisKeyManage manage, Object... args) {
        return prefix + String.format(manage.getKey(), args);
    }

    /**
     * 给非 key 模板的场景用，比如布隆过滤器名字。
     */
    public static String prefixed(String name) {
        return prefix + name;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        RedisKeyBuild that = (RedisKeyBuild) o;
        return relKey.equals(that.relKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(relKey);
    }
}