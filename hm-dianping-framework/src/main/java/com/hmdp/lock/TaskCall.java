package com.hmdp.lock;

@FunctionalInterface
public interface TaskCall<T> {
    T call();
}
