package com.hmdp.utils;

public interface ILcok {

    boolean tryLock(Long timeoutSec);

    void unlock();
}
