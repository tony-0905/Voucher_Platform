package com.hmdp.utils;

public enum LockType {
    Reentrant,  // 可重入，最常用
    Fair,       // 公平锁，先到先得
    Read,       // 读写锁的读锁
    Write       // 读写锁的写锁
}