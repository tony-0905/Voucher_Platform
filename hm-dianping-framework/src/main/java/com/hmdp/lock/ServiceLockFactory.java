package com.hmdp.lock;

public class ServiceLockFactory {

    private final ServiceLocker reentrantLocker;

    public ServiceLockFactory(ServiceLocker reentrantLocker) {
        this.reentrantLocker = reentrantLocker;
    }

    public ServiceLocker getLock(LockType type) {
        if (type == LockType.Reentrant) {
            return reentrantLocker;
        }
        throw new UnsupportedOperationException(type + " 还没实现");
    }
}