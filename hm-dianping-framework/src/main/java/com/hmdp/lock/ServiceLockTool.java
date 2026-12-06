package com.hmdp.lock;

import com.hmdp.enums.BaseCode;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.redis.RedisKeyBuild;
import jakarta.annotation.Resource;
import org.redisson.api.RLock;

import java.util.concurrent.TimeUnit;

public class ServiceLockTool {


    private final ServiceLockFactory factory;

    public ServiceLockTool(ServiceLockFactory factory) {
        this.factory = factory;
    }

    public void execute(TaskRun task, String name, String[] keys, long waitSeconds) {
        String lockName = buildLockName(name, keys);
        ServiceLocker locker = factory.getLock(LockType.Reentrant);
        if (!locker.tryLock(lockName, waitSeconds, TimeUnit.SECONDS)) {
            throw new HmdpFrameException(BaseCode.REQUEST_FREQUENT);
        }
        try {
            task.run();
        } finally {
            locker.unlock(lockName);
        }
    }

    public <T> T submit(TaskCall<T> task, String name, String[] keys, long waitSeconds) {
        String lockName = buildLockName(name, keys);
        ServiceLocker locker = factory.getLock(LockType.Reentrant);
        if (!locker.tryLock(lockName, waitSeconds, TimeUnit.SECONDS)) {
            throw new HmdpFrameException(BaseCode.REQUEST_FREQUENT);
        }
        try {
            return task.call();
        } finally {
            locker.unlock(lockName);
        }
    }

    /**
     * 需要自己控制 tryLock / 双重检查时用这个，别在业务里直接 redissonClient.getLock。
     */
    public RLock getLock(LockType lockType, String name, String[] keys) {
        return factory.getLock(lockType).getLock(buildLockName(name, keys));
    }

    private String buildLockName(String name, String[] keys) {
        return RedisKeyBuild.prefixed("SERVICE_LOCK:" + name + ":" + String.join(":", keys));
    }
}