package com.hmdp.ws;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class OnlineUserRegistry {

    private final Map<Long, Set<String>> userSessions = new ConcurrentHashMap<>();

    public void add(Long userId, String sessionId) {
        userSessions.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet()).add(sessionId);
    }

    public void remove(Long userId, String sessionId) {
        userSessions.computeIfPresent(userId, (k, sessions) -> {
            sessions.remove(sessionId);
            return sessions.isEmpty() ? null : sessions;
        });
    }

    public boolean isOnline(Long userId) {
        return userSessions.containsKey(userId);
    }
}