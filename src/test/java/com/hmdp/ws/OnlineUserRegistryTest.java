package com.hmdp.ws;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineUserRegistryTest {

    private final OnlineUserRegistry registry = new OnlineUserRegistry();

    @Test
    void staysOnlineUntilLastSessionRemoved() {
        registry.add(1L, "session-1");
        registry.add(1L, "session-2");
        assertTrue(registry.isOnline(1L));

        registry.remove(1L, "session-1");
        assertTrue(registry.isOnline(1L));

        registry.remove(1L, "session-2");
        assertFalse(registry.isOnline(1L));
    }

    @Test
    void removingUnknownSessionIsSafe() {
        registry.add(1L, "session-1");
        registry.remove(1L, "unknown");
        assertTrue(registry.isOnline(1L));

        registry.remove(2L, "session-1");
        assertFalse(registry.isOnline(2L));
    }
}