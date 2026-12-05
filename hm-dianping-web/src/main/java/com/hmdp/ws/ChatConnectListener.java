package com.hmdp.ws;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.messaging.simp.SimpMessageHeaderAccessor;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.messaging.SessionConnectedEvent;
import org.springframework.web.socket.messaging.SessionDisconnectEvent;

import jakarta.annotation.Resource;
import java.security.Principal;

@Slf4j
@Component
public class ChatConnectListener {

    @Resource
    private OnlineUserRegistry onlineUserRegistry;

    @EventListener
    public void onConnected(SessionConnectedEvent event) {
        Long userId = parseUserId(event.getUser());
        String sessionId = SimpMessageHeaderAccessor.getSessionId(event.getMessage().getHeaders());
        if (userId == null || sessionId == null) {
            return;
        }
        onlineUserRegistry.add(userId, sessionId);
        log.info("用户{}建立聊天连接，sessionId={}", userId, sessionId);
    }

    @EventListener
    public void onDisconnected(SessionDisconnectEvent event) {
        Long userId = parseUserId(event.getUser());
        if (userId == null) {
            return;
        }
        onlineUserRegistry.remove(userId, event.getSessionId());
        log.info("用户{}断开聊天连接，sessionId={}", userId, event.getSessionId());
    }

    private Long parseUserId(Principal principal) {
        if (principal == null) {
            return null;
        }
        try {
            return Long.valueOf(principal.getName());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}