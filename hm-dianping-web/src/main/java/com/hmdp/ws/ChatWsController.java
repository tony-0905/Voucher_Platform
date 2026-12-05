package com.hmdp.ws;

import com.hmdp.dto.ChatMessageDTO;
import com.hmdp.dto.ChatSendDTO;
import com.hmdp.exception.ChatException;
import com.hmdp.service.IChatMessageService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.handler.annotation.MessageExceptionHandler;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

import jakarta.annotation.Resource;
import java.security.Principal;
import java.util.List;

@Slf4j
@Controller
public class ChatWsController {

    @Resource
    private IChatMessageService chatMessageService;

    @Resource
    private SimpMessagingTemplate messagingTemplate;

    @MessageMapping("/chat.send")
    public void send(@Payload ChatSendDTO dto, Principal principal) {
        Long fromId = Long.valueOf(principal.getName());
        ChatMessageDTO message = chatMessageService.sendMessage(fromId, dto);
        messagingTemplate.convertAndSendToUser(dto.getToId().toString(),
                "/queue/messages", message);
        messagingTemplate.convertAndSendToUser(principal.getName(),
                "/queue/ack", message);
    }

    @MessageMapping("/chat.sync")
    public void sync(Principal principal) {
        List<ChatMessageDTO> messages = chatMessageService.listUnread(Long.valueOf(principal.getName()), 200);
        for (ChatMessageDTO message : messages) {
            messagingTemplate.convertAndSendToUser(principal.getName(), "/queue/messages", message);
        }
    }

    @MessageExceptionHandler(ChatException.class)
    public void handleChatException(ChatException e, Principal principal) {
        log.warn("聊天消息处理失败：{}", e.getMessage());
        if (principal != null) {
            messagingTemplate.convertAndSendToUser(principal.getName(), "/queue/errors", e.getMessage());
        }
    }
}