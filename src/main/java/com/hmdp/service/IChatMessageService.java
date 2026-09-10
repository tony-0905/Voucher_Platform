package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.dto.ChatMessageDTO;
import com.hmdp.dto.ChatSendDTO;
import com.hmdp.entity.ChatMessage;

import java.util.List;
import java.util.Map;

public interface IChatMessageService extends IService<ChatMessage> {

    ChatMessageDTO sendMessage(Long fromId, ChatSendDTO dto);

    List<ChatMessageDTO> listUnread(Long userId, int limit);

    List<ChatMessageDTO> listHistory(Long userId, Long friendId, Long lastId, Integer size);

    Map<Long, Long> unreadCountByFrom(Long userId);

    Long countUnread(Long userId);

    void markRead(Long userId, Long friendId);
}