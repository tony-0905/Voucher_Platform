package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.ChatMessageDTO;
import com.hmdp.dto.ChatSendDTO;
import com.hmdp.dto.ChatUnreadDTO;
import com.hmdp.entity.ChatMessage;
import com.hmdp.mapper.ChatMessageMapper;
import com.hmdp.service.IChatMessageService;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.ws.ChatException;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class ChatMessageServiceImpl extends ServiceImpl<ChatMessageMapper, ChatMessage> implements IChatMessageService {

    private static final int MAX_CONTENT_LENGTH = 500;
    private static final int MAX_PAGE_SIZE = 100;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private IFollowService followService;

    @Resource
    private IUserService userService;

    @Override
    public ChatMessageDTO sendMessage(Long fromId, ChatSendDTO dto) {
        if (dto == null || dto.getToId() == null) {
            throw new ChatException("接收人不能为空");
        }
        if (StrUtil.isBlank(dto.getContent())) {
            throw new ChatException("消息内容不能为空");
        }
        String content = dto.getContent().trim();
        if (content.length() > MAX_CONTENT_LENGTH) {
            throw new ChatException("消息内容不能超过" + MAX_CONTENT_LENGTH + "字");
        }
        if (fromId.equals(dto.getToId())) {
            throw new ChatException("不能给自己发消息");
        }
        if (userService.getById(dto.getToId()) == null) {
            throw new ChatException("接收用户不存在");
        }
        if (!followService.isFriend(fromId, dto.getToId())) {
            throw new ChatException("你们还不是好友");
        }

        ChatMessage message = new ChatMessage()
                .setId(redisIdWorker.nextId("chat"))
                .setFromId(fromId)
                .setToId(dto.getToId())
                .setContent(content)
                .setStatus(0)
                .setCreateTime(LocalDateTime.now());
        save(message);

        ChatMessageDTO result = BeanUtil.copyProperties(message, ChatMessageDTO.class);
        result.setTempId(dto.getTempId());
        return result;
    }

    @Override
    public List<ChatMessageDTO> listUnread(Long userId, int limit) {
        List<ChatMessage> messages = query()
                .eq("to_id", userId)
                .eq("status", 0)
                .orderByAsc("id")
                .last("limit " + limit)
                .list();
        return toDTOList(messages);
    }

    @Override
    public List<ChatMessageDTO> listHistory(Long userId, Long friendId, Long lastId, Integer size) {
        if (friendId == null) {
            throw new ChatException("friendId不能为空");
        }
        int pageSize = (size == null || size < 1 || size > MAX_PAGE_SIZE) ? 20 : size;

        LambdaQueryWrapper<ChatMessage> wrapper = new LambdaQueryWrapper<>();
        wrapper.and(w -> w.eq(ChatMessage::getFromId, userId).eq(ChatMessage::getToId, friendId))
                .or(w -> w.eq(ChatMessage::getFromId, friendId).eq(ChatMessage::getToId, userId))
                .lt(lastId != null, ChatMessage::getId, lastId)
                .orderByDesc(ChatMessage::getId)
                .last("limit " + pageSize);

        return toDTOList(list(wrapper));
    }

    @Override
    public Map<Long, Long> unreadCountByFrom(Long userId) {
        List<ChatUnreadDTO> list = baseMapper.countUnreadGroupByFrom(userId);
        if (list == null || list.isEmpty()) {
            return Collections.emptyMap();
        }
        return list.stream().collect(Collectors.toMap(ChatUnreadDTO::getFromId, ChatUnreadDTO::getUnread));
    }

    @Override
    public Long countUnread(Long userId) {
        Integer count = baseMapper.countUnread(userId);
        return count == null ? 0L : count.longValue();
    }

    @Override
    public void markRead(Long userId, Long friendId) {
        baseMapper.markRead(userId, friendId);
    }

    private List<ChatMessageDTO> toDTOList(List<ChatMessage> messages) {
        return messages.stream()
                .map(m -> BeanUtil.copyProperties(m, ChatMessageDTO.class))
                .collect(Collectors.toList());
    }
}