package com.hmdp.controller;

import com.hmdp.dto.ChatFriendDTO;
import com.hmdp.dto.Result;
import com.hmdp.entity.User;
import com.hmdp.service.IChatMessageService;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.UserHolder;
import com.hmdp.ws.OnlineUserRegistry;
import org.springframework.web.bind.annotation.*;

import jakarta.annotation.Resource;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/chat")
public class ChatController {

    @Resource
    private IChatMessageService chatMessageService;

    @Resource
    private IFollowService followService;

    @Resource
    private IUserService userService;

    @Resource
    private OnlineUserRegistry onlineUserRegistry;

    @GetMapping("/friends")
    public Result friends() {
        Long userId = UserHolder.getUser().getId();
        List<Long> friendIds = followService.friendIds(userId);
        if (friendIds == null || friendIds.isEmpty()) {
            return Result.ok(Collections.emptyList());
        }

        Map<Long, Long> unreadMap = chatMessageService.unreadCountByFrom(userId);
        List<ChatFriendDTO> friends = userService.listByIds(friendIds).stream()
                .map(user -> toFriendDTO(user, unreadMap))
                .collect(Collectors.toList());
        return Result.ok(friends);
    }

    @GetMapping("/history")
    public Result history(@RequestParam Long friendId,
                          @RequestParam(required = false) Long lastId,
                          @RequestParam(defaultValue = "20") Integer size) {
        Long userId = UserHolder.getUser().getId();
        return Result.ok(chatMessageService.listHistory(userId, friendId, lastId, size));
    }

    @PutMapping("/read/{friendId}")
    public Result read(@PathVariable Long friendId) {
        Long userId = UserHolder.getUser().getId();
        chatMessageService.markRead(userId, friendId);
        return Result.ok();
    }

    @GetMapping("/unread")
    public Result unread() {
        Long userId = UserHolder.getUser().getId();
        return Result.ok(chatMessageService.countUnread(userId));
    }

    private ChatFriendDTO toFriendDTO(User user, Map<Long, Long> unreadMap) {
        ChatFriendDTO dto = new ChatFriendDTO();
        dto.setId(user.getId());
        dto.setNickName(user.getNickName());
        dto.setIcon(user.getIcon());
        dto.setOnline(onlineUserRegistry.isOnline(user.getId()));
        dto.setUnread(unreadMap.getOrDefault(user.getId(), 0L));
        return dto;
    }
}