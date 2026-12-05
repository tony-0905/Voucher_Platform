package com.hmdp.dto;

import lombok.Data;

@Data
public class ChatFriendDTO {
    private Long id;
    private String nickName;
    private String icon;
    private Boolean online;
    private Long unread;
}