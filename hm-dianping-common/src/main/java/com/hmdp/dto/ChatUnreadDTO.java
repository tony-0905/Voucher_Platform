package com.hmdp.dto;

import lombok.Data;

@Data
public class ChatUnreadDTO {
    private Long fromId;
    private Long unread;
}