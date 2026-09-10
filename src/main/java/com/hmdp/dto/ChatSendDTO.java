package com.hmdp.dto;

import lombok.Data;

@Data
public class ChatSendDTO {
    private Long toId;
    private String content;
    private String tempId;
}