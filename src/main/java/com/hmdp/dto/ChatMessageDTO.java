package com.hmdp.dto;

import lombok.Data;

import java.time.LocalDateTime;

@Data
public class ChatMessageDTO {
    private Long id;
    private Long fromId;
    private Long toId;
    private String content;
    private LocalDateTime createTime;
    private String tempId;
}