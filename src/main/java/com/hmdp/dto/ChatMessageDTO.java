package com.hmdp.dto;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import lombok.Data;

import java.time.LocalDateTime;

@Data
public class ChatMessageDTO {
    @JsonSerialize(using = ToStringSerializer.class)
    private Long id;
    private Long fromId;
    private Long toId;
    private String content;
    private LocalDateTime createTime;
    private String tempId;
}