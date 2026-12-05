package com.hmdp.enums;

import lombok.Getter;

@Getter
public enum ChatMessageStatus {
    UNREAD(0, "未读"),
    READ(1, "已读");

    private final int code;
    private final String desc;

    ChatMessageStatus(int code, String desc) {
        this.code = code;
        this.desc = desc;
    }
}