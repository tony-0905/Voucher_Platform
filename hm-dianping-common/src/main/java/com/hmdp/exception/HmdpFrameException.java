package com.hmdp.exception;

import com.hmdp.enums.BaseCode;

public class HmdpFrameException extends BaseException {

    public HmdpFrameException(BaseCode baseCode) {
        super(baseCode.getCode(), baseCode.getMsg());
    }

    public HmdpFrameException(String message) {
        super(message);
    }

    public HmdpFrameException(String message, Throwable cause) {
        super(message, cause);
    }
}