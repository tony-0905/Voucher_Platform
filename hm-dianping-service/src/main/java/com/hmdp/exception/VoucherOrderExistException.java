package com.hmdp.exception;

public class VoucherOrderExistException extends RuntimeException {

    private final Long orderId;

    public VoucherOrderExistException(Long orderId) {
        super("订单已存在: " + orderId);
        this.orderId = orderId;
    }

    public Long getOrderId() {
        return orderId;
    }
}