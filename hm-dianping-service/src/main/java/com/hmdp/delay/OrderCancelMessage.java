package com.hmdp.delay;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderCancelMessage {

    private Long orderId;
    private Long userId;
    private Long voucherId;
}