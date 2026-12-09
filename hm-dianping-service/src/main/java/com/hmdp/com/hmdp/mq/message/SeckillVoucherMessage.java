package com.hmdp.com.hmdp.mq.message;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class SeckillVoucherMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 消息唯一 id（UUID），消费端幂等键 */
    private String messageId;

    /** 用户 id（Kafka 分区 key，同用户同分区串行） */
    private Long userId;

    private Long voucherId;
    private Long orderId;
    private Long traceId;

    /** Lua 返回的三个数量，回滚补偿要用 */
    private Integer beforeQty;
    private Integer changeQty;
    private Integer afterQty;

    /** 生产时间 epoch ms，消费端判断超时（>10s 丢弃） */
    private Long producerTime;

    /** 预留：自动发券 */
    private Boolean autoIssue;
}