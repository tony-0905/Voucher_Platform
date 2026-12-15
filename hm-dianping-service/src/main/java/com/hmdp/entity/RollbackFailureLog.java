package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

@Data
@TableName("tb_rollback_failure_log")

@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)

public class RollbackFailureLog implements Serializable {
    @TableId(value = "id", type = IdType.INPUT)
    /*
     * ID
     */
    private Long id;
    /*
     * Voucher ID
     */
    private Long voucherId;
    /*
     * User ID
     */
    private Long userId;
    /*
     * Order ID
     */
    private Long orderId;
    /*
     * Trace ID
     */
    private Long traceId;
    /*
     * Detail
     */
    private String detail;
    /*
     * Result Code
     */
    private Integer resultCode;
    /*
     * Retry Attempts
     */
    private Integer retryAttempts;
    /*
     * Source
     */
    private String source;
    /*
     * Create Time
     */
    private LocalDateTime createTime;
    /*
     * Update Time
     */
    private LocalDateTime updateTime;


}
