package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@Data
@TableName("tb_voucher_reconcile_log")
public class VoucherReconcileLog implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 主键，雪花 id
     */
    @TableId(value = "id", type = IdType.INPUT)
    private Long id;

    /**
     * 订单id
     */
    private Long orderId;

    /**
     * 用户id
     */
    private Long userId;

    /**
     * 代金券id
     */
    private Long voucherId;

    /**
     * Kafka 消息 id，排查重复消费用
     */
    private String messageId;

    /**
     * 说明，如 "order created" / "send failed"
     */
    private String detail;

    /**
     * 变更前库存
     */
    private Integer beforeQty;

    /**
     * 变更数量
     */
    private Integer changeQty;

    /**
     * 变更后库存
     */
    private Integer afterQty;

    /**
     * 追踪 id，和 Redis seckill:trace:log:{voucherId} 的 hash field 对得上
     */
    private Long traceId;

    /**
     * 流水类型：-1 扣减；1 恢复（对应 LogType 枚举）
     */
    private Integer logType;

    /**
     * 业务类型：1 成功；2 超时；3 失败；4 取消（对应 BusinessType）
     */
    private Integer businessType;

    /**
     * 对账状态：1 待处理；2 异常；3 不一致；4 一致（对应 ReconciliationStatus）
     */
    private Integer reconciliationStatus;

    /**
     * 创建时间
     */
    private LocalDateTime createTime;

    /**
     * 更新时间
     */
    private LocalDateTime updateTime;
}
