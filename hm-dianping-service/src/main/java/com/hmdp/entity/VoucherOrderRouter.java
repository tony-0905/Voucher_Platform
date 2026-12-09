package com.hmdp.entity;


import cn.hutool.core.date.DateTime;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@Data
@TableName("tb_voucher_order_router")
public class VoucherOrderRouter implements Serializable {

    /*
     * 主键，雪花 id
     */
    private Long id;
    /*
     * 订单id
     */
    private Long orderId;
    /*
     * 用户id
     */
    private Long userId;
    /*
     * 代金券id
     */
    private Long voucherId;
    /*
     * 创建时间
     */
    private LocalDateTime createTime;
    /*
     * 更新时间
     */
    private LocalDateTime updateTime;

    /**
     * 对账状态：1 待处理；2 异常；3 不一致；4 一致
     */
    private Integer reconciliationStatus;

}
