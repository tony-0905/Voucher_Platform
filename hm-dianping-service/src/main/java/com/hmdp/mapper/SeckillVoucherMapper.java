package com.hmdp.mapper;

import com.hmdp.entity.SeckillVoucher;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

/**
 * <p>
 * 秒杀优惠券表，与优惠券是一对一关系 Mapper 接口
 * </p>
 *
 * @author 阿龙
 * @since 2026-12-19
 */
public interface SeckillVoucherMapper extends BaseMapper<SeckillVoucher> {

    @Update("UPDATE tb_seckill_voucher SET stock = stock + 1 WHERE voucher_id = #{voucherId} AND stock < init_stock")
    int rollbackStock(@Param("voucherId") Long voucherId);

    @Update("UPDATE tb_seckill_voucher SET init_stock = init_stock + #{delta}, stock = stock + #{delta} WHERE voucher_id = #{voucherId}")
    int addStock(@Param("voucherId") Long voucherId, @Param("delta") int delta);
}
