-- 2026-12-19 订单超时兜底扫描所需索引
-- 对应任务：com.hmdp.task.OrderCancelCompensateTask
-- 查询：WHERE status = 1 AND create_time < ? [AND create_time >= ?] ORDER BY create_time ASC LIMIT n
-- 说明：ShardingSphere 广播到 2 库 * 2 表，需要在 4 张物理表上都建索引。
-- 实验环境（192.168.100.101）已于 2026-12-19 执行并 EXPLAIN 验证；生产上线前同样执行。

ALTER TABLE hmdp_0.tb_voucher_order_0 ADD INDEX idx_status_create_time (status, create_time);
ALTER TABLE hmdp_0.tb_voucher_order_1 ADD INDEX idx_status_create_time (status, create_time);
ALTER TABLE hmdp_1.tb_voucher_order_0 ADD INDEX idx_status_create_time (status, create_time);
ALTER TABLE hmdp_1.tb_voucher_order_1 ADD INDEX idx_status_create_time (status, create_time);
