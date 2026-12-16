# 老库 hmdp 全量迁移记录

> 日期：2026-12-09
> 源库：`hmdp`（单库原教程库）
> 目标库：`hmdp_0` / `hmdp_1`（2 库 4 表分片）
> 迁移方式：独立 JDBC 程序，按分片规则直接写物理库表
> 程序位置：`C:\Users\lenovo\AppData\Local\Temp\hmdptest\Migrate.java`

## 1. 迁移前备份

```text
C:\Users\lenovo\AppData\Local\Temp\hmdptest\backup-before-migration.sql
大小：293,302 字节
内容：hmdp + hmdp_0 + hmdp_1 三库结构和数据
命令：mysqldump --databases hmdp hmdp_0 hmdp_1 --single-transaction --result-file=...
```

回滚方式：

```powershell
mysql -h 192.168.100.101 -uroot < backup-before-migration.sql
```

## 2. 迁移规则

| 老表 | 目标 | 规则 |
|------|------|------|
| `tb_user` | `hmdp_{id%2}.tb_user_{id/2%2}` | id 重映射为雪花；手机号已存在则复用新 id |
| `tb_user_phone` | `hmdp_{abs(hash)%2}.tb_user_phone_{abs(hash)/2%2}` | `phone.hashCode()` 与 ShardingSphere INLINE 一致 |
| `tb_user_info` | `hmdp_{user_id%2}.tb_user_info_{user_id/2%2}` | 缺 info 的用户补 `level=1` |
| `tb_blog` | 广播表两份 | user_id 重映射，id 保留 |
| `tb_follow` | 广播表两份 | user_id、follow_user_id 都重映射 |
| `tb_voucher_order` | `hmdp_{user_id%2}.tb_voucher_order_{voucher_id%2}` | user_id 重映射，voucher_id 和订单 id 保留 |
| `tb_chat_message` | 广播表两份 | from_id、to_id 都重映射，id 保留 |
| `tb_voucher` / `tb_seckill_voucher` | 不迁 | 新库已有 1、10、11 |
| `tb_shop` / `tb_shop_type` | 不迁 | 已迁移的广播表 |
| `tb_sign` / `tb_blog_comments` | 不迁 | 老库 0 行 |

映射表建在老库：

```sql
CREATE TABLE hmdp.tb_user_id_map (
  old_id BIGINT PRIMARY KEY,
  new_id BIGINT NOT NULL UNIQUE,
  phone  VARCHAR(11) NOT NULL
);
```

## 3. 迁移结果

```text
MAP_LOADED=0
USERS inserted=1026 reused=3
BLOGS inserted=8 skipped=4
FOLLOWS inserted=17
ORDER_SKIP_NO_USER id=126017712013967361 user=999999
ORDER_SKIP_NO_USER id=126044349401137154 user=999998
ORDERS inserted=6 skipped=2
CHATS inserted=10 skipped=0
COMMIT_OK

VERIFY map=1029
VERIFY user=1030
VERIFY phone=1030
VERIFY info=1030
VERIFY blog_ds0=12 blog_ds1=12
VERIFY follow_ds0=17 follow_ds1=17
VERIFY order=7
VERIFY chat_ds0=10 chat_ds1=10
VERIFY blog_orphan=0
```

### 数字解释

```text
老库 tb_user 1029 行
其中 3 个手机号新库已存在（复用了新 id）：
  13686869696 -> 1987041610793484289
  13838411438 -> 1987042234935279617
  13456789001 -> 1987042505555968001
新增 1026 个用户，新库原有 4 个（含 13700000010），合计 1030

blog 老库 12 行：4 条 id 4-7 新库已存在，实际插入 8 条（id 23-30）
order 老库 8 行：2 条 user_id 999999/999998 在 tb_user 不存在，
                 属于历史脏数据，跳过；插入 6 条
                 新库另有 1 条原有测试订单，所以总数 7
follow 17 条、chat 10 条全部迁入，无跳过
```

### 抽样映射

```text
old_id              new_id                phone
1                   1987041610793484289   13686869696
2                   1987042234935279617   13838411438
4                   2130625914655084544   13456789011
1027                2130625974398750720   13123232365
1028                2130625974457470976   13663636352
1029                2130625974503608320   15265653210
1033                2130625974721712128   13900001234
1034                2130625974780432384   13900001236
2130283603135959040 2130625974834958336   13700000009
```

## 4. 迁移后修正

老库 `tb_user_info` 只有 1 行，`fans/followee` 全是 0，但 `tb_follow` 有 17 条关系。
按 `tb_follow` 重算 6 个有关系用户的计数：

```text
user_id               fans  followee
1987041610793484289   5     6
1987042234935279617   7     5
2130625914655084544   1     3
2130625974398750720   4     0
2130625974457470976   0     1
2130625974503608320   0     2
```

## 5. 迁移后验证

```text
1. 老用户登录 13686869696
   LOGIN success=True
   /user/me id=1987041610793484289

2. 新迁移用户登录 13663636352
   LOGIN success=True
   /user/me id=2130625974457470976

3. 聊天好友列表
   FRIENDS success=True count=2
   包含老 id 2、4 对应的新用户

4. 聊天历史
   /chat/history?friendId=1987042234935279617
   HISTORY success=True count=9
   老库 10 条中 1 条是用户 1<->4 的对话，不在 1<->2 会话内

5. 秒杀券创建（验证 Voucher/SeckillVoucher 修复）
   CREATE success=True newVoucherId=2130626283850305536
   tb_voucher_0           1 行
   tb_seckill_voucher_0   init_stock=5 stock=5 id=2130626284076797952
   Redis hmdp-seckill:stock:{id} = 5

6. updateShop GEO 同步（验证修复）
   GEO_BEFORE        120.14919072 / 30.31607744
   PUT 121.5/31.3
   GEO_AFTER_121     121.49999946 / 31.30000043
   PUT 恢复
   GEO_AFTER_RESTORE 120.14919072 / 30.31607744
```

测试产生的秒杀券已清理：`tb_voucher_0`、`tb_seckill_voucher_0`、Redis stock key 均为 0。

## 6. 数据一致性检查

```text
blog/follow/order/chat 的 user_id 在新库 user 中找不到的：0
tb_user 跨分片重复 phone：0
tb_user_phone 重复 phone：0
tb_user_id_map 与 tb_user_phone 映射不一致：0
```

广播表两库行数：

```text
blog 12/12，follow 17/17，chat 10/10
```

### 广播表 CHECKSUM 修正

初次校验发现 `tb_blog` 两库 CHECKSUM 不一致，原因是历史遗留的 id 4-7
两库 `liked` 和 `update_time` 不同（不是本次迁移造成）。以 `hmdp_0` 为准同步：

```sql
UPDATE hmdp_1.tb_blog b JOIN hmdp_0.tb_blog a ON a.id=b.id
SET b.liked=a.liked, b.comments=a.comments WHERE b.id IN (4,5,6,7);

UPDATE hmdp_1.tb_blog b JOIN hmdp_0.tb_blog a ON a.id=b.id
SET b.update_time=a.update_time WHERE b.id IN (4,5,6,7);
```

最终 CHECKSUM：

```text
hmdp_0.tb_blog          1570333428
hmdp_1.tb_blog          1570333428
hmdp_0.tb_follow        3594321452
hmdp_1.tb_follow        3594321452
hmdp_0.tb_chat_message  3195568194
hmdp_1.tb_chat_message  3195568194
hmdp_0.tb_shop           728545855
hmdp_1.tb_shop           728545855
```

注意：`update_time` 有 `ON UPDATE CURRENT_TIMESTAMP`，同步时必须最后显式赋值，
否则会被更新语句自动刷新成当前时间。

## 7. 已知遗留

```text
1. 2 条孤儿订单（user_id 999999/999998）未迁移，需要业务确认是否删除
2. 老库 tb_user 有 3 个用户昵称为空，迁移原样保留
3. tb_user_id_map 留在老库 hmdp，作为映射审计表
4. tb_chat_message 已按广播表补建并配置，历史 10 条已迁
5. 老库未删除，确认稳定后可单独清理
```
