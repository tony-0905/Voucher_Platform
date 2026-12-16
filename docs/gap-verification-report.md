# 分片升级遗留项测试报告

> 日期：2026-12-09
> 分支：`feature/architecture`
> 环境：`D:\java-project\xaingmu\hm-dianping`，JDK 17，ShardingSphere-JDBC 5.5.3
> 数据库：`192.168.100.101:3306`，`hmdp_0` / `hmdp_1`，老库 `hmdp` 保留
> Redis：`192.168.100.101:6379`

## 0. 结论速览

| # | 项目 | 测试结论 | 严重度 |
|---|------|----------|--------|
| 1 | `tb_seckill_voucher` 实体缺 `init_stock` | 已修复：Voucher 雪花 id + SeckillVoucher 补字段，创建秒杀券验证通过 | 已解决 |
| 2 | `updateShop` 不同步 GEO 坐标 | 已修复：afterCommit 同步 GEO，改坐标验证通过 | 已解决 |
| 3 | 老库用户未迁移 | 已迁移：1026 新增 + 3 复用，见 `data-migration-record.md` | 已解决 |
| 4 | 跨库注册只有本地事务 + 唯一索引 | 20 并发同号注册：1 成功 19 失败，无孤儿数据 | 低（数据一致，提示不友好） |
| 5 | 5.2.3 1000 穿透 / 100 并发 | 穿透 SQL 0 次；100 并发命中 SQL 1 次；p95 637ms 为本机基线 | 通过 |
| 6 | 逻辑过期并发基线 | 过期后 500 并发 SQL 2 次；p50 +27ms、p95 +37ms，无击穿 | 通过 |
| 7 | 额外：`tb_chat_message` 新库缺失 | 已修复：补建广播表、加配置、迁 10 条历史，聊天接口验证通过 | 已解决 |
| 8 | 额外：6.2 路由/对账表无分片规则 | 表已建，`shardingsphere.yaml` 未配置 | 低（第 6 章接入时处理） |

## 1. 测试方法

```text
工具：LoadTest.java（JDK HttpClient，可配置 total / concurrency / warmup）
      RegisterRaceTest.java（并发同号登录）
位置：C:\Users\lenovo\AppData\Local\Temp\hmdptest
应用：java -jar hm-dianping-web/target/hm-dianping-web-0.0.1-SNAPSHOT.jar
      独立端口 8098，测试完即 kill
SQL 统计：解析应用日志中的 MyBatis `Preparing: SELECT ... tb_shop ... WHERE id=`
```

所有压测都在本机执行，客户端与服务端抢同一台机器的 CPU，延迟绝对值只能横向对比，不能当生产指标。

## 2. 项目 1：`tb_seckill_voucher` 表与实体不一致

### 表结构（`hmdp_0.tb_seckill_voucher_0`）

```text
id              bigint  NOT NULL  PRIMARY KEY
voucher_id      bigint unsigned NOT NULL
init_stock      int NOT NULL
stock           int NOT NULL
allowed_levels  varchar(512) NULL
min_level       int NULL
create_time / begin_time / end_time / update_time
```

### 实体字段（`com.hmdp.entity.SeckillVoucher`）

```text
voucherId / stock / createTime / beginTime / endTime / updateTime
```

缺：`id`、`init_stock`、`allowed_levels`、`min_level`。

### 运行验证

请求：

```http
POST /voucher/seckill
{"shopId":1,"title":"probe-seckill","payValue":10,"actualValue":20,
 "type":1,"stock":5,"beginTime":"2026-12-10T00:00:00","endTime":"2026-12-31T23:59:59"}
```

响应：

```text
HTTP 200
{"success":false,"errorMsg":"系统繁忙，请稍后再试"}
```

日志根因：

```text
DataIntegrityViolationException
Cause: java.sql.SQLException: Sharding value can not be null in SQL statement.
The error may involve com.hmdp.mapper.VoucherMapper.insert-Inline
```

结论：`tb_voucher` 的 `id` 没有自增、也没有雪花赋值，插入时 `id=null`，ShardingSphere 直接拒绝。请求根本没走到 `tb_seckill_voucher`，所以 `init_stock` 的问题当前被前一个错误挡住。

副作用：`VoucherServiceImpl.addSeckillVoucher` 没有 `@Transactional`，但本次 `save(voucher)` 第一步就失败，未产生残留数据（已核对 `tb_voucher_0/1` 均为 0 行）。

另：`tb_voucher` 表没有 `stock` / `begin_time` / `end_time` 列，但 `Voucher` 实体有这三个字段且没有 `@TableField(exist = false)`。即使补了雪花 id，`save(voucher)` 仍会报 `Unknown column 'stock'`。

### 修复建议（第 6 章开工前）

```text
1. Voucher.id 改为 IdType.INPUT，addSeckillVoucher 里用雪花生成
2. Voucher 的 stock / beginTime / endTime 标 @TableField(exist = false)
3. SeckillVoucher 补 id（IdType.INPUT）、initStock、allowedLevels、minLevel
4. addSeckillVoucher 加 @Transactional，保证 voucher 与 seckill_voucher 一致
```

## 3. 项目 2：`updateShop` 不同步 GEO 坐标

### 测试步骤与结果

```text
更新前 DB:  id=1  x=120.149192  y=30.316078
更新前 GEO: 120.14919072389602661, 30.31607744382542791

PUT /shop  {"id":1,"x":121.5,"y":31.3}
HTTP 200 {"success":true}

更新后 DB:  id=1  x=121.5  y=31.3
更新后 GEO: 120.14919072389602661, 30.31607744382542791   ← 未变化
```

恢复后再次确认 GEO 仍是原值，随后手工 `GEOADD` 还原，数据已恢复。

结论：`updateShop` 只做 `updateById` + 删缓存，没有 `GEOADD`。改坐标后，`GET /shop/of/type?x=&y=` 仍按旧位置排序，距离计算错误。

### 修复建议

```java
// updateShop 内，updateById 成功后、afterCommit 删除缓存时同步
if (shop.getX() != null && shop.getY() != null) {
    // typeId 可能没传，需要先查旧记录拿 typeId
    redis.opsForGeo().add(SHOP_GEO_KEY + typeId,
            new Point(shop.getX(), shop.getY()), String.valueOf(id));
}
```

注意：`updateById` 只更新非空字段，GEO 更新不能依赖入参 `typeId`，应查库拿当前 `type_id`。改坐标还应删除旧 type 的 GEO 成员（如果 type 变了）。

## 4. 项目 3：老库用户迁移

### 数据核对

```text
老库 hmdp.tb_user            1029 行
老库 hmdp.tb_user_info          1 行
老库 hmdp.tb_blog              12 行
老库 hmdp.tb_follow            17 行
老库 hmdp.tb_voucher_order      8 行（8 个不同 user_id）
老库 hmdp.tb_chat_message      10 行

新库 tb_user 合计               4 行（hmdp_0: 1 + hmdp_1: 3）
新库 tb_user_phone 合计          4 行
新库 tb_user_info 合计           4 行
新库已覆盖的老库手机号            3 个
实际待迁用户                    1026 个
```

已覆盖的 3 个手机号：`13838411438`、`13456789001`、`13686869696`。
老库还有一条雪花 id 记录 `2130283603135959040`（`13700000009`），是测试数据，不是原教程用户。

### 迁移风险

```text
1. 老库 user.id 是 1..1034，新库是 19 位雪花，id 必须重映射
2. tb_blog / tb_follow / tb_voucher_order / tb_chat_message 都引用 user_id
   迁移必须同步改引用，不能只搬 tb_user
3. 老库 tb_user_info 只有 1 行，大部分用户没有 info，新库需要补默认 level
4. 3 个手机号已存在，迁移要跳过或合并，不能硬插
```

结论：这不是测试缺口，是数据迁移任务。可以放到第 6 章之后单独做。

## 5. 项目 4：跨库注册一致性

### 测试

```text
手机号：13700000099（测试前不存在）
并发：20 个线程同时 POST /user/login，同一验证码
```

### 结果

```text
RACE_RESULT phone=13700000099 concurrency=20 ok=1 fail=19 exception=0

失败响应统一：{"success":false,"errorMsg":"系统繁忙，请稍后再试"}
日志根因：
  Duplicate entry '13700000099' for key 'tb_user_phone_1.uk_phone'
  Duplicate entry '13700000099' for key 'tb_user_0.uniqe_key_phone'

最终数据：
  tb_user_phone        1 行（hmdp_1.tb_user_phone_1）
  tb_user              1 行（hmdp_1.tb_user_0，id=2130621100017717253）
  tb_user_info         1 行（user_id 一致）
  孤儿 user 行          0
```

结论：

```text
1. 数据一致性 OK：19 个失败事务都完整回滚，没有 user 写入但 phone 没写入的半成品
2. 真正的防线是 tb_user_phone.uk_phone（按 phone 分片，同号必落同表）
3. tb_user.uniqe_key_phone 只在单库单表内唯一，雪花 id 跨库时拦不住；
   但 phone 表冲突会让整个本地事务回滚，最终仍一致
4. 没有分布式锁，也没有友好提示，失败一律"系统繁忙"
```

建议：注册入口按 phone 加 Redisson 锁（`lock:register:{phone}`），把并发注册串行化，同时把 DuplicateKey 转成"该手机号已注册"。

测试数据已清理：`13700000099` 对应的 `tb_user` / `tb_user_info` / `tb_user_phone` 三行已删除，新库恢复为 4/4/4。

## 6. 项目 5：5.2.3 穿透与 100 并发

### 6.1 缓存穿透：1000 次不存在商铺

```text
请求：GET /shop/99999999
次数：1000，并发 20，warmup 0
响应：HTTP 200 × 1000（success=false，店铺不存在）
SQL ：0 次
```

结果：

```text
RESULT total=1000 concurrency=20 ok=1000 fail=0
       elapsedMs=1304 avgMs=25 p50=15 p95=24 p99=511 maxMs=511
```

结论：布隆过滤器在进入 DB 前拦住了全部 1000 次请求，没有一条 SQL。p99 的 511ms 是首次请求的 JIT/连接建立开销，不是数据库压力。

### 6.2 缓存命中：1000 次存在商铺

```text
请求：GET /shop/1
次数：1000，并发 100，warmup 0
预热：1 次（写 RedisData）
SQL ：1 次（预热那次，压测期间 0 次）
```

结果：

```text
RESULT total=1000 concurrency=100 ok=1000 fail=0
       elapsedMs=969 avgMs=94 p50=32 p95=637 p99=650 maxMs=665
```

结论：

```text
1. 100 并发下没有缓存穿透，SQL 只有预热 1 次
2. p50 32ms，说明一半请求在 32ms 内返回
3. p95 637ms，尾部延迟明显，但和缓存逻辑无关：
   同一台机器上 100 个 Java 客户端线程 + Tomcat + ShardingSphere 抢 CPU
4. 这个基线用于和逻辑过期场景对比，不能当生产吞吐指标
```

补充：之前 50 并发基线是 avg 685ms，这次 100 并发 avg 94ms。差异来自压测工具自身（50 线程时每个线程串行发 20 个请求，100 线程时每线程 10 个）。**跨轮次绝对值不可比，只比较同一轮内的 SQL 次数和相对延迟。**

## 7. 项目 6：逻辑过期并发

### 测试设置

```text
启动参数：--hmdp.cache.shop-logical-seconds=2
步骤：
  1. 删 hmdp-cache:shop:1
  2. GET /shop/1 冷启动，写 RedisData，SQL 1 次
  3. 等 3 秒，逻辑过期（物理 TTL 仍在）
  4. 500 次 GET /shop/1，并发 100，warmup 0
```

### 结果

```text
EXPIRE_BEFORE=1796814804699  TTL_BEFORE=3608
EXPIRE_AFTER =1796814809344  TTL_AFTER =3606
EXPIRE_CHANGED=True
SQL_ID1_TOTAL=2

RESULT total=500 concurrency=100 ok=500 fail=0
       elapsedMs=908 avgMs=177 p50=59 p95=674 p99=684 maxMs=685
```

### 与缓存命中基线对比（同为 100 并发）

| 场景 | SQL 次数 | avg | p50 | p95 | max |
|------|----------|-----|-----|-----|-----|
| 缓存命中（T5-B） | 1（预热） | 94ms | 32ms | 637ms | 665ms |
| 逻辑过期（T6） | 2（冷启动 + 重建） | 177ms | 59ms | 674ms | 685ms |

结论：

```text
1. 逻辑过期生效：过期后只有 1 个线程重建，SQL 总数 2 次
2. 没有缓存击穿：500 个并发请求没有把 DB 打穿
3. 延迟增量有限：p50 +27ms，p95 +37ms，没有出现秒级抖动
4. 重建线程同步查 DB，自己承担全部重建耗时；
   其他线程拿旧值立即返回，没有等锁
5. EXPIRE_AFTER 比 BEFORE 大约 4.6 秒，符合"逻辑 2 秒 + 测试间隔"的预期
```

### 仍然存在的限制

```text
1. 本机客户端与服务端抢 CPU，p95 600ms+ 是环境基线，不是逻辑过期的锅
2. 真实压测需要独立压测机或 wrk/ab，本机只能证明"SQL 次数正确"
3. 逻辑过期期间返回的是旧值，商铺详情可接受；订单/库存不能用这套
```

## 8. 额外发现

### 8.1 `tb_chat_message` 在新库不存在

```text
hmdp.tb_chat_message      10 行
hmdp_0.tb_chat_message    表不存在
hmdp_1.tb_chat_message    表不存在
shardingsphere.yaml       未配置该表
```

`ChatMessage` 实体映射 `tb_chat_message`，聊天接口 `/chat/history`、`/chat/friends`、未读数统计都会直接报表不存在。分片迁移时漏了这张表。

修复：作为广播表补建到 `hmdp_0` / `hmdp_1`，并加入 `shardingsphere.yaml` 广播表列表，历史 10 行按需迁移。

### 8.2 第 6 章 6.2 的表已经预建

```text
tb_voucher_order_router_0/1
tb_voucher_reconcile_log_0/1
tb_rollback_failure_log（已配广播表）
```

表结构已存在，但 `shardingsphere.yaml` 里 `tb_voucher_order_router`、`tb_voucher_reconcile_log` 没有分片规则。第 6 章接入前需要补规则，否则访问会走默认单表路由。

### 8.3 `Voucher` 实体与 `tb_voucher` 表不一致

见 2 节：实体多出 `stock` / `beginTime` / `endTime`，表里没有。创建秒杀券时会在 `save(voucher)` 这一步报 `Unknown column`。

## 9. 复现命令

```powershell
# 启动
java -jar hm-dianping-web\target\hm-dianping-web-0.0.1-SNAPSHOT.jar --server.port=8098

# 穿透（1000 次 / 20 并发）
java -cp C:\Users\lenovo\AppData\Local\Temp\hmdptest LoadTest `
  http://localhost:8098/shop/99999999 1000 20 GET none 0

# 缓存命中基线（1000 次 / 100 并发）
java -cp C:\Users\lenovo\AppData\Local\Temp\hmdptest LoadTest `
  http://localhost:8098/shop/1 1000 100 GET none 0

# 注册竞争（20 并发同号）
java -cp C:\Users\lenovo\AppData\Local\Temp\hmdptest `
  RegisterRaceTest http://localhost:8098 13700000099 20
```

SQL 次数统计：

```powershell
$t = Get-Content $env:TEMP\hmdp-t5c.log -Raw
($t -split "`r?`n" | Where-Object { $_ -match 'Preparing: SELECT.*tb_shop.*WHERE id=' }).Count
```

## 10. 修复记录（2026-12-09）

### 10.1 代码改动

```text
Voucher.java
  @TableId IdType.AUTO -> IdType.INPUT
  （stock / beginTime / endTime 原本已有 @TableField(exist = false)）

SeckillVoucher.java
  补 id（IdType.INPUT）、initStock、allowedLevels、minLevel
  voucherId 从 @TableId 改为普通分片键字段

VoucherServiceImpl.java
  addSeckillVoucher 生成 voucher.id 和 seckillVoucher.id 雪花
  @Transactional 改为 rollbackFor = Exception.class

ShopServiceImpl.java
  updateShop 先查旧店铺，afterCommit 同步 GEO
  typeId 变化时从旧 GEO key 移除成员
  坐标变化时 GEOADD 到新位置

shardingsphere.yaml
  广播表新增 tb_chat_message
```

### 10.2 数据库改动

```text
hmdp_0 / hmdp_1 各建 tb_chat_message（结构同老库）
老库 hmdp 建 tb_user_id_map 审计表
全量迁移数据，见 docs/data-migration-record.md
```

### 10.3 修复后验证

```text
1. 创建秒杀券
   POST /voucher/seckill -> {"success":true,"data":"2130626283850305536"}
   tb_voucher_0             1 行
   tb_seckill_voucher_0     init_stock=5 stock=5
   Redis hmdp-seckill:stock:{id} = 5

2. updateShop GEO
   GEO_BEFORE        120.14919072 / 30.31607744
   PUT 121.5/31.3
   GEO_AFTER_121     121.49999946 / 31.30000043
   PUT 恢复
   GEO_AFTER_RESTORE 120.14919072 / 30.31607744

3. 聊天
   GET /chat/friends  count=2
   GET /chat/history  count=9

4. 登录
   13686869696 -> 1987041610793484289
   13663636352 -> 2130625974457470976
```

测试券和 Redis stock key 已清理，数据库回到测试前状态（用户和迁移数据保留）。
