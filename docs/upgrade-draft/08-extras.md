# 8. 订阅 / 延迟 / 对账 / 聊天

> 前置：第 4 章（Redis、Redisson、雪花 ID）、第 6 章（券、秒杀、订单）、第 7 章（Kafka）已经完成。
>
> 本章仍然遵守三条硬约束：包名保持 `com.hmdp`；只写后端；不把 `hmdp-plus` 的模块和代码整块复制过来。
>
> 路径约定：下面写 `hm-dianping-service/...`、`hm-dianping-web/...` 时，指的是第 3 章拆出来的模块；如果你还在阶段 1 的单模块，把同样的包放进 `src/main/java/com/hmdp/` 即可。

## 8.0 本章新增文件、表和实施顺序

**你的文件**

- `src/main/java/com/hmdp/entity/SeckillVoucher.java`、`VoucherOrder.java`、`UserInfo.java`
- `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`、`VoucherOrderServiceImpl.java`
- `src/main/java/com/hmdp/controller/VoucherController.java`、`VoucherOrderController.java`
- `src/main/resources/seckill.lua`
- 新增：`com.hmdp.common.enums.SubscribeStatus`、`LogType`、`BusinessType`、`ReconciliationStatus`
- 新增：`VoucherOrderRouter`、`VoucherReconcileLog`、`RollbackFailureLog` 三套 entity/mapper/service
- 新增：`com.hmdp.framework.delay` 下的延迟队列封装
- 新增：`com.hmdp.service.delay.ConsumerDelayedVoucherReminder`、`DelayedVoucherReminderMessage`
- 新增：`com.hmdp.service.reconcile.ReconciliationTaskService` 及其实现和定时任务
- 聊天：`ChatController`、`ChatWsController`、`ws/*`、`config/WebsocketConfig.java`

**现在**

- 只有 `tb_voucher`、`tb_seckill_voucher`、`tb_voucher_order`，没有订阅、延迟提醒、Top 买家、订单路由、对账日志。
- 秒杀链路的 Redis 只有 `seckill:stock:` 和 `seckill:order:`，`seckill.lua` 只做库存、去重、XADD。
- `UserInfo.level` 是 `Boolean`，语义上只能表示“是不是会员”，不能表示 0~9 级。
- 聊天已经是 STOMP，但整块代码还在单模块里，`javax.annotation`、`javax.websocket` 需要 Jakarta 化；`ChatMessageServiceImpl` 直接 import 了 `com.hmdp.ws.ChatException`，拆模块后会形成 service → web 的反向依赖。

**改成**

按下面的顺序做，每做完一组先编译：

1. 枚举和三张表（8.4.1）：`VoucherOrderRouter`、`VoucherReconcileLog`、`RollbackFailureLog`，以及 `tb_voucher_order.reconciliation_status`。
2. Lua 与订单路由（8.4.2、8.4.3）：先让秒杀写 trace log、订单写 router，再谈对账。
3. 对账任务（8.4.4）：先手动执行，再加 `@Scheduled`。
4. 订阅与自动发券（8.1）：依赖 2、3 的 trace log 和路由。
5. 等级与 Top 买家（8.3）：依赖订单成功后的统计。
6. 延迟队列（8.2）：最后接入，因为它只影响提醒，不影响下单主链路。
7. 聊天适配（8.5）：放在所有后端改造之后，单独验证。

**为什么**

- 对账的三张表是后面所有能力的“事实来源”：订阅自动发券、取消回流、Top 买家统计都要能追溯。
- 先把“扣减 → 消息 → 落库 → 对账”闭环跑通，再加订阅和提醒，否则出了问题分不清是秒杀还是提醒。
- 聊天是现成功能，最后动它，回归范围最小。

**参考 plus**

- `hmdp-common/src/main/java/org/javaup/enums/SubscribeStatus.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherOrderRouter.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherReconcileLog.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/RollbackFailureLog.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/ReconciliationTaskServiceImpl.java`

**验证**

```bash
mvn -q -DskipTests compile
```

数据库迁移后：

```sql
desc tb_voucher_order;
desc tb_voucher_reconcile_log;
desc tb_voucher_order_router;
desc tb_rollback_failure_log;
show columns from tb_seckill_voucher like '%level%';
```

## 8.1 订阅与到券提醒

### 8.1.1 订阅的三套 Redis 结构与状态

**你的文件**

- `src/main/java/com/hmdp/utils/RedisConstants.java`（或新建 `com.hmdp.common.constant.SeckillRedisKeys`）
- 新增 `com.hmdp.common.enums.SubscribeStatus`
- `src/main/java/com/hmdp/entity/SeckillVoucher.java`
- `src/main/resources/seckill.lua`

**现在**

- 秒杀只认两个 key：`seckill:stock:{voucherId}` 和 `seckill:order:{voucherId}`。
- 没有“用户想买但没抢到，等回流”的概念；库存增加或取消订单后，库存不会自动分配给等待的人。
- `seckill:order:` 这个 key 名和 plus 的 `seckill:user:` 不一致，升级时必须二选一，不能两套并存。

**改成**

统一使用下面 4 组 key。`{voucherId}` 保留大括号，确保 Redis Cluster 下同一张券的 key 在同一个槽位，Lua 才能一次操作多个 key。

> 下面的 key 都是相对名；如果第 4 章的 `RedisKeyBuild` 加了环境前缀（例如 `hmdp-`），实际 key 前面会多一段，`redis-cli` 和 Lua 都要用最终 key。不要一半按相对名、一半按带前缀名排查。

| key | 类型 | member / field | value / score | TTL | 用途 |
|---|---|---|---|---|---|
| `seckill:subscribe:user:{voucherId}` | SET | `userId` | 无 | 到券结束 | 订阅用户集合，负责幂等 |
| `seckill:subscribe:zset:{voucherId}` | ZSET | `userId` | 订阅时间戳（毫秒） | 到券结束 | 先到先得队列 |
| `seckill:subscribe:status:{voucherId}` | HASH | `userId` | `0/1/2` | 到券结束 + 1 天 | 前端查询订阅状态 |
| `seckill:user:{voucherId}` | SET | `userId` | 无 | 到券结束 + 1 天 | 已购集合，Lua 用它做一人一单 |

状态枚举：

```java
public enum SubscribeStatus {
    UNSUBSCRIBED(0, "已取消订阅或未订阅"),
    SUBSCRIBED(1, "已订阅，在等待队列中"),
    SUCCESS(2, "自动发券成功，已创建订单");
    // code / msg / getRc / getMsg 省略
}
```

关键约定：

- `SUCCESS` 只能由“订单创建成功”或“已购集合命中”写入，任何取消订阅都不能把 `SUCCESS` 降级成 `SUBSCRIBED`。
- `SECKILL_USER_TAG_KEY` 从 `seckill:order:` 改名为 `seckill:user:` 后，Lua、取消、对账、测试脚本必须同步改。上线窗口先保留旧 key 以支持回滚；新版本稳定后再定向清理旧 `seckill:order:*`，避免两套已购集合长期并存。
- 库存 key 也从 `seckill:stock:{voucherId}` 统一带 HashTag；当前项目 `seckill.lua` 是自己拼 key，升级后改成由 Java 传 `KEYS`，不要再在 Lua 里拼。
- `seckill:user:{voucherId}` 和 trace log 的 TTL 要在 `loadVoucherStock`/Lua 里显式设置。plus 只给 trace 设了 TTL，已购集合可能长期残留；升级时不要照抄这一点。
- TTL 取“当前时间到 `endTime` 的秒数”，最小 1 秒；状态 Hash 建议多留 1 天，方便结束后还能查到“自动发券成功”。
- trace log 的 TTL 另算，见 8.4.2，通常也是“到结束 + 1 天”。

**为什么**

- SET 做幂等：重复点订阅不会产生第二条队列记录。
- ZSET 用订阅时间做 score，库存回流时能按“谁先订阅”顺序发券，而不是随机抢。
- HASH 做状态查询，避免每次都去判断“已购集合 + 订阅集合”两个 key。
- 大括号 HashTag 是 Redis Cluster 下 Lua 多 key 的前提，不是装饰。

**参考 plus**

- `hmdp-redis-tool-framework/hmdp-redis-framework/src/main/java/org/javaup/core/RedisKeyManage.java` 第 62~74 行。
- `hmdp-common/src/main/java/org/javaup/enums/SubscribeStatus.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 252~418 行。

**验证**

```bash
redis-cli SISMEMBER "seckill:subscribe:user:{1}" 1001
redis-cli ZSCORE "seckill:subscribe:zset:{1}" 1001
redis-cli HGETALL "seckill:subscribe:status:{1}"
redis-cli TTL "seckill:subscribe:zset:{1}"
```

### 8.1.2 订阅、取消订阅、状态查询接口

**你的文件**

- `src/main/java/com/hmdp/controller/VoucherController.java`
- `src/main/java/com/hmdp/service/IVoucherService.java`
- `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`
- 新增 DTO：`VoucherSubscribeDto`、`VoucherSubscribeBatchDto`、`GetSubscribeStatusVo`

**现在**

- `VoucherController` 只有 `queryVoucherOfShop` 和 `addSeckillVoucher`。
- 没有订阅接口，也没有“这张券我有没有订阅/有没有买到”的查询。

**改成**

新增 4 个接口，保持 `/voucher` 前缀：

| 方法 | 路径 | 请求体 | 返回 |
|---|---|---|---|
| POST | `/voucher/subscribe` | `{"voucherId":1}` | `Result<Void>` |
| POST | `/voucher/unsubscribe` | `{"voucherId":1}` | `Result<Void>` |
| POST | `/voucher/get/subscribe/status` | `{"voucherId":1}` | `Result<Integer>` |
| POST | `/voucher/get/subscribe/status/batch` | `{"voucherIdList":[1,2]}` | `Result<List<GetSubscribeStatusVo>>` |

`subscribe` 的核心逻辑：

```java
Long userId = UserHolder.getUser().getId();
String uid = String.valueOf(userId);

// key 统一定义，避免 Lua/Java 各拼一套
RedisKeyBuild purchasedKey = create(SECKILL_USER_TAG_KEY, voucherId);
RedisKeyBuild subscribeUserKey = create(SECKILL_SUBSCRIBE_USER_TAG_KEY, voucherId);
RedisKeyBuild subscribeZsetKey = create(SECKILL_SUBSCRIBE_ZSET_TAG_KEY, voucherId);
RedisKeyBuild statusKey = create(SECKILL_SUBSCRIBE_STATUS_TAG_KEY, voucherId);

// 1. 券必须存在，且未结束
SeckillVoucherFullModel v = seckillVoucherService.queryByVoucherId(voucherId);
if (v == null || v.getEndTime() == null || v.getEndTime().isBefore(LocalDateTime.now())) {
    throw new HmdpFrameException("优惠券不存在或已结束");
}

// 2. TTL 到券结束，最小 1 秒；状态多留 1 天，方便结束后查询
long ttl = Math.max(Duration.between(LocalDateTime.now(), v.getEndTime()).getSeconds(), 1);
long statusTtl = ttl + Duration.ofDays(1).getSeconds();

// 3. 已购直接标 SUCCESS，不再入队
if (Boolean.TRUE.equals(redisCache.isMemberForSet(purchasedKey, uid))) {
    redisCache.putHash(statusKey, uid, SubscribeStatus.SUCCESS.getCode(), statusTtl, TimeUnit.SECONDS);
    return;
}

// 4. SET 负责幂等；只有第一次加入才写 ZSET 的 score
Long added = redisCache.addForSet(subscribeUserKey, uid);
redisCache.expire(subscribeUserKey, ttl, TimeUnit.SECONDS);
if (added != null && added > 0) {
    redisCache.addForSortedSet(subscribeZsetKey, uid, (double) System.currentTimeMillis(), ttl, TimeUnit.SECONDS);
} else {
    redisCache.expire(subscribeZsetKey, ttl, TimeUnit.SECONDS);
}

// 5. 不允许 SUCCESS 降级
Integer prev = redisCache.getForHash(statusKey, uid, Integer.class);
if (!SubscribeStatus.SUCCESS.getCode().equals(prev)) {
    redisCache.putHash(statusKey, uid, SubscribeStatus.SUBSCRIBED.getCode(), statusTtl, TimeUnit.SECONDS);
}
```

> 并发提示：上面是 SET/ZSET/HASH 三个 key 的顺序写。要严格原子，给 `subscribe` 加 `@ServiceLock`（key 用 `voucherId`）或把这段写成 Lua；不要既不锁也不原子，然后指望 Redis 单线程“看起来没问题”。
>
> 自愈提示：如果 `SADD` 返回 0（SET 里已有）但 `ZSCORE` 为空（ZSET 丢失/过期），要补一次 `ZADD`，否则用户永远在集合里但排不到队。plus 这段没有处理这个半写状态。

`unsubscribe` 的逻辑：

1. `SREM` 订阅 SET；
2. `ZREM` 订阅 ZSET；
3. 如果 `SISMEMBER seckill:user:{voucherId}` 为真，状态维持 `SUCCESS`；否则写 `UNSUBSCRIBED`；
4. 重新设置状态 Hash 的 TTL。

`getSubscribeStatus` 的顺序必须是：

1. `HGET` 状态，有就直接返回；
2. 没有状态时查已购集合，命中补 `SUCCESS`；
3. 再查订阅 SET，命中返回 `SUBSCRIBED`；
4. 都没有返回 `UNSUBSCRIBED`。

批量接口不要循环 100 次单查；用 `HMGET` 一次拿多个 field，再对缺失的逐个用集合补判。

**为什么**

- 订阅状态是“读多写少”，Hash 放状态最合适。
- 已购集合是最终事实：即使状态 Hash 丢了，也能从 `seckill:user:` 恢复成 `SUCCESS`。
- 取消订阅不是删除订单，所以不能把已购用户降级。
- 批量接口是列表页用的，N 次 Redis 往返会把页面拖慢。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/controller/VoucherController.java` 第 79~98 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 252~418 行。
- `hmdp-parameter/src/main/java/org/javaup/dto/VoucherSubscribeDto.java`
- `hmdp-parameter/src/main/java/org/javaup/vo/GetSubscribeStatusVo.java`

**验证**

```bash
# 登录拿 token 后
curl -X POST "http://localhost:8081/voucher/subscribe" \
  -H "authorization: $TOKEN" -H "Content-Type: application/json" \
  -d '{"voucherId":1}'

curl -X POST "http://localhost:8081/voucher/get/subscribe/status" \
  -H "authorization: $TOKEN" -H "Content-Type: application/json" \
  -d '{"voucherId":1}'
```

断言：

- 连续订阅两次，`SCARD` 不变、`ZCARD` 不变；
- 已购用户订阅返回 `2`；
- 取消订阅后状态是 `0`，已购用户仍是 `2`；
- 批量接口返回顺序和请求顺序一致。

### 8.1.3 库存回流时自动发券

**你的文件**

- `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`（改库存）
- `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（取消订单、自动发券）
- `src/main/java/com/hmdp/entity/SeckillVoucher.java`
- 新增 `SeckillVoucherFullModel`（券 + 秒杀信息 + shopId，或复用现有查询结果）

**现在**

- 没有“增加库存”接口，也没有取消订单接口。
- 就算手动把 Redis 库存加回去，也没有人知道该把资格给谁。
- 当前 `VoucherOrderServiceImpl` 只有 Redis Stream 下单，没有 `autoIssue` 概念。

**改成**

先给 `tb_seckill_voucher` 补三列：

```sql
ALTER TABLE tb_seckill_voucher
  ADD COLUMN init_stock INT NULL COMMENT '初始库存' AFTER stock,
  ADD COLUMN allowed_levels VARCHAR(512) NULL COMMENT '允许的会员等级，逗号分隔' AFTER end_time,
  ADD COLUMN min_level INT NULL COMMENT '最低会员等级' AFTER allowed_levels;
```

触发自动发券的两个入口：

1. **增加库存**：`updateSeckillVoucherStock` 把 `init_stock` 和 `stock` 一起加，Redis 库存同步加，然后异步调用 `autoIssueVoucherToEarliestSubscriber(voucherId, null)`。
2. **取消订单**：订单状态改 `CANCEL`、DB 库存 +1、写 RESTORE 对账日志、回滚 Redis、删除该用户订阅状态，然后异步调用 `autoIssueVoucherToEarliestSubscriber(voucherId, canceledUserId)`，把刚空出来的资格给队列里的下一个人。

自动发券算法：

```java
// 1. 券必须存在、未结束
SeckillVoucherFullModel v = seckillVoucherService.queryByVoucherId(voucherId);
if (v == null || v.getEndTime() == null || v.getEndTime().isBefore(now)) return false;

// 2. 确保 Redis 库存已加载（key 不存在时从 DB 重建）
seckillVoucherService.loadVoucherStock(voucherId);

// 3. 从 ZSET 按 score 从小到大取候选人
long offset = 0;
while (offset < MAX_SCAN) {
    String candidate = zrangeByScore(zsetKey, "-inf", "+inf", offset, 1);
    if (candidate == null) return false;
    offset++;
    if (candidate.equals(excludeUserId)) continue;
    if (sismember(purchasedSetKey, candidate)) continue;
    if (!levelAllowed(v, candidate)) continue;

    // 4. 复用秒杀 Lua：扣库存 + 写已购 + 写 trace log
    SeckillVoucherDomain d = seckillVoucherOperate.execute(keys, argsFor(candidate));
    if (d.code == STOCK_EMPTY) return false;
    if (d.code == DUPLICATE) continue;

    // 5. 发 Kafka，autoIssue=true
    producer.send(..., new SeckillVoucherMessage(..., autoIssue = true));
    return true;
}
return false;
```

必须加锁：

```java
@ServiceLock(lockType = LockType.Write, name = "AUTO_ISSUE_VOUCHER", keys = {"#voucherId"})
public boolean autoIssueVoucherToEarliestSubscriber(Long voucherId, Long excludeUserId) { ... }
```

> 注意：在 `VoucherOrderServiceImpl.cancel` 里如果直接 `this.autoIssue...`，Spring AOP 不生效，锁是假的。要么注入自己的代理，要么把自动发券拆到独立 Bean（推荐），保证调用经过代理。

原因：增加库存和取消订单可能同时发生；两个线程都取到同一个候选人时，Lua 的 `SISMEMBER` 会让其中一个失败，但失败方如果不继续扫下一个，就会白白丢掉一次发券机会。

消费者成功后的清理：

- 从 `seckill:subscribe:zset:{voucherId}` 删除该用户；
- 把 `seckill:subscribe:status:{voucherId}` 的该用户改成 `SUCCESS`（plus 只删了 ZSET，状态会停在 1，这是要修的坑）；
- 增加 Top 买家分数（见 8.3.2）；
- 如果是 `autoIssue=true`，发自动发券通知（见 8.1.4）。

边界：

- 队列空、库存为 0、券已结束：直接返回 `false`，不报错。
- 候选人等级不够：跳过，**不要**把他从队列删除；以后升级了还可能符合。
- 扫描上限 `MAX_SCAN`（例如 200）防止队列里全是已购用户时无限循环。
- 自动发券失败不能影响取消订单的主流程；用 `try/catch` 包住，记日志，靠对账任务补。

**为什么**

- 订阅的本质是“排队等回流”，只有在库存增加/取消时才需要发券，平时不消耗资源。
- ZSET 按时间排序，保证先订阅的人先拿，符合“先到先得”。
- 复用同一套 Lua，保证自动发券和用户自己抢的库存、去重、trace log 语义完全一致。
- 加锁是防止两个回流入口同时抢同一个候选人。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 556~724 行（取消、自动发券）。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 192~249 行（改库存触发自动发券）。
- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 174~219 行（消费成功后清理 ZSET、Top 买家 +1）。

**验证**

1. 建一张库存 1 的秒杀券，用户 A 订阅；
2. 用户 B 抢到并创建订单；
3. 取消 B 的订单；
4. 不调用任何抢券接口，等 1~2 秒，查 A 的订单和 Kafka 消息；
5. 断言：A 有订单、`autoIssue=true`、A 的状态是 `2`、ZSET 里没有 A、DB 库存回到 0。

```sql
select id,user_id,voucher_id,status from tb_voucher_order where voucher_id=1;
select * from tb_voucher_reconcile_log where voucher_id=1 order by create_time;
```

### 8.1.4 自动发券通知与去重

**你的文件**

- 新增 `com.hmdp.service.IAutoIssueNotifyService` 及实现
- `SeckillVoucherConsumer.afterConsumeSuccess`（或你升级后的消费者）

**现在**

- 没有通知服务；用户只能自己刷新订单页。
- 如果消费者重试，同一个“发券成功”事件可能被处理多次。

**改成**

定义一个可替换的通知接口：

```java
public interface IAutoIssueNotifyService {
    void sendAutoIssueNotify(Long voucherId, Long userId, Long orderId);
}
```

第一版只打日志，不接短信/推送：

```java
if (!shouldNotify(voucherId, userId)) return;
log.info("[AUTOISSUE] voucherId={} userId={} orderId={}", voucherId, userId, orderId);
```

去重 key：

```text
seckill:autoissue:notify:dedup:{voucherId}:{userId}  ->  "1"  NX EX 300
```

调用点：消费者 `afterConsumeSuccess` 里，只有 `autoIssue=true` 才调用；通知失败只记日志，不回滚订单。

**为什么**

- 自动发券是系统替用户下单，必须告诉用户“你已经买到了”，否则用户不知道。
- 消费者可能重试，通知必须幂等；用 `SET NX EX` 比在数据库里记状态轻。
- 通知是旁路，失败不能影响订单主链路。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/AutoIssueNotifyServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 190~197 行。

**验证**

- 触发一次自动发券，日志只出现一次 `[AUTOISSUE]`；
- 手动重放同一条 Kafka 消息，去重 key 存在，日志不再出现；
- 删除去重 key 后重放，日志再次出现（证明去重生效）。

## 8.2 Redisson 延迟队列

### 8.2.1 延迟队列框架层

**你的文件**

- 新增 `hm-dianping-framework/src/main/java/com/hmdp/framework/delay/`：
  - `DelayQueueProperties`
  - `DelayQueueBasePart`
  - `DelayQueuePart`
  - `DelayQueueContext`
  - `DelayQueueProduceCombine`
  - `DelayProduceQueue`
  - `DelayBaseQueue`
  - `DelayConsumerQueue`
  - `DelayQueueInitHandler`
  - `ConsumerTask`
- `pom.xml`：Redisson 3.52.x

**现在**

- 项目只有 Redis Stream（`stream.orders`）做订单异步，不是延迟队列。
- 没有“到点才执行”的能力；开抢提醒只能靠定时任务轮询。

**改成**

类职责：

| 类 | 作用 |
|---|---|
| `ConsumerTask` | 业务消费者接口：`void execute(String content)`、`String topic()` |
| `DelayQueueProperties` | `delay.queue.*` 配置：核心/最大线程、队列长度、隔离分区数 |
| `DelayQueueBasePart` | 持有 `RedissonClient` 和配置 |
| `DelayQueuePart` | 一个 topic + 一个 `ConsumerTask` |
| `DelayQueueContext` | 发送入口，按 topic 缓存 `DelayQueueProduceCombine` |
| `DelayQueueProduceCombine` | 按 `isolationRegionCount` 取模，选一个分区发送 |
| `DelayProduceQueue` | 包装 `RDelayedQueue.offer(content, delay, unit)` |
| `DelayBaseQueue` | 包装 `RBlockingQueue` |
| `DelayConsumerQueue` | `take()` 循环 + 线程池执行 `ConsumerTask` |
| `DelayQueueInitHandler` | 监听 `ApplicationStartedEvent`，为每个 `ConsumerTask` 启动所有分区的消费者 |

> 第 4.6 节给过“一个业务一个 `RDelayedQueue`”的最小接法；如果你已经那样做了，本节不用推倒重来，保留它的 sender/consumer 语义即可。只有当你需要多个 topic、线程池隔离、分区隔离时，才需要下面这套完整封装。两种方案都遵守同一条：**发送和消费的 topic/分区数必须一致**。

配置：

```yaml
delay:
  queue:
    core-pool-size: 4
    maximum-pool-size: 4
    keep-alive-time: 30
    unit: SECONDS
    work-queue-size: 256
    isolation-region-count: 5
```

硬约束：

- 发送端和消费端的 `isolation-region-count` 必须一致，否则消息会落在没人监听的分区。
- topic 名必须完全一致。plus 用 `SpringUtil.getPrefixDistinctionName() + "-" + 常量`，这是多环境共用一个 Redis 时的隔离手段；你如果只有一个环境，直接用一个常量，别一边加前缀一边不加。
- `RDelayedQueue` 是 Redisson 社区版能力，内部是“延迟 ZSET + 目标 List + Pub/Sub”的封装；它**不是**可靠队列：消费者 `take()` 之后、业务执行之前进程崩溃，消息就丢了。开抢提醒可以接受；订单不能用它，订单继续走 Kafka。
- `RReliableQueue` 是 Redisson Pro 功能，社区版调用会抛“不支持”，不要为了“可靠”两个字踩这个坑。

**为什么**

- 延迟提醒的量不大，但要求“到点执行”，Redisson 延迟队列比“每分钟扫全表”更准时、更省数据库。
- 按 topic 分区可以隔离不同业务，避免一个慢消费者拖住所有提醒。
- 用 `ApplicationStartedEvent` 注册消费者，保证 Spring 容器和 Redisson 都就绪后再开始 `take()`。

**参考 plus**

- `hmdp-redisson-framework/hmdp-service-delay-queue-framework/src/main/java/org/javaup/context/DelayQueueContext.java`
- 同目录下 `DelayQueueProduceCombine.java`、`DelayProduceQueue.java`
- `.../core/DelayConsumerQueue.java`、`.../core/ConsumerTask.java`
- `.../event/DelayQueueInitHandler.java`
- `.../config/DelayQueueProperties.java`

**验证**

1. 启动应用，日志应出现每个 topic 的消费者启动记录（建议在 `DelayQueueInitHandler` 里补一行 `log.info`，否则只能看线程名）。
2. 写一个临时 `ConsumerTask`，`topic()` 返回 `test-delay`，`sendMessage("test-delay", "hello", 3, SECONDS)`。
3. 3 秒后消费者打印 `hello`。
4. 发送后立刻重启应用，只要 Redis 没清空，到点仍应消费。

```bash
redis-cli --scan --pattern 'redisson_delay_queue*'
redis-cli --scan --pattern 'test-delay*'
```

### 8.2.2 开抢前提醒的生产与消费

**你的文件**

- `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java` 的 `addSeckillVoucher` / `sendDelayedVoucherReminder`
- 新增 `com.hmdp.service.delay.DelayedVoucherReminderMessage`
- 新增 `com.hmdp.service.delay.ConsumerDelayedVoucherReminder`
- `src/main/resources/application.yaml` 增加 `seckill.reminder.*`

**现在**

- 创建秒杀券只写 DB 和 Redis 库存，不会在开抢前提醒任何人。
- 当前 `seckill.lua` 甚至没有校验 `beginTime/endTime`，开抢前只要库存存在就能下单；这会在第 8.3.3 节一起修。

**改成**

生产端：

```java
public void sendDelayedVoucherReminder(SeckillVoucher v) {
    LocalDateTime begin = v.getBeginTime();
    if (begin == null) return;
    long secondsUntilBegin = Math.max(Duration.between(LocalDateTime.now(), begin).getSeconds(), 0);
    long delay = secondsUntilBegin - reminderAheadSeconds; // 默认 120 秒
    if (delay <= 0) return;

    DelayedVoucherReminderMessage msg =
        new DelayedVoucherReminderMessage(v.getVoucherId(),
            begin.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli());
    delayQueueContext.sendMessage(REMINDER_TOPIC, JSON.toJSONString(msg), delay, TimeUnit.SECONDS);
}
```

调用时机：`addSeckillVoucher` 是 `@Transactional`，不要在事务里直接发延迟消息，否则事务回滚了消息还在。用 `TransactionSynchronizationManager.registerSynchronization(...afterCommit...)` 或 `@TransactionalEventListener(phase = AFTER_COMMIT)`。

消息体建议用 `Long beginTimeEpochMilli`，不要直接序列化 `LocalDateTime`。plus 用 fastjson 反序列化 `LocalDateTime`，字段格式一变就炸；epoch 毫秒没有格式问题。

消费端：

1. 解析消息，`voucherId` 为空直接返回；
2. 查 `SeckillVoucherFullModel`，不存在/已结束直接返回；
3. 计算人群：
   - 券有 `allowedLevels`：按等级拆成多个 `seckill:user:level:{level}:members` SET，做并集；
   - 只有 `minLevel`：取 `minLevel..maxLevel` 的等级 SET 并集；
   - 都没有：从默认最低等级开始；
   - 再并上最近 N 天 Top 买家（8.3.2）；
   - 结果去重，最多 `maxUsers`（默认 1000）。
4. 对每个 userId 做通知去重：`SET seckill:reminder:notify:dedup:{voucherId}:{userId} 1 NX EX 1800`；
5. 调通知服务（第一版打日志），统计发送数量。

配置项（建议显式写进 `application.yaml`，不要只依赖 `@Value` 默认值）：

```yaml
seckill:
  reminder:
    ahead-seconds: 120
    dedup:
      window-seconds: 1800
    notify:
      sms:
        enabled: false
        to: ""
      app:
        enabled: false
      default:
        min-level: 1
      max:
        users: 1000
      top:
        buyers:
          enabled: true
          days: 30
          count: 200
      user:
        level:
          max: 10
```

测试入口（仅测试环境）：`POST /voucher/delay/voucher/reminder`，body `{"voucherId":1,"delaySeconds":10}`。plus 有这个接口，你可以保留，但要在网关/权限上限制。

**为什么**

- 提前 2 分钟提醒，给用户留出打开页面、确认网络的时间，比开抢瞬间推送有效。
- 人群在消费时计算，而不是创建券时计算，能拿到最新的等级和 Top 买家。
- 去重窗口 30 分钟，防止同一个人被重复提醒。
- 提醒失败不影响券本身，消费者必须吞异常，不能让 `take()` 线程死掉。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 481~525 行。
- `hmdp-core-service/src/main/java/org/javaup/delay/consumer/ConsumerDelayedVoucherReminder.java`
- `hmdp-core-service/src/main/java/org/javaup/delay/message/DelayedVoucherReminderMessage.java`
- `hmdp-core-service/src/main/java/org/javaup/controller/VoucherController.java` 第 101~105 行。

**验证**

1. 创建一张 `begin_time = now + 3min` 的券，`ahead-seconds=120`，约 60 秒后应看到提醒日志。
2. 用测试接口 `delaySeconds=10`，10 秒后看到日志。
3. 同一用户重复触发，第二次被去重 key 挡住。
4. 发送后重启应用，到点仍能消费（验证 Redis 持久化）。
5. 把 `begin_time` 改成过去，确认不会发提醒。

## 8.3 Top 买家与会员等级

### 8.3.1 level 字段与等级倒排集合

**你的文件**

- `src/main/java/com/hmdp/entity/UserInfo.java`
- `src/main/java/com/hmdp/service/IUserInfoService.java`
- `src/main/java/com/hmdp/service/impl/UserInfoServiceImpl.java`
- `src/main/java/com/hmdp/controller/UserController.java`
- `src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（注册时维护等级集合）
- SQL：`tb_user_info.level`

**现在**

- `UserInfo.level` 是 `Boolean`，只能表示 true/false，不能表示 0~9 级。
- 没有等级更新接口，也没有 `seckill:user:level:{level}:members` 倒排集合。
- 秒杀前不校验等级。

**改成**

1. 实体改成 `Integer level`：

```java
/**
 * 会员级别，0~9，0 表示未开通
 */
private Integer level;
```

2. 数据库：

```sql
ALTER TABLE tb_user_info
  MODIFY COLUMN level TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '会员级别，0~9，0 表示未开通';
```

3. 更新等级：

```java
@ServiceLock(lockType = LockType.Write, name = "UPDATE_USER_INFO_LOCK", keys = {"#userId"})
@Transactional(rollbackFor = Exception.class)
public Result<Void> updateUserLevel(Long userId, Integer newLevel) {
    if (userId == null || newLevel == null || newLevel < 0 || newLevel > 9) {
        return Result.fail("等级必须是 0~9");
    }
    UserInfo old = lambdaQuery().eq(UserInfo::getUserId, userId).one();
    if (old == null) return Result.fail("用户信息不存在");
    if (Objects.equals(old.getLevel(), newLevel)) return Result.ok();

    lambdaUpdate().set(UserInfo::getLevel, newLevel)
        .eq(UserInfo::getUserId, userId).update();
    redisCache.del(USER_INFO_KEY + userId);

    // 先删旧等级集合，再加新等级集合；失败只记日志，不回滚事务
    if (old.getLevel() != null && old.getLevel() > 0) {
        redisCache.removeForSet(levelSetKey(old.getLevel()), userId);
    }
    if (newLevel > 0) {
        redisCache.addForSet(levelSetKey(newLevel), userId);
    }
    return Result.ok();
}
```

4. 注册时也要维护一次：`createNewUser` 保存用户后，如果 `tb_user_info.level > 0`，`SADD` 到对应等级集合。
5. 提供一次性回填任务：启动时或手动接口扫描 `tb_user_info`，把 `level > 0` 的用户补进 `seckill:user:level:{level}:members`。不然升级前已经存在的会员不会进集合。

接口：

```text
POST /user/level/update?newLevel=3
```

**为什么**

- `Boolean` 是当前代码的语义错误，必须先修字段类型，后面的 `allowedLevels/minLevel` 才有意义。
- 等级倒排集合让“找出所有 3 级用户”变成 `SMEMBERS`，不用扫 `tb_user_info`。
- 更新等级要同时改 DB、删缓存、维护两个集合；先删旧再加新，避免用户同时出现在两个等级。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/UserInfo.java` 第 73~75 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/UserInfoServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/UserServiceImpl.java` 第 232~245 行。
- `hmdp-core-service/src/main/java/org/javaup/controller/UserController.java` 第 92~102 行。

**验证**

```sql
update tb_user_info set level=3 where user_id=1001;
```

```bash
redis-cli SMEMBERS "seckill:user:level:{3}:members"
curl -X POST "http://localhost:8081/user/level/update?newLevel=2" -H "authorization: $TOKEN"
```

断言：旧等级集合没有该用户、新等级集合有该用户、`user:info:{id}` 缓存被删、非法等级返回失败。

### 8.3.2 Top 买家 ZSet

**你的文件**

- `src/main/java/com/hmdp/mapper/VoucherOrderRouterMapper.java`（新增 Top 查询）
- `SeckillVoucherConsumer.afterConsumeSuccess`（购买成功 +1）
- `VoucherOrderServiceImpl.cancel`（取消 -1）
- `ConsumerDelayedVoucherReminder`（读取最近 N 天）

**现在**

- 没有按店铺统计购买次数，无法回答“这个店最近 30 天谁买得最多”。
- plus 的 `findTopBuyerUserIdsByShop` 写了但没有在提醒消费者里使用，Redis 为空时不会回退数据库。

**改成**

Key：

```text
seckill:shop:topbuyers:daily:{shopId}:{yyyyMMdd}  ZSET
  member = userId
  score  = 当天购买次数
  TTL    = 90 天
```

写入时机：

- 订单创建成功：`ZINCRBY key 1 userId`；如果 key 没有 TTL，设置 90 天。
- 取消订单：`ZINCRBY key -1 userId`；如果分数 <= 0，`ZREM` 掉，避免负数。
- 只统计 `status=1`（正常）的订单；退款是否扣减按业务决定，先在取消里扣。

读取最近 N 天：

```text
ZUNIONSTORE tempKey N dailyKey1 dailyKey2 ... AGGREGATE SUM
EXPIRE tempKey 60
ZREVRANGE tempKey 0 count-1
```

临时并集 key 用完就过期，不要长期保留。

数据库兜底：

```sql
SELECT vor.user_id
FROM tb_voucher_order_router vor
JOIN tb_voucher v ON v.id = vor.voucher_id
WHERE v.shop_id = #{shopId}
  AND vor.create_time >= DATE_SUB(NOW(), INTERVAL #{days} DAY)
GROUP BY vor.user_id
ORDER BY COUNT(1) DESC
LIMIT #{limit}
```

注意：取消的订单要在 SQL 里排除（`JOIN tb_voucher_order o ON o.id = vor.order_id AND o.status = 1`），否则取消后仍算 Top。

**为什么**

- ZSet 的 `ZINCRBY` 是 O(log N)，比每次实时 `GROUP BY` 便宜。
- 按天分 key，方便“最近 30 天”做并集，也方便清理历史。
- 取消要扣分，否则“买了又取消”的人会长期占着 Top 名额。
- Redis 丢失时数据库兜底，提醒不会突然没人可发。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 198~218 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 608~617 行。
- `hmdp-core-service/src/main/java/org/javaup/mapper/VoucherOrderRouterMapper.java` 第 19~25 行。
- `hmdp-core-service/src/main/java/org/javaup/delay/consumer/ConsumerDelayedVoucherReminder.java` 第 309~351 行。

**验证**

```bash
redis-cli ZINCRBY "seckill:shop:topbuyers:daily:{1}:20261205" 1 1001
redis-cli ZREVRANGE "seckill:shop:topbuyers:daily:{1}:20261205" 0 9 WITHSCORES
```

业务断言：用户 A 买 2 次、B 买 1 次 → `ZREVRANGE` 顺序 A、B；取消 A 一单 → A 变 1；再取消 → A 被移除。

### 8.3.3 秒杀资格校验

**你的文件**

- `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` 的 `seckillVoucher`
- `src/main/resources/seckill.lua`
- `SeckillVoucherFullModel`（新增/复用）

**现在**

- 当前 `seckill.lua` 只检查库存和重复下单，不检查 `beginTime/endTime/status`。
- 没有 `allowedLevels/minLevel` 校验；0 级用户也能抢会员券。

**改成**

Java 侧先做一次快速校验，Lua 里再做一次原子校验：

```java
SeckillVoucherFullModel v = seckillVoucherService.queryByVoucherId(voucherId);
if (v == null) throw new HmdpFrameException("优惠券不存在");
if (v.getBeginTime() != null && now.isBefore(v.getBeginTime())) throw ...("秒杀尚未开始");
if (v.getEndTime() != null && now.isAfter(v.getEndTime())) throw ...("秒杀已结束");
if (v.getStatus() != null && v.getStatus() != 1) throw ...("优惠券已下架");
verifyUserLevel(v, userId);
```

`verifyUserLevel`：

```java
private void verifyUserLevel(SeckillVoucherFullModel v, Long userId) {
    String allowed = v.getAllowedLevels();
    Integer min = v.getMinLevel();
    if (StrUtil.isBlank(allowed) && min == null) return;

    UserInfo info = userInfoService.getByUserId(userId);
    if (info == null) throw new HmdpFrameException("用户不存在");
    Integer level = info.getLevel();
    if (level == null) level = 0;

    if (StrUtil.isNotBlank(allowed)) {
        Set<Integer> set = Arrays.stream(allowed.split(","))
            .map(String::trim).filter(StrUtil::isNotBlank)
            .map(Integer::valueOf).collect(Collectors.toSet());
        if (!set.contains(level)) throw new HmdpFrameException("当前会员级别不满足参与条件");
    }
    if (min != null && level < min) {
        throw new HmdpFrameException("当前会员级别不满足参与条件");
    }
}
```

Lua 的 ARGV 增加：

```text
ARGV[3] beginTime 毫秒
ARGV[4] endTime 毫秒
ARGV[5] status
```

Lua 内：

```lua
if nowMillis < tonumber(ARGV[3]) then return '{"code":10002}' end
if nowMillis > tonumber(ARGV[4]) then return '{"code":10003}' end
if tonumber(ARGV[5]) ~= 1 then return '{"code":10011}' end
```

> 注意：当前项目的 `seckill.lua` 返回的是数字 0/1/2，升级后建议返回 JSON（plus 的 `SeckillVoucherDomain` 就是 JSON），这样能同时带回 `beforeQty/afterQty`，给对账和 Kafka 消息用。

自动发券也要复用 `verifyUserLevel`，否则排队的人可能等级已变。

**为什么**

- Java 校验给用户明确错误提示；Lua 校验挡住并发窗口内的状态变化（比如刚好到结束时间）。
- 等级规则可能有“允许列表”和“最低等级”两种，二者同时存在时要同时满足；plus 的逻辑就是这样。
- 自动发券是系统行为，更不能绕过等级规则。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 340~423 行（`verifyUserLevel`）。
- `hmdp-core-service/src/main/resources/lua/seckillVoucher.lua` 第 16~27 行。

**验证**

| 场景 | 期望 |
|---|---|
| `begin_time = now + 1min` | 返回“秒杀尚未开始” |
| `end_time = now - 1min` | 返回“秒杀已结束” |
| `status = 2` | 返回“已下架” |
| `min_level = 3`，用户 2 级 | 返回“会员级别不满足” |
| `allowed_levels = "1,3"`，用户 2 级 | 返回“会员级别不满足” |
| 条件都满足 | Lua 扣减成功，返回 orderId |

## 8.4 对账与补偿

### 8.4.1 三张表与状态机

**你的文件**

- 新增 `VoucherOrderRouter`、`VoucherReconcileLog`、`RollbackFailureLog` 三套 entity/mapper/service
- `src/main/java/com/hmdp/entity/VoucherOrder.java` 增加 `reconciliationStatus`
- SQL 迁移脚本

**现在**

- 只有 `tb_voucher_order`；没有订单路由，分片后按 `orderId` 查不到订单。
- 没有对账日志，Redis 扣了但 DB 没单时无法定位。
- 没有回滚失败日志，Redis 回滚失败只能看应用日志。
- 当前订单状态注释是“1 未支付、2 已支付…”，plus 用“1 正常、2 取消”，两边语义冲突，必须先统一。

**改成**

先统一订单状态（示例）：

```text
1 = 正常（已创建，未取消）
2 = 已取消
```

三张表的职责：

| 表 | 作用 | 关键字段 |
|---|---|---|
| `tb_voucher_order_router` | orderId → userId/voucherId，解决分片后按订单号查 | `order_id` 唯一、`user_id`、`voucher_id` |
| `tb_voucher_reconcile_log` | 每次扣减/恢复的流水，对账依据 | `order_id`、`message_id`、`trace_id`、`log_type`、`business_type`、`reconciliation_status`、前后库存 |
| `tb_rollback_failure_log` | Redis 回滚最终失败，人工补偿依据 | `voucher_id`、`user_id`、`order_id`、`trace_id`、`result_code`、`retry_attempts`、`source` |

核心 DDL（可按你的库调整字符集/引擎）：

```sql
CREATE TABLE tb_voucher_order_router (
  id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_order_id (order_id),
  KEY idx_user_voucher (user_id, voucher_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_voucher_reconcile_log (
  id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  message_id VARCHAR(64) NULL,
  detail VARCHAR(1024) NULL,
  before_qty INT NULL,
  change_qty INT NULL,
  after_qty INT NULL,
  trace_id BIGINT NULL,
  log_type INT NOT NULL DEFAULT -1 COMMENT '-1 扣减, 1 恢复',
  business_type INT NOT NULL DEFAULT 1 COMMENT '1 成功, 2 超时, 3 失败, 4 取消',
  reconciliation_status TINYINT NOT NULL DEFAULT 1 COMMENT '1 待处理, 2 异常, 3 不一致, 4 一致',
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_order_id (order_id),
  KEY idx_message_id (message_id),
  KEY idx_trace_id (trace_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_rollback_failure_log (
  id BIGINT NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  order_id BIGINT NULL,
  trace_id BIGINT NULL,
  detail VARCHAR(1024) NULL,
  result_code INT NULL,
  retry_attempts INT NULL,
  source VARCHAR(64) NULL,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_voucher_user (voucher_id, user_id),
  KEY idx_trace_id (trace_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

ALTER TABLE tb_voucher_order
  ADD COLUMN reconciliation_status TINYINT NOT NULL DEFAULT 1
  COMMENT '1 待处理, 2 异常, 3 不一致, 4 一致';
```

订单表的“一人一单”唯一约束按第 6.2.2 节的 `active_flag` 生成列做：只约束 `status=1` 的有效订单，不要直接加 `UNIQUE(user_id, voucher_id)`，否则用户取消后不能再买。router 的 `uk_order_id` 只保证“一个订单号只有一条路由”，两者解决的是不同问题。

状态机：

```text
Redis 扣减成功（trace=DEDUCT）
  → Kafka 发送成功
  → DB 订单 + router + reconcile(DEDUCT, SUCCESS)
  → 对账任务标记 CONSISTENT

任一步失败：
  → 回滚 Redis（trace=RESTORE）
  → 写 reconcile(RESTORE, TIMEOUT/FAIL)
  → 对账任务扫描 PENDING，标记 ABNORMAL/CONSISTENT
```

**为什么**

- 对账必须有“三样东西对得上”：Redis 的扣减流水、DB 的订单、DB 的对账日志。少一样就无法自动化。
- `order_id` 唯一键让重复消息、重复插入在数据库层被挡住；不要只靠“先查再插”的应用层判断。
- `tb_rollback_failure_log` 是最后一道人工兜底，不能只写日志文件。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherOrderRouter.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherReconcileLog.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/RollbackFailureLog.java`
- `sql/hmdp_0.sql` 第 590~704 行。
- `hmdp-common/src/main/java/org/javaup/enums/ReconciliationStatus.java`、`LogType.java`、`BusinessType.java`。

**验证**

```sql
desc tb_voucher_order_router;
desc tb_voucher_reconcile_log;
desc tb_rollback_failure_log;
show columns from tb_voucher_order like 'reconciliation_status';
```

插入两条相同 `order_id` 的 router，第二条必须报唯一键冲突。

### 8.4.2 Redis trace log 与 Lua

**你的文件**

- `src/main/resources/seckill.lua`
- 新增 `seckillVoucherRollBack.lua`
- 新增 `SeckillVoucherOperate`、`SeckillVoucherRollBackOperate`、`RedisVoucherData`
- `src/main/java/com/hmdp/utils/RedisConstants.java`（key 统一）

**现在**

- `seckill.lua` 只改库存、加已购集合、XADD，没有留下“谁在什么时间扣了多少”的流水。
- 没有回滚 Lua；取消订单只能靠 Java 直接改 Redis，无法保证原子。
- key 没有 HashTag，Redis Cluster 下多 key Lua 会报 `CROSSSLOT`。

**改成**

Key：

```text
seckill:trace:log:{voucherId}  HASH
  field = traceId
  value = JSON {logType, ts, orderId, traceId, userId, voucherId, beforeQty, changeQty, afterQty}
  TTL   = 到券结束 + 1 天
```

秒杀 Lua 接收 3 个 key：

```text
KEYS[1] = seckill:stock:{voucherId}
KEYS[2] = seckill:user:{voucherId}
KEYS[3] = seckill:trace:log:{voucherId}
```

执行成功时：

```lua
local logEntry = cjson.encode({
  logType = ARGV[8], ts = nowMillis, orderId = ARGV[6], traceId = ARGV[7],
  userId = ARGV[2], voucherId = ARGV[1],
  beforeQty = beforeQty, changeQty = 1, afterQty = afterQty
})
redis.call('hset', KEYS[3], ARGV[7], logEntry)
if tonumber(ARGV[9]) > 0 then redis.call('expire', KEYS[3], ARGV[9]) end
```

返回 JSON，而不是只返回 0/1/2：

```json
{"code":0,"beforeQty":10,"deductQty":1,"afterQty":9}
```

回滚 Lua 做三件事：

1. 删除库存 key（`DEL seckill:stock:{voucherId}`），强制下次从 DB 重建，避免“加回去加错”；
2. 如果是“需要移除用户资格”的场景，`SREM seckill:user:{voucherId} userId`；
3. 写一条 `RESTORE` trace log。

Java 侧：

```java
redisVoucherData.rollbackRedisVoucherData(
    SeckillVoucherOrderOperate.YES, traceId, voucherId, userId, orderId,
    afterQty, changeQty, beforeQty);
```

如果你让方法返回 `Integer` 结果码，可以在调用处判断并记录；plus 的实现是 `void`，内部自己重试和落失败表。

`rollbackRedisVoucherData` 内部重试 3 次，指数退避 + 抖动；仍然失败时：

- 插入 `tb_rollback_failure_log`；
- 调 `RollbackAlertService` 发告警（短信/邮件先打日志）；
- 打点 `seckill_rollback_failure`。

**为什么**

- trace log 是 Redis 侧唯一能证明“确实扣过”的证据；DB 订单可能因为消费失败不存在。
- 回滚删库存 key 而不是 `INCRBY +1`，可以避免并发下把库存加重复；下次 `loadVoucherStock` 从 DB 重建，DB 是最终事实。
- 重试 + 失败表 + 告警，才能处理 Redis 短暂抖动和持续故障两种情况。

**参考 plus**

- `hmdp-core-service/src/main/resources/lua/seckillVoucher.lua` 第 38~60 行。
- `hmdp-core-service/src/main/resources/lua/seckillVoucherRollBack.lua`
- `hmdp-core-service/src/main/java/org/javaup/kafka/redis/RedisVoucherData.java`
- `hmdp-core-service/src/main/java/org/javaup/lua/SeckillVoucherOperate.java`、`SeckillVoucherRollBackOperate.java`。

**验证**

```bash
redis-cli HGETALL "seckill:trace:log:{1}"
```

- 抢一次，`HLEN` +1，JSON 中 `logType=-1`、`beforeQty/afterQty` 连续；
- 取消一次，`HLEN` +1，新记录 `logType=1`，前后库存反过来；
- 手动把库存 key 删掉，再抢，`loadVoucherStock` 能从 DB 重建；
- 用 `CLUSTER KEYSLOT` 检查三个 key 在同一槽位。

### 8.4.3 订单路由

**你的文件**

- 新增 `VoucherOrderRouter`、`VoucherOrderRouterMapper`、`IVoucherOrderRouterService`、`VoucherOrderRouterServiceImpl`
- `VoucherOrderServiceImpl.createVoucherOrderV2`（创建订单时写 router）
- `VoucherOrderServiceImpl.getSeckillVoucherOrder`（按 orderId 查）

**现在**

- 只有 `tb_voucher_order`，按 `orderId` 查询只能扫表或依赖分片键。
- 没有 `orderId → userId/voucherId` 的映射；分库分表后无法定位订单在哪个分片。

**改成**

- 创建订单的同一个事务里插入 router：

```java
VoucherOrder order = new VoucherOrder();
order.setId(message.getOrderId());
order.setUserId(...);
order.setVoucherId(...);
save(order);

VoucherOrderRouter router = new VoucherOrderRouter();
router.setId(snowflakeIdGenerator.nextId());
router.setOrderId(order.getId());
router.setUserId(order.getUserId());
router.setVoucherId(order.getVoucherId());
router.setCreateTime(LocalDateTime.now());
voucherOrderRouterService.save(router);
```

- `order_id` 加唯一键，重复消息插入 router 会失败，事务回滚，消费者可以把“已存在”当成功处理。
- 查询：

```java
VoucherOrderRouter router = routerService.lambdaQuery()
    .eq(VoucherOrderRouter::getOrderId, orderId).one();
if (router == null) return null;
// 用 router 的 userId/voucherId 去对应分片查订单，或直接返回 orderId
```

- Top 买家 SQL 从 router 查，不直接扫订单表。

**为什么**

- 分片键通常是 `user_id`，但用户拿到的返回值是 `orderId`；没有 router 就无法从 orderId 反查分片。
- 同一事务写入，保证“有订单必有路由”；唯一键保证幂等。
- router 也是 Top 买家统计的索引表，一举两得。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherOrderRouter.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 493~540 行。
- `hmdp-core-service/src/main/java/org/javaup/mapper/VoucherOrderRouterMapper.java`

**验证**

```sql
select * from tb_voucher_order_router where order_id = ?;
```

- 正常下单：订单和 router 同时存在；
- 重复消息：router 唯一键冲突，订单不重复；
- 按 orderId 查询：不扫全表，能返回订单。

### 8.4.4 对账任务与补偿任务

**你的文件**

- 新增 `IReconciliationTaskService` / `ReconciliationTaskServiceImpl`
- 新增 `ReconciliationTaskJob`（`@Scheduled`）
- `VoucherOrderController` 增加手动触发接口
- `RollbackFailureLogService`（补偿扫描）

**现在**

- 没有任何对账任务；Redis 与 DB 不一致只能靠人工发现。
- plus 的对账任务只在 Controller 里手动触发，没有 `@Scheduled`；而且查询条件是 `create_time <= now + 2min`，几乎会选中所有订单，这是个坑。

**改成**

定时任务：

```java
@Component
public class ReconciliationTaskJob {
    @Scheduled(fixedDelayString = "${seckill.reconcile.interval-ms:60000}")
    @ServiceLock(lockType = LockType.Write, name = "RECONCILE_TASK", keys = {"'all'"})
    public void run() {
        reconciliationTaskService.reconciliationTaskExecute();
    }
}
```

> 别忘了在启动类或配置类加 `@EnableScheduling`，否则 `@Scheduled` 只是注解，不会执行。plus 只提供了 Controller 手动触发，没有这个注解。

> 当前项目启动类已经有 `@EnableAspectJAutoProxy(exposeProxy = true)`；如果拆模块后忘了加，`AopContext.currentProxy()` 会抛异常。更稳妥的做法是把 `markOrderStatus` 拆到另一个 Bean，不依赖 `AopContext`。

单个券的对账流程：

1. 读 `seckill:trace:log:{voucherId}` 全部记录；
2. 处理“Redis 有 DEDUCT、DB 没有订单”：
   - 如果 trace 产生时间距今小于 `MESSAGE_DELAY_TIME + 2s`，先跳过（消息可能还在路上）；
   - 超过阈值仍没有订单，说明是孤儿扣减：删库存 key、从已购集合移除该用户、把该 trace 从 Redis 删除；
   - 建议补一条 `tb_voucher_reconcile_log`（`RESTORE/ABNORMAL`），否则事后无法追溯。
3. 查该券的待处理订单：

```sql
SELECT * FROM tb_voucher_order
WHERE voucher_id = ?
  AND create_time <= NOW() - INTERVAL 2 MINUTE
  AND reconciliation_status = 1
ORDER BY create_time ASC
LIMIT 500;
```

注意是 `now - 2min`，不是 plus 的 `now + 2min`。

4. 对每个订单查 `tb_voucher_reconcile_log`：
   - 没有日志：标记 `ABNORMAL`；
   - 1 条或 2 条：把 Redis trace 缺失的补回 Redis（`backfillMissingTraceLogs`），标记 `CONSISTENT`；
   - 大于 2 条：说明重复扣减/重复恢复，标记 `ABNORMAL`。

> 数量只是快速判断，不能只数条数：正常组合应是“1 条 DEDUCT”或“DEDUCT + RESTORE”。如果两条都是 DEDUCT，或者两条都是 RESTORE，即使数量是 2 也要标 `ABNORMAL`。
5. 如果 Redis trace 缺失但 DB 日志存在，补 Redis trace；反过来，如果 DB 日志缺失但 Redis trace 存在且订单存在，应该补 DB 日志（plus 只做了前者，需要补后者，否则订单会被误判异常）。
6. 批量更新 `tb_voucher_order.reconciliation_status` 和对应日志状态。

补偿任务：

```java
@Scheduled(fixedDelayString = "${seckill.rollback.compensate.interval-ms:300000}")
public void compensateRollbackFailures() {
    List<RollbackFailureLog> list = rollbackFailureLogService.lambdaQuery()
        .eq(RollbackFailureLog::getSource, "redis_voucher_data")
        .orderByAsc(RollbackFailureLog::getCreateTime)
        .last("limit 100").list();
    for (RollbackFailureLog log : list) {
        boolean ok = redisVoucherData.retryRollback(log);
        if (ok) rollbackFailureLogService.removeById(log.getId());
    }
}
```

手动接口：

```text
POST /voucher-order/reconciliation/task/all
```

只允许管理员/内网调用；不要暴露给普通用户。

**为什么**

- 对账不是“定时跑一下”，而是把 Redis 和 DB 的差异收敛到可解释状态。
- 2 分钟延迟是给 Kafka 消费留窗口；太短会把正常在途消息误判为孤儿。
- 重复日志大于 2 条通常意味着重复扣减或重复回滚，必须人工看，不能自动标一致。
- 补偿任务只处理“回滚失败”这一类确定可重试的问题；其他异常需要人工。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/ReconciliationTaskServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/controller/VoucherOrderController.java` 第 82~86 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/RollbackFailureLogServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/RollbackAlertServiceImpl.java`

**验证**

构造三种数据：

1. Redis 有 DEDUCT trace，DB 无订单：跑对账，库存 key 被删、用户从已购集合移除、trace 被删。
2. DB 有订单，DB 无日志：跑对账，订单标记 `ABNORMAL`。
3. DB 有订单，1 条 DEDUCT 日志，Redis trace 被删：跑对账，Redis trace 被补回，订单标记 `CONSISTENT`。

重复跑两次，结果不变（幂等）。

### 8.4.5 失败矩阵

**你的文件**

- 8.1~8.4 的所有链路
- 测试脚本/故障注入脚本

**现在**

- 没有统一的失败处理表；出问题时只能凭日志猜是“Redis 扣了”“Kafka 没发”还是“DB 没落”。

**改成**

| # | 场景 | Redis | DB | MQ | 正确处理 | 验证断言 |
|---|---|---|---|---|---|---|
| 1 | Lua 扣减成功，Kafka 发送失败 | 已扣，trace=DEDUCT | 无订单 | 无消息 | 生产者 `afterSendFailure` 回滚 Redis + 写 RESTORE 日志；接口返回的 orderId 查不到订单 | 库存恢复、无订单、无脏已购 |
| 2 | Kafka 发送成功，消费者失败 | 已扣 | 无订单 | 有消息 | 先查 orderId：无订单才重试/回滚 Redis；有订单只记日志并 ACK。超过重试进 DLQ | 订单不出现、库存恢复、DLQ 有记录 |
| 3 | 消费者落库事务失败 | 已扣 | 无订单 | 消息已消费但未 ACK | 不 ACK，Kafka 重投；DB 恢复后重建订单 | 最终只有 1 条订单 |
| 4 | 落库成功，ACK 失败 | 已扣 | 有订单 | 消息重投 | 消费端先按 orderId 查订单，存在则直接 ACK，不重复扣减 | 订单 1 条、库存只扣 1 次 |
| 5 | 重复消息（同 UUID/同 orderId） | 已扣 | 有订单 | 重复 | 幂等：orderId 唯一键 + 先查后插；重复消息 ACK，不回滚 | 订单 1 条、trace 不新增 |
| 6 | 延迟消息超过 10 秒 | 已扣 | 无订单 | 消息超时 | `beforeConsume` 回滚 Redis + 写 `RESTORE/TIMEOUT`；先查 DB，若订单已存在则不能回滚 | 无订单、库存恢复；已存在订单不被误删 |
| 7 | Redis 在 Lua 前挂 | 不可用 | 无订单 | 无消息 | 快速失败，返回 503；不要降级到 DB 直扣 | 无订单、无脏数据 |
| 8 | Redis 在 Lua 后、发消息前挂 | 扣减可能丢失（取决于持久化） | 无订单 | 无消息 | 恢复后从 DB 重建库存；靠 DB 唯一键防重复；开 AOF everysec | 不出现负库存/重复订单 |
| 9 | DB 在消费时挂 | 已扣 | 无订单 | 消息重试 | 不 ACK；DB 恢复后消费；超过重试进 DLQ 并告警 | 最终订单 1 条 |
| 10 | 取消订单 | 回滚库存 | 订单改取消、库存 +1 | 无 | 写 RESTORE 日志、删订阅状态、Top 买家 -1、自动发券给下一位 | 库存/订单/日志三者一致 |
| 11 | 增加库存触发自动发券 | 加库存 | 改 init_stock/stock | 自动发券消息 | 加锁串行；发券失败不回滚库存，留给下次/对账 | 队列最早用户拿到券 |
| 12 | 回滚 Lua 连续失败 | 状态未知 | 可能有/无订单 | 可能有消息 | 写 `tb_rollback_failure_log`、告警、人工补偿；不要静默吞掉 | 失败表有记录、告警可见 |
| 13 | 进程在 Lua 后崩溃 | 已扣，trace 在 | 无订单 | 无消息 | 对账任务超过 12 秒后按孤儿扣减处理 | 库存恢复、用户可重试 |
| 14 | 进程在 DB 提交后、写日志前崩溃 | 已扣 | 有订单，无日志 | 消息已 ACK | 对账用 Redis trace 补 DB 日志；不能直接标记异常 | 订单最终 CONSISTENT |

三个必须记住的坑：

- **plus 的重复消息处理会误回滚**：`createVoucherOrderV2` 发现订单已存在时抛 `VOUCHER_ORDER_EXIST`，`afterConsumeFailure` 仍然调用 Redis 回滚（只是不移除用户），会删库存 key 并多写一条 RESTORE 日志。正确做法是：先按 `orderId` 查订单，存在就直接返回成功并 ACK；只有“确实没有订单”才回滚。
- **plus 的延迟消息回滚不查 DB**：`beforeConsume` 距离生产时间超过 10 秒就回滚，但如果上一条消息其实已经落库、只是 ACK 失败，回滚会破坏已存在的订单。正确做法同样是先按 `orderId` 查 DB。
- **消费失败也不能无脑回滚**：消费者抛异常时，DB 事务可能已经提交（例如异常发生在提交之后、ACK 之前）。`afterConsumeFailure` 必须先按 `orderId` 查订单；有订单就只记日志并 ACK，没有订单才回滚 Redis。

**为什么**

- 秒杀链路的每一步都可能失败，失败矩阵是测试用例的来源，也是线上排障的检查表。
- 核心原则：**DB 是订单的最终事实，Redis 是可重建的缓存，Kafka 是可重放的消息**；回滚前先看 DB。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 134~255 行。
- `hmdp-core-service/src/main/java/org/javaup/kafka/redis/RedisVoucherData.java`
- 教程第 13.4 节。

**验证**

按表中 1~14 逐条注入，至少覆盖 1、2、4、5、6、7、12 这 7 条；每条都要记录：

- HTTP 返回；
- Redis 库存/已购/trace；
- DB 订单/日志/router；
- Kafka topic/lag/DLQ；
- 对账任务执行后的状态。

## 8.5 聊天保留与适配

> 聊天是 `hm-dianping` 独有的功能，plus 没有。这里只做“保留 + 适配 + 补安全校验”，不重写、不改前端协议。

### 8.5.1 文件落位与 Jakarta 适配

**你的文件**

- `src/main/java/com/hmdp/controller/ChatController.java`
- `src/main/java/com/hmdp/ws/ChatWsController.java`
- `src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`
- `src/main/java/com/hmdp/ws/ChatHandshakeHandler.java`
- `src/main/java/com/hmdp/ws/ChatConnectListener.java`
- `src/main/java/com/hmdp/ws/OnlineUserRegistry.java`
- `src/main/java/com/hmdp/ws/StompPrincipal.java`
- `src/main/java/com/hmdp/ws/ChatException.java`
- `src/main/java/com/hmdp/config/WebsocketConfig.java`
- `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`
- `src/main/java/com/hmdp/mapper/ChatMessageMapper.java`
- `src/main/java/com/hmdp/entity/ChatMessage.java`
- `src/main/java/com/hmdp/dto/Chat*.java`

**现在**

- 全部在单模块；`ChatMessageServiceImpl` import `com.hmdp.ws.ChatException`，拆模块后会形成 service → web 的反向依赖。
- `WebsocketConfig`、`AuthHandshakeInterceptor` 等使用 `javax.annotation.Resource`；`GetHttpSessionConfig` 使用 `javax.websocket`，而且它没有被任何地方引用（STOMP 方案不需要它）。
- `WebsocketConfig` 的 `@EnableWebSocketMessageBroker`、`SimpMessagingTemplate`、`@MessageMapping` 在 Boot3 下 API 不变，但依赖和 import 要换 Jakarta。

**改成**

模块落位：

| 类 | 放哪 |
|---|---|
| `ChatMessage`、`ChatMessageMapper`、`IChatMessageService`、`ChatMessageServiceImpl` | `hm-dianping-service` |
| `ChatException` | `hm-dianping-common`（`com.hmdp.common.exception`） |
| `ChatFriendDTO`、`ChatMessageDTO`、`ChatSendDTO`、`ChatUnreadDTO` | `hm-dianping-common` |
| `ChatController`、`ChatWsController`、`ws/*`、`WebsocketConfig` | `hm-dianping-web` |

Jakarta 替换：

- `javax.annotation.Resource` → `jakarta.annotation.Resource`
- `javax.validation.*` → `jakarta.validation.*`
- 删除 `GetHttpSessionConfig.java`：它是原生 `@ServerEndpoint` 的握手配置，当前 STOMP 方案不使用；如果保留，必须改成 `jakarta.websocket`，否则 Boot3 编译不过。

依赖：

```xml
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-websocket</artifactId>
</dependency>
```

另外把 `ChatMessageServiceImpl` 里的 `RedisIdWorker` 换成第 4 章的 `SnowflakeIdGenerator`，消息 ID 仍按字符串返回；`RedisIdWorker` 的 Redis 自增方案在升级后统一淘汰，聊天不要单独保留一套。

`WebsocketConfig` 不需要改协议：

```java
@Configuration
@EnableWebSocketMessageBroker
public class WebsocketConfig implements WebSocketMessageBrokerConfigurer {
    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
            .setAllowedOriginPatterns("*")
            .addInterceptors(authHandshakeInterceptor)
            .setHandshakeHandler(chatHandshakeHandler);
    }
    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/queue", "/topic")
            .setHeartbeatValue(new long[]{10000, 10000})
            .setTaskScheduler(heartbeatScheduler());
        registry.setApplicationDestinationPrefixes("/app");
        registry.setUserDestinationPrefix("/user");
    }
}
```

**为什么**

- service 层不能依赖 web 层，否则拆模块后编译不过；`ChatException` 是业务异常，应该下沉到 common。
- `GetHttpSessionConfig` 是遗留代码，保留只会增加 Jakarta 迁移工作量。
- STOMP 配置本身与 Boot3 兼容，不需要重写。

**参考 plus**

- 无对应实现；参考教程第 14.1、14.3 节。
- 你的 `docs/superpowers/plans/2026-09-10-stomp-friend-chat.md` 记录了当前协议。

**验证**

```bash
mvn -q -DskipTests compile
rg "javax\.(annotation|websocket|servlet|validation)" src/main/java/com/hmdp
```

期望：没有输出；应用能启动，`/ws` 端点存在。

### 8.5.2 握手鉴权与在线状态

**你的文件**

- `src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`
- `src/main/java/com/hmdp/ws/ChatHandshakeHandler.java`
- `src/main/java/com/hmdp/ws/ChatConnectListener.java`
- `src/main/java/com/hmdp/ws/OnlineUserRegistry.java`
- `src/main/java/com/hmdp/config/WebsocketConfig.java`

**现在**

- 握手从 URL query 取 `token`，也支持 `Authorization` header；但没有处理 `Bearer ` 前缀。
- 从 Redis Hash 读取用户，刷新 TTL，把 userId 放进 `attributes`，再由 `ChatHandshakeHandler` 生成 `StompPrincipal`。
- 在线状态是 JVM 内的 `ConcurrentHashMap<Long, Set<String>>`，只能单机。

**改成**

握手流程保持不变，补三个细节：

1. `Authorization` 如果以 `Bearer ` 开头，先 `substring(7)`；query 参数优先。
2. token 为空/Redis 查不到时，设置 HTTP 401 再返回 `false`：

```java
response.setStatusCode(HttpStatus.UNAUTHORIZED);
return false;
```

3. 在 `afterHandshake` 里记录成功/失败日志，方便排查“为什么连不上”。

Principal：

```java
attributes.put("userId", userDTO.getId());
// ChatHandshakeHandler
return new StompPrincipal(String.valueOf(userId));
```

在线状态：

- `add(userId, sessionId)` / `remove(userId, sessionId)` 保持现有实现，天然支持同一用户多标签页。
- `isOnline` 只用于 `/chat/friends` 的展示，不是消息路由的依据；消息路由靠 `convertAndSendToUser`。
- 单机限制见 8.5.5。

**为什么**

- 浏览器 WebSocket 不能自定义 `Authorization` header，所以 query token 是现实方案；header 是给非浏览器客户端用的。
- 握手阶段查 Redis 比在 STOMP `CONNECT` 里查更早，未认证连接不会建立。
- 在线状态只是“展示”，不要把它当成“消息一定送达”的保证。

**参考 plus**

- 无；参考教程第 14.3 节。

**验证**

| 场景 | 期望 |
|---|---|
| 不带 token 连接 `/ws` | 401，连接失败 |
| 带过期 token | 401 |
| 带有效 token | 连接成功，Principal 是 userId |
| 同一用户开两个标签页 | `OnlineUserRegistry` 有两个 session；关一个仍在线 |
| 关最后一个 | 变为离线 |

### 8.5.3 好友校验与历史分页

**你的文件**

- `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`
- `src/main/java/com/hmdp/controller/ChatController.java`
- `src/main/java/com/hmdp/mapper/FollowMapper.java`
- `src/main/java/com/hmdp/mapper/ChatMessageMapper.java`

**现在**

- `sendMessage` 已经校验：不能发给自己、接收人存在、双方是好友、内容非空且不超过 500 字。
- `listHistory` **没有**好友校验，任何登录用户只要知道 `friendId` 就能翻别人和自己的聊天记录（如果曾经有消息）。
- 历史分页用 `lastId` 游标 + `orderByDesc("id")`，但没有校验 `friendId` 是否好友，也没有限制 `size` 的最小值（上限 100 有）。
- 好友 SQL 是双向 join，但没有唯一索引，理论上可能重复关注。

**改成**

1. `listHistory` 开头加：

```java
if (!followService.isFriend(userId, friendId)) {
    throw new ChatException("你们还不是好友");
}
```

2. 分页参数：

```java
int pageSize = (size == null || size < 1 || size > 100) ? 20 : size;
```

3. 查询保持“双方任一向”：

```sql
SELECT * FROM tb_chat_message
WHERE ((from_id = #{userId} AND to_id = #{friendId})
    OR (from_id = #{friendId} AND to_id = #{userId}))
  AND (#{lastId} IS NULL OR id < #{lastId})
ORDER BY id DESC
LIMIT #{size};
```

4. 索引：

```sql
ALTER TABLE tb_chat_message
  ADD KEY idx_from_to_id (from_id, to_id, id),
  ADD KEY idx_to_from_id (to_id, from_id, id),
  ADD KEY idx_to_status (to_id, status);
```

5. 好友表加唯一键：

```sql
ALTER TABLE tb_follow
  ADD UNIQUE KEY uk_user_follow (user_id, follow_user_id);
```

如果线上已有重复数据，先清理再建唯一键。

6. `ChatController.history` 返回的仍是倒序（新→旧），不要改协议；前端自己反转。你只保证 `lastId` 游标语义不变。

**为什么**

- 历史消息是隐私数据，必须和发消息一样校验好友；否则是越权漏洞。
- 游标分页比 `offset` 更适合消息表：新消息不断插入，offset 会漂移。
- 双向查询用两个索引，MySQL 可能走 index merge；数据量大时可以拆成 `UNION ALL` 两条分别走索引。
- 唯一键防止重复关注导致 `friendIds` 返回重复。

**参考 plus**

- 无聊天实现；参考教程第 14.4 节。
- 你的 `FollowMapper.selectFriendIds` 已经是双向 join。

**验证**

```text
GET /chat/history?friendId=2&size=20
```

| 场景 | 期望 |
|---|---|
| 好友 | 返回双方消息，按 id 倒序 |
| 非好友 | 返回错误“你们还不是好友” |
| `lastId` | 只返回比它更旧的消息 |
| `size=1000` | 实际按 100 处理 |
| 消息超过 500 字 | 发送失败 |

### 8.5.4 未读、已读与离线同步

**你的文件**

- `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`
- `src/main/java/com/hmdp/mapper/ChatMessageMapper.java`
- `src/main/java/com/hmdp/ws/ChatWsController.java`
- `src/main/java/com/hmdp/controller/ChatController.java`

**现在**

- `status`：0 未读、1 已读。
- `sendMessage` 先落库再推送；接收方在线收 `/user/queue/messages`，发送方收 `/user/queue/ack`。
- 离线用户重连后 `/app/chat.sync` 拉最多 200 条未读，逐条推 `/user/queue/messages`。
- `markRead` 批量把“某个好友发来的未读”改为已读；`/chat/unread` 返回总数；`/chat/friends` 返回每个好友的未读数。
- 消息 ID 用雪花 ID，`ChatMessageDTO.id` 已经用 `ToStringSerializer` 转字符串；但 `fromId/toId` 还是数字，改全局 Long→String 时要注意兼容。

**改成**

保持现有协议，补以下约束：

1. **发送**：`sendMessage` 落库成功后再推送；推送失败只记日志，不回滚消息。客户端重连用 `sync` 补齐。
2. **同步**：`sync` 只发未读，不标记已读；最多 200 条。重复推送允许，客户端按 `id` 去重（`id` 是字符串，不会精度丢失）。
3. **已读**：`PUT /chat/read/{friendId}` 只更新 `to_id = 当前用户 AND from_id = friendId AND status = 0`；不要更新别人发给其他人的消息。
4. **未读总数**：`GET /chat/unread` 返回 `Long`；好友列表的 `unread` 是每个好友的未读数。
5. **ID 序列化**：如果全局开启 `WRITE_NUMBERS_AS_STRINGS`，`fromId/toId` 也会变字符串；前端如果按数字比较会出问题。要么只对 `id` 注解 `ToStringSerializer`（当前做法），要么全局改并同步改前端；二选一，不要混。
6. **异常处理**：`ChatWsController` 除了 `ChatException`，建议加一个 `@MessageExceptionHandler(Exception.class)`，统一推 `/queue/errors`，不要把堆栈发给客户端。

**为什么**

- 消息落库是事实，推送是通知；先落库保证离线不丢。
- 未读状态用数据库字段最简单，规模大了再考虑 Redis 计数；当前单机/单表足够。
- `sync` 不标记已读，用户可能重复看到同一条，但比“没看到”好；客户端去重成本低。
- 已读更新必须带 `to_id` 条件，否则会把别人信箱里的消息标已读。

**参考 plus**

- 无；参考教程第 14 章和你的 STOMP 计划文档。

**验证**

1. A、B 好友；B 离线；A 发 3 条；`GET /chat/unread`（B）=3；`/chat/friends`（B）中 A 的 unread=3。
2. B 重连，`/app/chat.sync` 收到 3 条；未读数仍为 3。
3. B 打开会话，`PUT /chat/read/{A}`；未读变 0。
4. A 再发 1 条；B 在线收到，未读变 1。
5. 重复调用 `sync`，B 收到重复消息，但 `id` 相同，客户端可去重。
6. 非好友发送/历史都被拒绝。

### 8.5.5 单机边界与扩容

**你的文件**

- `OnlineUserRegistry`、`WebsocketConfig`、`ChatWsController`
- 部署配置（负载均衡/会话保持）

**现在**

- `OnlineUserRegistry` 是 JVM 内存；`SimpleBroker` 也是 JVM 内存。
- 单实例下一切正常；多实例时：
  - A 连在实例 1，B 连在实例 2，A 发给 B，实例 1 的 `convertAndSendToUser` 找不到 B 的 session，消息不会实时到达；
  - `/chat/friends` 的在线状态按实例各自判断，会显示错误。

**改成**

第一阶段明确接受单机限制：

- 只部署 1 个聊天实例，或网关按用户粘性把同一用户固定到同一实例；
- 文档和监控里写清楚“在线状态仅单机准确”；
- 不要用“多实例 + 共享 Redis”假装解决了消息路由，`SimpleBroker` 不会跨实例。

如果以后必须多实例，按下面顺序升级：

1. **外部消息代理**：`registry.enableStompBrokerRelay("/queue", "/topic")` 接 RabbitMQ/ActiveMQ，消息才能跨实例；
2. **共享在线状态**：Redis `chat:online:{userId}` + TTL 心跳，或 Redis Set 记录实例；
3. **会话粘性**：握手和后续帧尽量落在同一实例，减少 broker relay 的压力；
4. **压测**：多实例下验证 A→B、A→B 多标签页、断线重连、broker 宕机。

**为什么**

- 聊天是“用户到用户”的实时路由，和秒杀的“无状态 HTTP”不同；没有跨实例 broker，扩容只会制造“消息随机丢失”的假象。
- 先接受限制、写清楚，比上线后才发现 B 收不到消息要好。

**参考 plus**

- 无；这是你的聊天架构决策。

**验证**

单实例：

- A、B 两个 STOMP 客户端，互发消息，实时收到。

双实例（预期失败，用于确认边界）：

- 启动 8081、8082 两个实例；
- A 连 8081，B 连 8082；
- A 发消息，B 收不到；`/chat/friends` 在线状态不准确；
- 这不是 bug，是当前架构边界；按上面的升级路径解决。

## 8.6 本章验收清单

**你的文件**

- 本章 8.1~8.5 新增和修改的全部文件，以及 `docs/upgrade-draft/08-extras.md` 本身。

**现在**

- 功能已按章节实现，但还没有一份可以逐项打勾的验收单；容易出现“代码写了，没验证”的假完成。

**改成**

按下面的清单逐项验收，每项都要有 Redis/DB/Kafka 或日志证据：

- [ ] 订阅：SET/ZSET/HASH 三个 key 存在，重复订阅幂等，取消不降级 SUCCESS。
- [ ] 自动发券：取消订单/增加库存后，队列最早用户能自动拿到券，Kafka 消息 `autoIssue=true`。
- [ ] 延迟提醒：开抢前 2 分钟触发，重复提醒被去重，重启后消息不丢。
- [ ] Top 买家：下单 +1、取消 -1，最近 30 天并集正确。
- [ ] 等级：`level` 是 0~9 的整数，等级集合与实际等级一致，秒杀前校验生效。
- [ ] 对账：trace log、router、reconcile log 三者能对上；孤儿扣减能被清理；重复日志能标异常。
- [ ] 补偿：回滚失败写入 `tb_rollback_failure_log`，补偿任务能重试。
- [ ] 聊天：好友校验、历史分页、未读/已读、离线同步、单机在线状态全部验证通过。
- [ ] 失败矩阵至少跑通 7 条，且有 Redis/DB/Kafka 三侧证据。

**为什么**

- 这一章的改动跨 Redis、MySQL、Kafka、WebSocket，任何一项“看起来对”都不等于“真的对”；验收单强制留下证据。
- 清单也是上线前的最后一道检查，避免把未验证的功能带进生产。

**参考 plus**

- 教程第 15 章；plus 没有完整验收单，本章按实际链路补齐。

**验证**

按清单逐项执行，把证据（命令输出、SQL 结果、截图/日志行）贴到发布记录；全部打勾才算本章完成。
