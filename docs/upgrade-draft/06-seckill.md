# 6. 券 + 秒杀 + 订单

> 目标：把你现在的「Redis 库存 + Redis Stream 异步落单」升级成「令牌/限流 + Lua 原子扣减 + Kafka + DB 事务 + 路由/对账 + 失败补偿」。
>
> 前置：第 2 章（Boot3/Jakarta）、第 4 章（RedisCache、雪花 ID、锁）。如果你还在 Boot 2.6.2，把所有 `jakarta.*` 换回 `javax.*` 即可，逻辑不变。
>
> 参考：`D:\java-project\xaingmu\hmdp-plus`（只读）。本章所有 plus 代码都标了真实路径，方便对照。

---

## 6.0 本章要做什么

一句话：**把「请求线程只碰 Redis」和「落库交给后台」这两件事，从「Redis Stream 单线程自己扛」换成「Kafka 解耦 + 明确的事务边界 + 可对账的补偿」。**

升级后的链路：

```text
① GET  /voucher-order/seckill/token/{voucherId}
      限流 → 发一次性令牌（Redis，30s）

② POST /voucher-order/seckill/{voucherId}?accessToken=xxx
      限流 → 令牌原子消费 → Lua 原子扣减（库存/一人一单/流水）
      → 发 Kafka → 立即返回 orderId

③ Kafka Consumer（手动 ACK）
      延迟检查 → DB 事务：查重 → 扣库存 → 写订单 → 写路由 → 写对账日志
      成功：ACK；失败/超时：回滚 Redis + 写恢复流水 + ACK/重试

④ 查询 / 取消
      订单按 orderId 查（Redis 缓存 → 路由表 → 订单表）
      取消：DB 事务（状态+库存+流水）→ 回滚 Redis → 通知订阅者

⑤ 对账任务
      Redis 扣减流水 vs DB 订单/对账日志，补齐/标记/删除脏库存
```

先记住三个原则，后面所有代码都围绕它们：

1. **Redis 只负责“抢资格”，DB 才是最终真相。** Redis 库存错了可以重建，DB 订单错了就是事故。
2. **每一次 Redis 扣减都必须有一条流水（trace log）**，否则出了事没法对账。
3. **Kafka 是至少一次（at-least-once）**，消费端必须幂等；不要假设消息只来一次。

### 代码约定（先看，省得后面疑惑）

- 你的 `Result` 现在是**非泛型**类（`com.hmdp.dto.Result`），本章代码按原样用 `Result`；plus 用的是 `Result<T>`，别混。
- 你的项目没有统一的 `BizException`/`BaseCode`，本章用 `BizException` 占位。落地时换成你自己的异常 + 错误码，或者新增一个最小枚举：

  ```java
  public class BizException extends RuntimeException {
      public BizException(String message) { super(message); }
  }
  ```

- 你的 `WebExceptionAdvice` 现在把所有 `RuntimeException` 都变成“服务器异常”。加了 `BizException` 后，记得补一个 handler，否则“库存不足/请求频繁”全变成“服务器异常”：

  ```java
  @ExceptionHandler(BizException.class)
  public Result handleBizException(BizException e) {
      return Result.fail(e.getMessage());
  }
  ```

- 代码里的 `redisCache`、`snowflakeIdGenerator`、`routerService`、`reconcileLogService` 都是“第 4 章/本章新增”的 Bean，省略了 `@Resource` 注入那几行。你的实际类里补上即可。
- 本章按 **Boot3 + Spring Kafka 3.x** 写。如果你还在 Boot2（Spring Kafka 2.8），`KafkaTemplate.send` 返回的是 `ListenableFuture`，没有 `whenComplete`，要用 `addCallback`；建议先把 Boot3 升完再照抄本章。
- 所有 `jakarta.*` 注解按 Boot3 写；还在 Boot2 就换 `javax.*`。

### 6.0.1 plus 参考文件索引

后面正文用简称，完整路径在这里：

| plus 文件 | 作用 |
|---|---|
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` | 发券、库存预热、订阅、库存调整 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` | 秒杀、创建订单、查询、取消、自动发券 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/SeckillVoucherServiceImpl.java` | 券缓存、库存加载、DB 回滚库存 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/lua/SeckillVoucherOperate.java` | Lua 执行器 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/lua/SeckillVoucherDomain.java` | Lua 返回模型 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/lua/SeckillVoucherRollBackOperate.java` | 回滚 Lua 执行器 |
| `hmdp-plus/hmdp-core-service/src/main/resources/lua/seckillVoucher.lua` | 扣减脚本 |
| `hmdp-plus/hmdp-core-service/src/main/resources/lua/seckillVoucherRollBack.lua` | 回滚脚本 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/kafka/producer/SeckillVoucherProducer.java` | Kafka 生产者 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` | Kafka 消费者（手动 ACK） |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/kafka/message/SeckillVoucherMessage.java` | 消息体 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/kafka/redis/RedisVoucherData.java` | Redis 回滚 + 重试 + 失败落库 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderRouterServiceImpl.java` | 订单路由 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherReconcileLogServiceImpl.java` | 对账流水 |
| `hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/ReconciliationTaskServiceImpl.java` | 对账任务 |
| `hmdp-plus/hmdp-mq-framework/hmdp-mq-producer-framework/src/main/java/org/javaup/AbstractProducerHandler.java` | 生产者抽象 |
| `hmdp-plus/hmdp-mq-framework/hmdp-mq-consumer-framework/src/main/java/org/javaup/consumer/AbstractConsumerHandler.java` | 消费者抽象 |
| `hmdp-plus/hmdp-mq-framework/hmdp-mq-common-framework/src/main/java/org/javaup/message/MessageExtend.java` | 消息包装 |
| `hmdp-plus/hmdp-redis-tool-framework/hmdp-redis-rate-limit-framework/src/main/java/org/javaup/service/impl/SeckillAccessTokenServiceImpl.java` | 访问令牌 |
| `hmdp-plus/hmdp-redis-tool-framework/hmdp-redis-rate-limit-framework/src/main/java/org/javaup/execute/RedisRateLimitHandler.java` | 限流入口 |
| `hmdp-plus/hmdp-core-service/src/main/resources/application.yml` | Kafka 手动 ACK 配置 |
| `hmdp-plus/sql/hmdp_1.sql` | 表结构 |

---

## 6.1 先给现状做一次体检

### 6.1.1 你的文件与职责

| 文件 | 现在干什么 | 问题级别 |
|---|---|---|
| `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java` | 发券、写秒杀库存到 Redis | 中 |
| `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` | Lua 扣减 + Redis Stream 生产/消费 + 落库 | **高** |
| `src/main/resources/seckill.lua` | 扣库存、一人一单、XADD | **高** |
| `src/main/java/com/hmdp/controller/VoucherController.java` | 发券、券列表 | 低 |
| `src/main/java/com/hmdp/controller/VoucherOrderController.java` | 只有一个秒杀接口 | 中 |
| `src/main/java/com/hmdp/service/impl/SeckillVoucherServiceImpl.java` | 空壳 `ServiceImpl` | 低 |
| `src/main/java/com/hmdp/entity/SeckillVoucher.java` | 主键是 `voucher_id`，没有 `init_stock` | 中 |
| `src/main/java/com/hmdp/entity/VoucherOrder.java` | 没有 `reconciliation_status` | 中 |
| `src/main/java/com/hmdp/utils/RedisIdWorker.java` | 基于 Redis 自增的订单 ID | 低（可换雪花） |

### 6.1.2 现在的链路（照代码画）

```text
VoucherOrderController.seckillVoucher
  └─ VoucherOrderServiceImpl.seckillVoucher
       ├─ userId = UserHolder.getUser().getId()
       ├─ orderId = redisIdWorker.nextId("order")
       ├─ proxy = AopContext.currentProxy()        // ← 写进成员变量，给消费线程用
       ├─ redis.execute(seckill.lua, voucherId, userId, orderId)
       │     ├─ get  seckill:stock:{voucherId}
       │     ├─ sismember seckill:order:{voucherId} userId
       │     ├─ incrby -1 / sadd
       │     └─ XADD stream.orders * userId voucherId id
       └─ return Result.ok()

后台单线程 VoucherOrderHandler（@PostConstruct 启动）
  ├─ XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >
  ├─ BeanUtil.fillBeanWithMap → VoucherOrder
  ├─ handleVoucherOrder
  │    ├─ RLock lock:order:{userId}.tryLock()
  │    └─ proxy.createVoucherOrder(order)   // @Transactional
  │         ├─ count(user_id, voucher_id) > 0 → return
  │         ├─ UPDATE stock = stock - 1 WHERE stock > 0
  │         └─ INSERT tb_voucher_order
  └─ XACK stream.orders g1 {id}
       异常 → handlerPendingList()
```

### 6.1.3 必须先修的 9 个问题

这几条不是“代码风格”，是会直接导致**丢单、超卖、库存被吃掉、消费线程卡死**的硬伤。

| # | 位置 | 问题 | 后果 |
|---|---|---|---|
| 1 | `VoucherOrderServiceImpl:132` | 从未 `XGROUP CREATE`，冷启动时 group 不存在 | `XREADGROUP` 抛 `NOGROUP`，消费者永远起不来 |
| 2 | `VoucherOrderServiceImpl:178-209` | `handlerPendingList()` 在 `while(true)` 里 catch 后 `sleep(20)` 继续 | 一条毒消息/NOGROUP 就让线程死循环，正常消费停摆 |
| 3 | `VoucherOrderServiceImpl:199` | `acknowledge("s1", ...)` 流名写错 | XACK 对不存在的 key 返回 0，pending 永远清不掉 |
| 4 | `VoucherOrderServiceImpl:137` | `proxy` 是成员变量，请求线程写、消费线程读 | 消费线程可能读到 null 或别的请求的代理；事务/锁行为不可控 |
| 5 | `VoucherOrderServiceImpl:222` | `lock.tryLock()` 无等待，失败直接 `return`，随后仍 `ACK` | 锁竞争时消息被确认但订单没建，**丢单** |
| 6 | `VoucherOrderServiceImpl:233` | `unlock()` 不判断 `isHeldByCurrentThread()` | 锁过期后 unlock 抛 `IllegalMonitorStateException`，消息进 pending |
| 7 | `VoucherOrderServiceImpl:197` | pending 分支直接 `createVoucherOrder(...)`，自调用绕过代理 | **没有事务**；且没拿用户锁，重复建单窗口 |
| 8 | `VoucherOrderServiceImpl:322-326` | DB 扣库存失败只 `return`，不抛异常 | 消费者当成成功 ACK，Redis 已扣、DB 没单，**库存被吃掉** |
| 9 | `VoucherOrderServiceImpl:102` + `seckill.lua:33` | 单线程消费 + Stream 从不 `XTRIM` | 吞吐被 DB 串行化锁死；Stream 无限增长 |

外加两个隐藏坑：

- `seckill.lua` 把 key 写死在脚本里（`'seckill:stock:' .. voucherId`），Java 侧又用 `RedisConstants.SECKILL_STOCK_KEY` 拼，两边一旦改前缀就**静默错位**；而且没有 hash tag，上 Redis Cluster 直接 `CROSSSLOT`。
- `seckill:order:{voucherId}` 这个 Set **没有 TTL**，券过期后永久占内存；`seckill:stock:{voucherId}` 在 `VoucherServiceImpl` 里也没设 TTL。

这 9 条修完，链路的“正确性”才成立；至于“性能”，那是 Kafka 和多线程消费者的事。

---

## 6.2 表结构：先加列、加两张表

> **你的文件**：`src/main/java/com/hmdp/entity/SeckillVoucher.java`、`VoucherOrder.java`、`mapper/SeckillVoucherMapper.java`
> **现在**：`tb_seckill_voucher` 主键是 `voucher_id`，没有初始库存/人群字段；`tb_voucher_order` 没有对账状态；没有路由表和对账日志表。
> **改成**：加 `init_stock`（可选加 `allowed_levels`/`min_level`）、`tb_voucher_order.reconciliation_status`、新表 `tb_voucher_order_router`、`tb_voucher_reconcile_log`。
> **为什么**：Kafka 异步落单后，你必须能回答三个问题：这单落没落？库存扣没扣？出了问题拿什么修？这三张表就是答案。
> **参考 plus**：`hmdp-plus/sql/hmdp_1.sql`（`tb_voucher_order_*`、`tb_voucher_order_router_*`、`tb_voucher_reconcile_log_*`）、`hmdp-plus/hmdp-core-service/src/main/java/org/javaup/entity/*`。
> **验证**：`SHOW CREATE TABLE` 三张表；插一条券，`stock` 与 `init_stock` 相等。

### 6.2.1 `tb_seckill_voucher`

plus 把主键从 `voucher_id` 改成了自增 `id`，`voucher_id` 加唯一键。**你不用照抄**：你的项目还没分片，保留 `voucher_id` 做主键最省事，只加业务字段。

```sql
ALTER TABLE tb_seckill_voucher
    ADD COLUMN init_stock INT NOT NULL DEFAULT 0 COMMENT '初始库存' AFTER voucher_id,
    ADD COLUMN allowed_levels VARCHAR(64) DEFAULT NULL COMMENT '允许参与的会员等级，逗号分隔' AFTER stock,
    ADD COLUMN min_level INT DEFAULT NULL COMMENT '最低会员等级';

-- 老数据把当前库存当初始库存
UPDATE tb_seckill_voucher SET init_stock = stock WHERE init_stock = 0;
```

如果你偏要跟 plus 一致（自增 `id` + `voucher_id` 唯一键），迁移顺序必须是：

```sql
ALTER TABLE tb_seckill_voucher DROP PRIMARY KEY;
ALTER TABLE tb_seckill_voucher
    ADD COLUMN id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST;
ALTER TABLE tb_seckill_voucher ADD UNIQUE KEY uk_voucher_id (voucher_id);
```

否则 MySQL 不允许一张表两个自增列。**建议别折腾**，`voucher_id` 做主键完全够用。

实体只加字段，主键不动：

```java
// com.hmdp.entity.SeckillVoucher
@TableId(value = "voucher_id", type = IdType.INPUT)
private Long voucherId;
private Integer initStock;
private String allowedLevels;
private Integer minLevel;
```

### 6.2.2 `tb_voucher_order`

```sql
ALTER TABLE tb_voucher_order
    ADD COLUMN reconciliation_status TINYINT NOT NULL DEFAULT 1
        COMMENT '对账状态：1待处理；2异常；3不一致；4一致',
    ADD KEY idx_user_voucher (user_id, voucher_id),
    ADD KEY idx_voucher_status (voucher_id, status);
```

“一人一单”最终要靠 DB 兜底。但**不要**直接加 `UNIQUE(user_id, voucher_id)`——用户取消后要能再买，唯一键会挡死。用生成列只约束“有效订单”：

```sql
ALTER TABLE tb_voucher_order
    ADD COLUMN active_flag TINYINT
        GENERATED ALWAYS AS (IF(status = 1, 1, NULL)) STORED,
    ADD UNIQUE KEY uk_user_voucher_active (user_id, voucher_id, active_flag);
```

MySQL 唯一索引允许多个 `NULL`，所以同一用户同一张券可以有多条已取消记录，但只能有一条 `status = 1` 的记录。**前提**：你的 `status = 1` 必须表示“有效/正常”。如果你坚持老的“1 未支付、4 已取消”，把条件改成 `IF(status IN (1,2,3), 1, NULL)` 之类，先想清楚状态机再动手。

> 执行提示：`STORED` 生成列会重建表，大表挑低峰期做；加唯一索引前先清历史重复数据，否则 `ALTER` 直接失败：
>
> ```sql
> SELECT user_id, voucher_id, COUNT(*) c
> FROM tb_voucher_order WHERE status = 1
> GROUP BY user_id, voucher_id HAVING c > 1;
> ```

### 6.2.3 路由表

```sql
CREATE TABLE tb_voucher_order_router (
    id          BIGINT       NOT NULL COMMENT '主键',
    order_id    BIGINT       NOT NULL COMMENT '订单id',
    user_id     BIGINT UNSIGNED NOT NULL COMMENT '用户id',
    voucher_id  BIGINT UNSIGNED NOT NULL COMMENT '代金券id',
    create_time TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_order_id (order_id),
    KEY idx_user_voucher (user_id, voucher_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT ='秒杀订单路由';
```

你可能会问：订单表主键就是 `order_id`，为什么还要路由表？

- 现在（单库）：确实冗余，但它是**未来的分片键映射**。一旦 `tb_voucher_order` 按 `user_id` 分片，`WHERE id = orderId` 就不知道去哪个分片；路由表告诉你 `orderId → userId`。
- 顺带解决“异步落单后按 orderId 查不到”的窗口：路由表和订单在**同一个事务**里写，查到路由就说明订单已落库。
- plus 的 DDL 只给了主键，没有 `uk_order_id`；建议你加上，重复消费时多一层保护。

### 6.2.4 对账日志表

```sql
CREATE TABLE tb_voucher_reconcile_log (
    id                    BIGINT       NOT NULL COMMENT '主键',
    order_id              BIGINT       NOT NULL COMMENT '订单id',
    user_id               BIGINT UNSIGNED NOT NULL COMMENT '用户id',
    voucher_id            BIGINT UNSIGNED NOT NULL COMMENT '代金券id',
    message_id            VARCHAR(64)  DEFAULT NULL COMMENT 'Kafka消息id',
    detail                VARCHAR(1024) DEFAULT NULL COMMENT '说明',
    before_qty            INT          DEFAULT NULL COMMENT '变更前库存',
    change_qty            INT          DEFAULT NULL COMMENT '变更数量',
    after_qty             INT          DEFAULT NULL COMMENT '变更后库存',
    trace_id              BIGINT       DEFAULT NULL COMMENT '追踪id',
    log_type              INT          DEFAULT '-1' COMMENT '-1扣减；1恢复',
    business_type         INT          DEFAULT '1' COMMENT '1成功；2超时；3失败；4取消',
    reconciliation_status INT          NOT NULL DEFAULT 1 COMMENT '1待处理；2异常；3不一致；4一致',
    create_time           TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time           TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_order_id (order_id),
    KEY idx_trace_id (trace_id),
    KEY idx_message_id (message_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT ='秒杀对账日志';
```

实体别忘 `@Accessors(chain = true)`，本章代码大量用链式 set：

```java
@Data
@Accessors(chain = true)
@TableName("tb_voucher_order_router")
public class VoucherOrderRouter {
    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    private Long orderId;
    private Long userId;
    private Long voucherId;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}

@Data
@Accessors(chain = true)
@TableName("tb_voucher_reconcile_log")
public class VoucherReconcileLog {
    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    private Long orderId;
    private Long userId;
    private Long voucherId;
    private String messageId;
    private String detail;
    private Integer beforeQty;
    private Integer changeQty;
    private Integer afterQty;
    private Long traceId;
    private Integer logType;
    private Integer businessType;
    private Integer reconciliationStatus;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
```

两个枚举照 plus 抄就行：

```java
public enum LogType {
    DEDUCT(-1, "扣减"), RESTORE(1, "恢复");
    // getCode()/getMsg()
}

public enum BusinessType {
    SUCCESS(1, "创建订单成功"),
    TIMEOUT(2, "创建订单超时"),
    FAIL(3, "创建订单失败"),
    CANCEL(4, "主动取消");
}
```

### 6.2.5 订单状态：先统一语义，再写代码

这是最容易埋雷的地方。你现在 `VoucherOrder` 的注释是：

```text
1：未支付；2：已支付；3：已核销；4：已取消；5：退款中；6：已退款
```

plus 只有两个状态：

```text
1：正常；2：已取消
```

秒杀链路里只关心“这单占不占库存、算不算一人一单”。**建议**：

- 秒杀订单先只用一个 `OrderStatus`：`NORMAL(1)`、`CANCEL(2)`；
- 老的支付/核销/退款状态先别动，等支付模块上线再扩展；
- 生成列 `active_flag` 的条件必须和这个枚举一致。

如果你不想动老数据，就保留 `4 = 已取消`，把 plus 代码里的 `OrderStatus.CANCEL.getCode()` 换成 `4`。**选一个，全项目统一**，别一半 2 一半 4。

---

## 6.3 `VoucherServiceImpl`：发券与库存预热

> **你的文件**：`src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`
> **现在**：`addSeckillVoucher` 在 `@Transactional` 里 `save(voucher)` → `save(seckillVoucher)` → `redis.set(stock)`，Redis 没 TTL。
> **改成**：DB 写完后 `afterCommit` 再写 Redis；库存 key 带 TTL（到活动结束 + 1 天）；补一个 `loadVoucherStock(voucherId)` 做懒加载。
> **为什么**：现在的顺序是“DB 还没提交，Redis 已经有库存”。如果 DB 回滚，Redis 会留下一个不存在的券的库存；如果 Redis 写失败，DB 事务回滚（这个还算对）。更常见的是 Redis 重启/被清空，库存 key 没了，而你的 Lua 把“key 不存在”判成“库存不足”，整个活动直接废掉。
> **参考 plus**：`hmdp-plus/hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 的 `doAddSeckillVoucherV2`、`hmdp-plus/.../SeckillVoucherServiceImpl.java` 的 `loadVoucherStock`。
> **验证**：发一张券，`redis-cli TTL seckill:stock:{id}` 应等于“到结束时间 + 86400 秒”；`redis-cli DEL` 掉库存 key 后再秒杀，应自动从 DB 重新加载，而不是报“库存不足”。

### 6.3.1 现在的问题

```java
@Override
@Transactional
public void addSeckillVoucher(Voucher voucher) {
    save(voucher);
    SeckillVoucher seckillVoucher = new SeckillVoucher();
    // ...
    seckillVoucherService.save(seckillVoucher);

    String key = RedisConstants.SECKILL_STOCK_KEY;
    redis.opsForValue().set(key + voucher.getId(), voucher.getStock().toString());
}
```

三个问题：

1. Redis 写在事务里，**不在事务内**。事务回滚了 Redis 不会回滚。
2. 没有 TTL。券结束半年了，`seckill:stock:*` 还躺在 Redis 里。
3. 没有 `init_stock`，后面“加库存/恢复库存”没有基准值。

### 6.3.2 改成：事务提交后再写 Redis

```java
@Override
@Transactional(rollbackFor = Exception.class)
public void addSeckillVoucher(Voucher voucher) {
    save(voucher);

    SeckillVoucher seckillVoucher = new SeckillVoucher()
            .setVoucherId(voucher.getId())
            .setInitStock(voucher.getStock())
            .setStock(voucher.getStock())
            .setBeginTime(voucher.getBeginTime())
            .setEndTime(voucher.getEndTime());
    seckillVoucherService.save(seckillVoucher);

    // 事务提交后再动 Redis：DB 是真相，Redis 只是投影
    long ttlSeconds = ttlUntilEnd(seckillVoucher.getEndTime());
    String stockKey = RedisKey.seckillStock(voucher.getId());
    TransactionSynchronizationManager.registerSynchronization(
            new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    redis.opsForValue().set(
                            stockKey,
                            String.valueOf(seckillVoucher.getStock()),
                            Duration.ofSeconds(ttlSeconds));
                }
            });
}

private long ttlUntilEnd(LocalDateTime endTime) {
    long seconds = Duration.between(LocalDateTime.now(), endTime).getSeconds();
    // 活动结束后再多留 1 天，给对账任务收尾
    return Math.max(1L, seconds + Duration.ofDays(1).getSeconds());
}
```

如果你第 4 章已经做了 `RedisCache`/`RedisKey`，把 `redis.opsForValue()` 换成 `redisCache.set(...)`，把 key 换成 `RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK_TAG_KEY, voucherId)`。

### 6.3.3 补一个库存懒加载

Redis 被清、被重启、key 被误删，都不能让活动直接挂。每次秒杀前先保证库存 key 存在：

```java
// ISeckillVoucherService
void loadVoucherStock(Long voucherId);
```

```java
@Override
public void loadVoucherStock(Long voucherId) {
    String stockKey = RedisKey.seckillStock(voucherId);
    if (Boolean.TRUE.equals(redis.hasKey(stockKey))) {
        return;
    }
    RLock lock = redissonClient.getLock("lock:seckill:stock:" + voucherId);
    lock.lock();
    try {
        if (Boolean.TRUE.equals(redis.hasKey(stockKey))) {
            return;
        }
        SeckillVoucher sv = lambdaQuery()
                .eq(SeckillVoucher::getVoucherId, voucherId)
                .one();
        if (sv == null) {
            throw new BizException("秒杀券不存在");
        }
        redis.opsForValue().set(
                stockKey,
                String.valueOf(sv.getStock()),
                Duration.ofSeconds(ttlUntilEnd(sv.getEndTime())));
    } finally {
        if (lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }
}
```

plus 对应的是 `SeckillVoucherServiceImpl.loadVoucherStock`：先查 Redis，再拿 `@ServiceLock` 的读锁，双重检查后从 DB 回填。它还加了一层布隆过滤器，你的项目可以等第 5 章的布隆做完再接。

### 6.3.4 券详情缓存（可选，但建议做）

秒杀请求里需要 `beginTime / endTime / status` 来判断时间窗。每次都查 DB 会把秒杀接口打回原形：

```java
public SeckillVoucherFullModel queryByVoucherId(Long voucherId) {
    // 1. 本地缓存（可选，Caffeine）
    // 2. Redis：seckill:voucher:{voucherId}
    // 3. 布隆过滤器挡不存在
    // 4. 空值缓存挡穿透
    // 5. 加锁回源 DB，写回 Redis（TTL 到活动结束）
    // 6. 返回的模型里 stock 置空：库存只从 seckill:stock:{id} 读
}
```

`SeckillVoucherFullModel` 不是必须新建的类：把 `SeckillVoucher` 和 `Voucher.status/shopId` 拼起来就行。plus 单独建它，是为了把“缓存里该放的字段”和“数据库实体”分开，避免把 `stock` 这种高频变化的字段缓存进去。

plus 的 `queryByVoucherId` 就是这套：本地缓存 → Redis → 布隆 → 空值 → Redisson 锁 → DB。注意它最后 `seckillVoucherFullModel.setStock(null)`——**券详情里的库存是脏的，真实库存在单独的 key 里**，这个设计要学。

### 6.3.5 `VoucherController`：别再绕过 Service

**现在**：

```java
@PostMapping
public Result addVoucher(@RequestBody Voucher voucher) {
    voucherService.save(voucher);          // 直接调 IService.save
    return Result.ok(voucher.getId());
}
```

**改成**：

```java
@PostMapping
public Result addVoucher(@RequestBody Voucher voucher) {
    return Result.ok(voucherService.addVoucher(voucher));
}

@PostMapping("seckill")
public Result addSeckillVoucher(@RequestBody Voucher voucher) {
    return Result.ok(voucherService.addSeckillVoucher(voucher));
}
```

（如果你想跟 plus 一样做参数校验，再引入 `VoucherDTO`/`SeckillVoucherDTO`；先把 Controller 从 `save()` 里拔出来更重要。）

`IVoucherService` 补一个方法：

```java
Long addVoucher(Voucher voucher);
```

实现里做 `save(voucher)` + 布隆 `add`（有就加，没有先空着）。

**为什么**：`save()` 只写一张表，绕过了：参数校验、布隆过滤器 `add`、秒杀库存初始化、缓存失效。plus 的 `VoucherController.addVoucher` 调的是 `voucherService.addVoucher(voucherDto)`，而 `VoucherServiceImpl.addVoucher` 里做了 ID 生成 + `save` + `bloomFilterHandlerFactory.get(...).add(...)`。你现在项目里没有布隆，至少也要把“发券”和“发秒杀券”的差异收进 Service，Controller 只做参数转换。

**参考 plus**：`hmdp-plus/hmdp-core-service/src/main/java/org/javaup/controller/VoucherController.java`、`VoucherServiceImpl.addVoucher/addSeckillVoucher`。

**验证**：发一张普通券，`tb_voucher` 有记录、`tb_seckill_voucher` 没有；发一张秒杀券，两张表都有，Redis 库存 key 存在且 TTL 正确。

plus 的 `VoucherServiceImpl` 还有两个方法本章不展开：

- `updateSeckillVoucher`：改标题/时间/状态，然后发缓存失效消息（依赖第 5 章的缓存失效）；
- `updateSeckillVoucherStock`：改 `init_stock`，同步 Redis 库存，并在加库存后触发“自动发给最早订阅者”（依赖第 8 章的订阅）。

你先把“发券 + 库存预热 + 懒加载”做对，运营后台的改券/加库存可以后补。

---

## 6.4 访问令牌 + 限流

> **你的文件**：`src/main/java/com/hmdp/controller/VoucherOrderController.java`、新增 `service/SeckillAccessTokenService`、新增 `service/SeckillRateLimitService`
> **现在**：`POST /voucher-order/seckill/{id}` 裸奔，谁都能打；没有令牌、没有限流、没有防重放。
> **改成**：拆成两个接口——先 `GET .../seckill/token/{id}` 拿一次性令牌，再 `POST .../seckill/{id}?accessToken=xxx` 下单；两个接口都过限流。
> **为什么**：秒杀最贵的是“打到 Redis/DB 的那一下”。令牌把“想买的人”和“能下单的人”分开：令牌接口可以慢慢限流，下单接口只认令牌；令牌一次性消费，脚本重放也没用。
> **参考 plus**：`hmdp-plus/hmdp-core-service/src/main/java/org/javaup/controller/VoucherOrderController.java`、`hmdp-plus/hmdp-redis-tool-framework/hmdp-redis-rate-limit-framework/.../SeckillAccessTokenServiceImpl.java`、`.../lua/seckill_access_token.lua`、`.../execute/RedisRateLimitHandler.java`。
> **验证**：同一个令牌连用两次，第二次必须失败；1 秒内对同一用户发 100 次请求，超过阈值的返回“请求过于频繁”。

### 6.4.1 令牌：SETNX 发，Lua 原子消费

```java
@Service
public class SeckillAccessTokenService {

    @Value("${seckill.access-token.enabled:true}")
    private boolean enabled;

    @Value("${seckill.access-token.ttl-seconds:30}")
    private long ttlSeconds;

    @Resource
    private StringRedisTemplate redis;

    private static final DefaultRedisScript<Long> CONSUME_SCRIPT;

    static {
        CONSUME_SCRIPT = new DefaultRedisScript<>();
        CONSUME_SCRIPT.setLocation(new ClassPathResource("lua/seckill_access_token.lua"));
        CONSUME_SCRIPT.setResultType(Long.class);
    }

    public boolean isEnabled() {
        return enabled;
    }

    public String issue(Long voucherId, Long userId) {
        String key = tokenKey(voucherId, userId);
        String token = IdUtil.simpleUUID();
        Boolean ok = redis.opsForValue()
                .setIfAbsent(key, token, Duration.ofSeconds(ttlSeconds));
        if (Boolean.TRUE.equals(ok)) {
            return token;
        }
        // 已存在就返回旧的：同一用户 30 秒内重复点“抢”，不该给多张令牌
        String old = redis.opsForValue().get(key);
        return old != null ? old : token;
    }

    public boolean consume(Long voucherId, Long userId, String token) {
        if (token == null || token.isBlank()) {
            return false;
        }
        Long r = redis.execute(
                CONSUME_SCRIPT,
                Collections.singletonList(tokenKey(voucherId, userId)),
                token);
        return r != null && r == 1L;
    }

    private String tokenKey(Long voucherId, Long userId) {
        return "seckill:access:token:{" + voucherId + "}:" + userId;
    }
}
```

```lua
-- resources/lua/seckill_access_token.lua
-- KEYS[1] = seckill:access:token:{voucherId}:{userId}
-- ARGV[1] = 客户端传来的 token
local val = redis.call('get', KEYS[1])
if val == ARGV[1] then
    return redis.call('del', KEYS[1])   -- 原子“比较并删除”，天然防重放
end
return 0
```

plus 的 `SeckillAccessTokenServiceImpl` 多了一层 `isEnabled()` 开关和 Micrometer 计数；逻辑一样：`setIfAbsent` 发令牌，Lua `GET+DEL` 消费。

### 6.4.2 限流：先做“固定窗口”，再演进

plus 的限流是完整的：IP + 用户双维度、滑动窗口/令牌桶可切换、超阈值封禁、白名单、事件回调。你不需要一次做完，先上一个**固定窗口**版本，把口子收住：

```java
@Service
public class SeckillRateLimitService {

    @Resource
    private StringRedisTemplate redis;

    private static final DefaultRedisScript<Long> LIMIT_SCRIPT;

    static {
        LIMIT_SCRIPT = new DefaultRedisScript<>();
        LIMIT_SCRIPT.setLocation(new ClassPathResource("lua/rate_limit_fixed.lua"));
        LIMIT_SCRIPT.setResultType(Long.class);
    }

    /**
     * @param scene  token / order，两套阈值
     * @param max    窗口内最大次数
     * @param window 窗口毫秒数
     */
    public void check(Long voucherId, Long userId, String scene, int max, long window) {
        String key = "seckill:limit:" + scene + ":{" + voucherId + "}:" + userId;
        Long ok = redis.execute(
                LIMIT_SCRIPT,
                Collections.singletonList(key),
                String.valueOf(max),
                String.valueOf(window));
        if (ok == null || ok == 0L) {
            throw new BizException("请求过于频繁，请稍后再试");
        }
    }
}
```

```lua
-- resources/lua/rate_limit_fixed.lua
-- KEYS[1] 计数 key
-- ARGV[1] 阈值  ARGV[2] 窗口毫秒
local current = redis.call('incr', KEYS[1])
if current == 1 then
    redis.call('pexpire', KEYS[1], ARGV[2])
end
if current > tonumber(ARGV[1]) then
    return 0
end
return 1
```

如果这个 key 可能被别的路径创建（没有 TTL），把 `current == 1` 换成 `redis.call('pttl', KEYS[1]) < 0`，避免“永远不过期”。

固定窗口有“边界双倍流量”问题（59.9s 和 60.1s 各打满一次）。要更平滑就上滑动窗口或令牌桶：

- plus 的 `rateLimitSliding.lua`：ZSET 存时间戳，`ZREMRANGEBYSCORE` 清旧记录，`ZCARD` 判断；
- plus 的 `tokenBucket.lua`：HASH 存 `tokens/last_ms`，按时间补充令牌；
- 入口在 `RedisRateLimitHandler.execute(voucherId, userId, scene)`，`RateLimitScene.ISSUE_TOKEN` 和 `SECKILL_ORDER` 两套阈值。

建议阈值（先拍脑袋，压测再调）：

| 场景 | 维度 | 阈值 |
|---|---|---|
| 发令牌 | 用户 | 5 次 / 10 秒 |
| 发令牌 | IP | 50 次 / 10 秒 |
| 下单 | 用户 | 3 次 / 5 秒 |
| 下单 | IP | 30 次 / 5 秒 |

### 6.4.3 Controller 改造

**现在**：

```java
@PostMapping("seckill/{id}")
public Result seckillVoucher(@PathVariable("id") Long voucherId) throws InterruptedException {
    return voucherService.seckillVoucher(voucherId);
}
```

**改成**：

```java
@RestController
@RequestMapping("/voucher-order")
@RequiredArgsConstructor
public class VoucherOrderController {

    private final IVoucherOrderService voucherOrderService;
    private final SeckillAccessTokenService accessTokenService;
    private final SeckillRateLimitService rateLimitService;

    @GetMapping("/seckill/token/{id}")
    public Result issueToken(@PathVariable("id") Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        rateLimitService.check(voucherId, userId, "token", 5, 10_000);
        return Result.ok(accessTokenService.issue(voucherId, userId));
    }

    @PostMapping("/seckill/{id}")
    public Result seckill(@PathVariable("id") Long voucherId,
                          @RequestParam(name = "accessToken", required = false) String accessToken) {
        Long userId = UserHolder.getUser().getId();
        rateLimitService.check(voucherId, userId, "order", 3, 5_000);
        if (accessTokenService.isEnabled() && !accessTokenService.consume(voucherId, userId, accessToken)) {
            return Result.fail("令牌校验失败或已失效");
        }
        return voucherOrderService.seckillVoucher(voucherId);
    }
}
```

注意：

- `UserHolder` 是 `ThreadLocal`，**只能在请求线程用**。Kafka 消费线程里 `UserHolder.getUser()` 一定是 `null`，消费者必须从消息体拿 `userId`。
- 令牌接口用 `GET` 是为了能走缓存/网关；如果你担心语义，用 `POST` 也行，但要保证幂等（`setIfAbsent` 已经保证了）。
- 把 `throws InterruptedException` 从 Controller 上删掉。业务方法不该把中断异常甩给 MVC。

---

## 6.5 Lua 原子扣减

> **你的文件**：`src/main/resources/seckill.lua`、`src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`
> **现在**：脚本里 `get → sismember → incrby → sadd → XADD`，返回 1/2，没有时间窗、没有状态、没有流水、key 写死。
> **改成**：`KEYS` 传 key（带 hash tag），`TIME` 判时间窗，校验状态，扣减后写 `seckill:trace:log:{voucherId}`，返回 JSON（code + before/deduct/after）。
> **为什么**：Lua 保证“查库存 + 查重 + 扣减 + 记用户 + 记流水”原子；返回数量是为了让 Kafka 消息带上 `beforeQty/afterQty`，回滚和对账才有依据。
> **参考 plus**：`hmdp-plus/hmdp-core-service/src/main/resources/lua/seckillVoucher.lua`、`.../lua/SeckillVoucherOperate.java`、`.../lua/SeckillVoucherDomain.java`。
> **验证**：`redis-cli --eval` 直接跑脚本，分别构造“未开始/已结束/下架/库存 0/重复下单/正常”六种输入，返回码必须对得上。

### 6.5.1 旧脚本逐行看

```lua
local stock = redis.call('get', stockKey)
if (stock == false or stock == nil or tonumber(stock) <= 0) then
    return 1
end
```

- `get` 不存在返回 `false`，这里判了，安全。plus 的**旧版**脚本写成 `tonumber(redis.call('get', stockKey)) <= 0`，key 不存在时 `tonumber(false) = nil`，`nil <= 0` 直接抛 Lua 错误——别抄那一版。
- 只判“库存 ≤ 0”，没判时间窗和券状态。活动没开始也能抢，下架了也能抢。

```lua
if (redis.call('sismember', orderKey, userId) == 1) then
    return 2
end
```

- 一人一单只在 Redis。Redis 被清空/扩容丢 key，就失效；必须有 DB 兜底。
- `orderKey` 没有 TTL，永久占内存。

```lua
redis.call('incrby', stockKey, -1)
redis.call('sadd', orderKey, userId)
redis.call('xadd', 'stream.orders', '*', 'userId', userId, ...)
return 0
```

- `XADD` 在 Lua 里，和扣减原子——这是 Redis Stream 方案**唯一**比 Kafka 强的地方（后面会讲代价）。
- Stream 没有 `MAXLEN`，无限增长。
- 返回 `0/1/2`，调用方只能区分“库存不足/重复”，其他错误全被压扁。
- 所有 key 都是脚本内字面量，Java 侧无法参与命名；上 Cluster 直接 `CROSSSLOT`。

### 6.5.2 新脚本

```lua
-- resources/lua/seckillVoucher.lua
-- KEYS[1] seckill:stock:{voucherId}
-- KEYS[2] seckill:user:{voucherId}
-- KEYS[3] seckill:trace:log:{voucherId}
-- ARGV[1] voucherId
-- ARGV[2] userId
-- ARGV[3] beginTime(ms)
-- ARGV[4] endTime(ms)
-- ARGV[5] status       1 上架 2 下架 3 过期
-- ARGV[6] orderId
-- ARGV[7] traceId
-- ARGV[8] logType      -1 扣减
-- ARGV[9] ttlSeconds   流水 key 的 TTL

local stockKey = KEYS[1]
local userKey  = KEYS[2]
local traceKey = KEYS[3]

local voucherId  = ARGV[1]
local userId     = ARGV[2]
local beginTime  = tonumber(ARGV[3])
local endTime    = tonumber(ARGV[4])
local status     = tonumber(ARGV[5])
local orderId    = ARGV[6]
local traceId    = ARGV[7]
local logType    = tonumber(ARGV[8])
local ttlSeconds = tonumber(ARGV[9])

-- 用 Redis 的时间，避免多台机器时钟不一致
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if now < beginTime then
    return cjson.encode({ code = 10002 })   -- 未开始
end
if now > endTime then
    return cjson.encode({ code = 10003 })   -- 已结束
end
if status == 2 then
    return cjson.encode({ code = 10011 })   -- 已下架
end
if status == 3 then
    return cjson.encode({ code = 10012 })   -- 已过期
end

local stock = redis.call('get', stockKey)
if not stock then
    return cjson.encode({ code = 10004 })   -- 库存 key 不存在
end
local beforeQty = tonumber(stock)
if beforeQty <= 0 then
    return cjson.encode({ code = 10005 })   -- 库存不足
end
if redis.call('sismember', userKey, userId) == 1 then
    return cjson.encode({ code = 10006 })   -- 已领取
end

local changeQty = 1
local afterQty = beforeQty - changeQty

redis.call('incrby', stockKey, -changeQty)
redis.call('sadd', userKey, userId)

-- 流水：出问题时的唯一线索
local t2 = redis.call('TIME')
local logTs = tonumber(t2[1]) * 1000 + math.floor(tonumber(t2[2]) / 1000)
local entry = cjson.encode({
    logType  = logType,
    ts       = logTs,
    orderId  = orderId,
    traceId  = traceId,
    userId   = userId,
    voucherId = voucherId,
    beforeQty = beforeQty,
    changeQty = changeQty,
    afterQty  = afterQty
})
redis.call('hset', traceKey, traceId, entry)

-- 只给流水设 TTL；库存 key 由发券时设置
if ttlSeconds and ttlSeconds > 0 then
    redis.call('expire', traceKey, ttlSeconds)
end

return cjson.encode({
    code = 0,
    beforeQty = beforeQty,
    deductQty = changeQty,
    afterQty  = afterQty
})
```

和旧脚本的差别：

| 点 | 旧 | 新 |
|---|---|---|
| key | 脚本内写死 | `KEYS[]` 传入，带 `{voucherId}` hash tag |
| 时间窗 | 无 | `TIME` 判断开始/结束 |
| 券状态 | 无 | 下架/过期单独返回 |
| 库存 key 缺失 | 返回“库存不足” | 返回 10004，调用方可触发 `loadVoucherStock` |
| 一人一单 | Set，无 TTL | Set（**仍需补 TTL**，见下） |
| 流水 | 无 | `HSET seckill:trace:log:{id}` |
| 返回值 | 0/1/2 | JSON：code + 三个数量 |

**两个遗留问题，plus 也没解决，你要自己补：**

1. `seckill:user:{voucherId}` 没有 TTL。券结束后这个 Set 永久存在。在脚本里加一句：
   ```lua
   if ttlSeconds and ttlSeconds > 0 then
       redis.call('expire', userKey, ttlSeconds)
   end
   ```
   注意：每次请求都 `expire` 会刷新 TTL，导致永远不过期。正确做法是只在**第一次**创建时设：
   ```lua
   if redis.call('ttl', userKey) < 0 then
       redis.call('expire', userKey, ttlSeconds)
   end
   ```
2. `cjson.encode` 的字段顺序不保证，但 JSON 解析不依赖顺序；只要字段名对得上就行。

### 6.5.3 Java 侧：把脚本封装成组件

**现在**：`VoucherOrderServiceImpl` 里一个 `static DefaultRedisScript<Long>`，`seckillVoucher()` 直接 `redis.execute(...)`。

**改成**：单独一个 `SeckillVoucherOperate`，返回强类型对象：

```java
@Data
public class SeckillVoucherDomain {
    private Integer code;
    private Integer beforeQty;
    private Integer deductQty;
    private Integer afterQty;
}
```

```java
@Slf4j
@Component
public class SeckillVoucherOperate {

    @Resource
    private StringRedisTemplate redis;

    private DefaultRedisScript<String> script;

    @PostConstruct
    public void init() {
        script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(
                new ClassPathResource("lua/seckillVoucher.lua")));
        script.setResultType(String.class);
    }

    public SeckillVoucherDomain execute(List<String> keys, String[] args) {
        String json = redis.execute(script, keys, args);
        return JSONUtil.toBean(json, SeckillVoucherDomain.class);
    }
}
```

调用：

```java
@Override
public Result seckillVoucher(Long voucherId) {
    Long userId = UserHolder.getUser().getId();

    // 1. 券信息（缓存）+ 库存 key 懒加载，必须在 Lua 之前
    SeckillVoucherFullModel sv = seckillVoucherService.queryByVoucherId(voucherId);
    seckillVoucherService.loadVoucherStock(voucherId);

    // 2. 生成订单号 + traceId（雪花）
    long orderId = snowflakeIdGenerator.nextId();
    long traceId = snowflakeIdGenerator.nextId();
    long ttlSeconds = Math.max(1L,
            Duration.between(LocalDateTime.now(), sv.getEndTime()).getSeconds()
                    + Duration.ofDays(1).getSeconds());

    // 3. Lua 扣减
    List<String> keys = List.of(
            RedisKey.seckillStock(voucherId),
            RedisKey.seckillUser(voucherId),
            RedisKey.seckillTrace(voucherId));

    String[] args = {
            voucherId.toString(),
            userId.toString(),
            String.valueOf(toEpochMilli(sv.getBeginTime())),
            String.valueOf(toEpochMilli(sv.getEndTime())),
            String.valueOf(sv.getStatus()),
            String.valueOf(orderId),
            String.valueOf(traceId),
            String.valueOf(LogType.DEDUCT.getCode()),
            String.valueOf(ttlSeconds)
    };

    SeckillVoucherDomain domain = seckillVoucherOperate.execute(keys, args);
    if (!Integer.valueOf(0).equals(domain.getCode())) {
        // 10002 未开始 / 10003 已结束 / 10005 库存不足 / 10006 已领取 ...
        throw new BizException(SeckillErrorCode.msg(domain.getCode()));
    }

    // 4. 发 Kafka（见 6.6.4），成功先返回 orderId
    producer.send(new SeckillVoucherMessage(
            UUID.randomUUID().toString(), userId, voucherId, orderId, traceId,
            domain.getBeforeQty(), domain.getDeductQty(), domain.getAfterQty(),
            System.currentTimeMillis(), Boolean.FALSE));
    return Result.ok(orderId);
}
```

`SeckillErrorCode` 就是一个 `Map<Integer,String>` 或 `switch`，别为了几个错误码引入一整套框架。

plus 的 `SeckillVoucherOperate` 用 `RedisCache.getInstance().execute(...)`，再用 fastjson 反序列化；结构一样。它的 `SeckillVoucherDomain` 只有四个字段，和脚本返回一一对应。

### 6.5.4 key 设计：必须带 hash tag

```java
public final class RedisKey {
    public static String seckillStock(Long voucherId) {
        return "seckill:stock:{" + voucherId + "}";
    }
    public static String seckillUser(Long voucherId) {
        return "seckill:user:{" + voucherId + "}";
    }
    public static String seckillTrace(Long voucherId) {
        return "seckill:trace:log:{" + voucherId + "}";
    }
    public static String seckillVoucher(Long voucherId) {
        return "seckill:voucher:{" + voucherId + "}";
    }
    public static String dbSeckillOrder(Long orderId) {
        return "db:seckill:order:" + orderId;
    }
}
```

`{voucherId}` 是 Redis Cluster 的 hash tag：三个 key 落在同一个 slot，Lua 才能一次操作多个 key。plus 的 `RedisKeyManage` 里每个秒杀 key 都带 `{%s}`，就是这个原因。

**注意**：你现在的 key 是 `seckill:stock:1`、`seckill:order:1`，没有花括号。升级时要么一次性改 key 名（推荐，活动开始前做），要么在 Lua 里兼容两种命名。**别一半带花括号一半不带**，Cluster 下会随机报错。

---

## 6.6 从 Redis Stream 迁到 Kafka（本章重点）

> **你的文件**：`VoucherOrderServiceImpl.java`（`init`/`VoucherOrderHandler`/`handleVoucherOrder`）、`seckill.lua`
> **现在**：Lua `XADD` + 单线程 `XREADGROUP` + 手动 `XACK` + pending 兜底。
> **改成**：Lua 只扣减，Java 发 Kafka；`@KafkaListener` 手动 ACK；删掉线程、Stream、pending 全部代码。
> **为什么**：Stream 的问题不是“不能用”，是“你现在的用法不对”，而且它把消费能力锁死在单机单线程。Kafka 给你分区、消费组、offset、重放、生态；代价是**失去 XADD 和扣减的原子性**，必须用“发送失败补偿 + 消费失败补偿 + 对账”补回来。
> **参考 plus**：`SeckillVoucherProducer.java`、`SeckillVoucherConsumer.java`、`AbstractProducerHandler.java`、`AbstractConsumerHandler.java`、`MessageExtend.java`、`application.yml` 的 `spring.kafka.listener.ack-mode`。
> **验证**：停掉 Kafka 下单，Redis 库存应回滚；停掉消费者 15 秒再启动，超时消息应被丢弃并回滚；重复发同一条消息，DB 只能有一单。

### 6.6.1 先把旧代码的 8 个问题钉死

#### 问题 1：`XGROUP` 从来没建过

```java
// 你没有这段；plus 的老版本 VoucherOrderHandler 里有 initStream()
Boolean exists = stringRedisTemplate.hasKey(queueName);
if (BooleanUtil.isFalse(exists)) {
    stringRedisTemplate.opsForStream().createGroup(queueName, ReadOffset.latest(), "g1");
}
```

你的代码直接 `XREADGROUP`。冷启动时 stream 和 group 都不存在，Redis 返回：

```text
NOGROUP No such key 'stream.orders' or consumer group 'g1'
```

然后进 `catch` → `handlerPendingList()`。pending 里同样 `XREADGROUP`，同样 `NOGROUP`，又被 `catch` 吞掉，`sleep(20)`，`while(true)` 继续。**消费者永远卡在 pending 循环里，一条消息都消费不了。**

这是“先有鸡还是先有蛋”：`XADD` 会自动建 stream，但**不会建 group**；group 必须 `XGROUP CREATE`。plus 的老代码至少补了 `initStream()`，你的没有。

#### 问题 2：`XACK` 的流名写错

```java
redis.opsForStream().acknowledge("s1", "g1", record.getId());
```

`XACK s1 g1 id`：`s1` 这个 key 不存在，Redis 返回 0（不报错）。于是：

- 消息永远留在 `stream.orders` 的 PEL 里；
- `handlerPendingList()` 每次都从 `0` 开始读到同一条；
- 处理成功 → 再 XACK 到 `s1` → 还是 0；
- 下一轮继续读同一条……**死循环 + 重复建单**（DB 查重救了你，但 CPU 在空转）。

#### 问题 3：pending 分支没有事务、没有锁

```java
// handlerPendingList()
createVoucherOrder(voucherOrder);   // 直接 this 调用
```

`createVoucherOrder` 上的 `@Transactional` 是代理生效的；`this.createVoucherOrder(...)` 是自调用，**事务不生效**。而且这条路径没走 `handleVoucherOrder` 的 `RLock`，同一用户的两条消息可以并发进来，靠 `count > 0` 查重——查重和插入之间没有锁，经典竞态。

#### 问题 4：`proxy` 跨线程共享

```java
private IVoucherOrderService proxy;          // 成员变量

// 请求线程
proxy = (IVoucherOrderService) AopContext.currentProxy();

// 消费线程
proxy.createVoucherOrder(voucherOrder);
```

`AopContext.currentProxy()` 依赖 `ThreadLocal`，只有请求线程能拿到。你把它存进成员变量给消费线程用，等于：

- 第一个请求之前，`proxy` 是 `null`，消费线程 NPE；
- 多个请求并发写，虽然写进去的是同一个单例代理，但这是**靠巧合工作**；
- 一旦你把 Service 改成多例/代理策略变化，立刻炸。

Kafka 版本里根本不需要 `proxy`：消费者注入 `IVoucherOrderService`，直接调用，Spring 的代理自然生效。

#### 问题 5：`tryLock()` 失败就丢消息

```java
boolean isLock = lock.tryLock();   // 不等待
if (!isLock) {
    log.error("不允许重复下单");
    return;                        // ← 返回后，主循环仍然 XACK
}
```

拿不到锁的原因可能是“同一用户并发”，也可能是“锁还没释放/网络抖动”。无论哪种，消息都被 `ACK` 掉了，Redis 库存已经扣了，DB 没单——**丢单 + 库存被吃掉**。

#### 问题 6：`unlock()` 不判断持有者

```java
finally {
    lock.unlock();
}
```

如果业务执行超过锁租期（默认 30s，看门狗会续，但进程卡死/GC 停顿时可能失效），`unlock()` 会抛 `IllegalMonitorStateException`，异常冒到主循环 → 进 pending → 又是一轮死循环。正确写法：

```java
finally {
    if (lock.isHeldByCurrentThread()) {
        lock.unlock();
    }
}
```

#### 问题 7：消费失败只“记日志”，不“报错”

```java
if (!success) {
    log.error("库存不足");
    return;              // 事务提交，消息 ACK
}
```

DB 库存不足（比如 Redis 和 DB 不一致）时，这单实际上失败了，但消费者认为成功。Redis 的库存和用户集合不会回滚，用户不能再买，库存也回不来。**失败必须抛异常**，让上层决定补偿/重试。

#### 问题 8：单消费者 + 无裁剪

```java
private static final ExecutorService seckill_order_executorservice =
        Executors.newSingleThreadExecutor();
```

- 所有用户的下单串行化，DB 写入吞吐 = 单线程；
- 多实例部署时，两个实例都用 `Consumer.from("g1", "c1")`，同名消费者共享 PEL，谁读到算谁的，`XAUTOCLAIM` 都没法做；
- `stream.orders` 只增不减，几个月后是一个巨大的 key。

这 8 条合起来一句话：**这套代码在“理想单机 + Redis 里恰好有 group”时能跑，在真实环境里是定时炸弹。**

### 6.6.2 第 1 步：定消息契约

先把“消息里必须有什么”定死，再动代码。

```java
// com.hmdp.mq.message.SeckillVoucherMessage
@Data
@NoArgsConstructor
@AllArgsConstructor
public class SeckillVoucherMessage implements Serializable {

    /** 消息唯一 id，消费端幂等键 */
    private String messageId;

    private Long userId;
    private Long voucherId;
    private Long orderId;
    private Long traceId;

    /** 扣减前/本次/扣减后，回滚时要用 */
    private Integer beforeQty;
    private Integer changeQty;
    private Integer afterQty;

    /** 生产时间（epoch ms），消费端判断是否超时 */
    private Long producerTime;

    /** 预留：自动发券 */
    private Boolean autoIssue;
}
```

为什么不用直接把 `VoucherOrder` 丢进队列？

- `VoucherOrder` 是 DB 实体，字段会变；消息契约要独立演进。
- 回滚需要 `beforeQty/afterQty`，订单实体里没有。
- `messageId` 是幂等键，订单实体里也没有。

plus 用的是 `MessageExtend<SeckillVoucherMessage>` 包装：

```java
public final class MessageExtend<T> implements Serializable {
    private T messageBody;
    private String key;
    private Map<String, String> headers;
    private String uuid = UUID.randomUUID().toString();
    private Date producerTime = new Date();
}
```

好处是 `uuid/producerTime/headers` 统一，所有业务消息共用；坏处是多一层泛型，fastjson 反序列化要手动拆 `messageBody`。**你先用扁平的消息类，等第 7 章做完再抽 `MessageExtend`**，别一上来就上框架。

### 6.6.3 第 2 步：依赖、配置、topic

**依赖**（Boot 3 管版本，不要写死）：

```xml
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

**配置**（`application.yaml`）：

```yaml
spring:
  kafka:
    bootstrap-servers: 192.168.100.101:9092
    producer:
      acks: all
      retries: 5
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
        # 秒杀场景别用默认 120s：Kafka 不可达时，回滚要等两分钟
        delivery.timeout.ms: 5000
        request.timeout.ms: 3000
    consumer:
      group-id: seckill-order
      enable-auto-commit: false
      auto-offset-reset: latest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      max-poll-records: 50
    listener:
      ack-mode: manual_immediate
      concurrency: 3

hmdp:
  kafka:
    topic:
      seckill-voucher: hmdp-seckill-voucher
```

关键点：

- `value-serializer` 用 `StringSerializer`，消息自己 `JSONUtil.toJsonStr`。这样 `kafka-console-consumer` 能直接看，排查最省事。plus 用 `JsonSerializer` 发 `MessageExtend`，消费端用 `StringDeserializer` 收原始 JSON 再手动解析；能跑，但类型头没用上，多绕一层。
- `enable-auto-commit: false` + `ack-mode: manual_immediate` 必须成对。只写 `Acknowledgment` 参数不改 ack-mode，启动直接报错。
- `concurrency: 3` 是每个实例的消费线程数；分区数要 ≥ 总并发，否则多出来的线程闲着。
- `max-poll-records: 50` 防止一次拉太多、处理超时触发 rebalance。
- `auto-offset-reset: latest` 适合秒杀：新消费组不会去补历史积压。代价是“消费者第一次启动前生产的消息”会被跳过；如果你要补，改成 `earliest`，并靠消费端的 10s 延迟丢弃兜底。

**建 topic**（分区数按峰值定，先 3 个）：

```bash
kafka-topics.sh --bootstrap-server 192.168.100.101:9092 \
  --create --topic hmdp-seckill-voucher \
  --partitions 3 --replication-factor 1
```

plus 的 topic 名是 `hmdp-seckill_voucher_topic`（前缀 + `seckill_voucher_topic`），由 `Constant.SECKILL_VOUCHER_TOPIC` 和 `SpringUtil.getPrefixDistinctionName()` 拼出来。你用自己的名字就行，别照抄。

### 6.6.4 第 3 步：生产者

**Before（你的 Lua）**：

```lua
-- seckill.lua 最后一行
redis.call('xadd', 'stream.orders', '*',
    'userId', userId, 'voucherId', voucherId, 'id', orderId)
return 0
```

**After（Lua 只扣减，Java 发消息）**：

```java
@Service
@Slf4j
@RequiredArgsConstructor
public class SeckillVoucherProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final SeckillRollbackService rollbackService;

    @Value("${hmdp.kafka.topic.seckill-voucher}")
    private String topic;

    public void send(SeckillVoucherMessage msg) {
        String json = JSONUtil.toJsonStr(msg);
        // key 用 userId：同一用户进同一分区，天然串行，减少同用户并发重复
        kafkaTemplate.send(topic, String.valueOf(msg.getUserId()), json)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("发送秒杀消息失败，orderId={}", msg.getOrderId(), ex);
                        // Redis 已经扣了，消息没发出去 → 必须回滚
                        rollbackService.rollbackAfterDeduct(msg, true, "send failed");
                    }
                });
    }
}
```

调用点：

```java
// VoucherOrderServiceImpl.seckillVoucher
SeckillVoucherDomain domain = seckillVoucherOperate.execute(keys, args);
if (!Integer.valueOf(0).equals(domain.getCode())) {
    throw new BizException(SeckillErrorCode.msg(domain.getCode()));
}

SeckillVoucherMessage msg = new SeckillVoucherMessage(
        UUID.randomUUID().toString(),
        userId, voucherId, orderId, traceId,
        domain.getBeforeQty(), domain.getDeductQty(), domain.getAfterQty(),
        System.currentTimeMillis(), Boolean.FALSE);

producer.send(msg);
return Result.ok(orderId);
```

**这里是整章最重要的设计决策，必须理解：**

- Redis Stream 版本里，`XADD` 和扣减在同一个 Lua 里，**要么都成功，要么都失败**。
- Kafka 版本里，Lua 和 `kafkaTemplate.send` 是两次独立操作。send 失败（Kafka 挂了、网络断、序列化错），Redis 已经扣了。**必须补偿**。
- `whenComplete` 是异步回调，失败时请求线程早就返回 `Result.ok(orderId)` 了。用户看到“抢到了”，实际订单没建。所以：
  - 补偿要可靠（重试 + 落库 + 告警），不能只打日志；
  - 查询接口要能告诉用户“订单不存在/创建中”；
  - 对账任务要能发现“Redis 扣了、DB 没单”；
  - `whenComplete` 回调跑在 Kafka producer 的 I/O 线程上，里面做 Redis 重试会阻塞发送。量大时把补偿丢到独立线程池，别在回调里 `sleep`。

plus 的 `SeckillVoucherProducer` 就是重写 `afterSendFailure`：

```java
@Override
protected void afterSendFailure(String topic, MessageExtend<SeckillVoucherMessage> message, Throwable throwable) {
    super.afterSendFailure(topic, message, throwable);
    long traceId = snowflakeIdGenerator.nextId();
    redisVoucherData.rollbackRedisVoucherData(
            SeckillVoucherOrderOperate.YES,
            traceId,
            message.getMessageBody().getVoucherId(),
            message.getMessageBody().getUserId(),
            message.getMessageBody().getOrderId(),
            message.getMessageBody().getAfterQty(),
            message.getMessageBody().getChangeQty(),
            message.getMessageBody().getBeforeQty());   // 注意顺序反过来
}
```

它把 `afterQty` 当“回滚前”，`beforeQty` 当“回滚后”，因为回滚是反向操作。你的 `rollback` 方法参数顺序也要定清楚，别传反。

**一个更稳的替代方案**：`send` 用同步等待（`.get(3, TimeUnit.SECONDS)`），成功才返回 `Result.ok`，失败当场回滚并返回错误。代价是接口 RT 变高（几毫秒到几十毫秒），但语义最简单。秒杀场景 QPS 高，建议先异步 + 补偿，压测后再决定。

### 6.6.5 第 4 步：消费者，手动 ACK

**Before（你的 `VoucherOrderHandler`）**：

```java
@PostConstruct
private void init() {
    seckill_order_executorservice.submit(new VoucherOrderHandler());
}

private class VoucherOrderHandler implements Runnable {
    public void run() {
        while (true) {
            try {
                List<MapRecord<String, Object, Object>> list = redis.opsForStream().read(
                        Consumer.from("g1", "c1"),
                        StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                        StreamOffset.create("stream.orders", ReadOffset.lastConsumed()));
                if (list == null || list.isEmpty()) continue;
                MapRecord<String, Object, Object> record = list.get(0);
                VoucherOrder order = BeanUtil.fillBeanWithMap(record.getValue(), new VoucherOrder(), true);
                handleVoucherOrder(order);
                redis.opsForStream().acknowledge("stream.orders", "g1", record.getId());
            } catch (Exception e) {
                log.error("处理订单异常", e);
                handlerPendingList();       // 死循环入口
            }
        }
    }
}
```

**After（Kafka）**：

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class SeckillVoucherConsumer {

    private final IVoucherOrderService voucherOrderService;
    private final SeckillRollbackService rollbackService;

    @KafkaListener(topics = "${hmdp.kafka.topic.seckill-voucher}")
    public void onMessage(String value,
                          @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                          Acknowledgment ack) {
        SeckillVoucherMessage msg = JSONUtil.toBean(value, SeckillVoucherMessage.class);

        // 1. 超时丢弃：消息在队列里躺太久，库存/活动状态可能已经变了
        long delay = System.currentTimeMillis() - msg.getProducerTime();
        if (delay > 10_000L) {
            log.warn("秒杀消息延迟 {}ms，丢弃，orderId={}", delay, msg.getOrderId());
            rollbackService.rollbackAfterDeduct(msg, true, "timeout");
            ack.acknowledge();
            return;
        }

        try {
            // 2. DB 事务落单
            voucherOrderService.createVoucherOrder(msg);
            ack.acknowledge();
        } catch (VoucherOrderExistException e) {
            // 订单已存在：说明 DB 其实成功了（重复消费/重试），不要再 srem 用户
            rollbackService.rollbackAfterDeduct(msg, false, "order exist");
            ack.acknowledge();
        } catch (Exception e) {
            log.error("创建订单失败，orderId={}", msg.getOrderId(), e);
            rollbackService.rollbackAfterDeduct(msg, true, "consume failed");
            // 这里选择 ACK：失败已补偿，重试只会重复补偿。
            // 如果你要重试，见 6.6.9“重试与补偿的冲突”。
            ack.acknowledge();
        }
    }
}
```

注意 `Acknowledgment` 参数**只有在** `ack-mode: manual` / `manual_immediate` 时才注入；否则启动报：

```text
No Acknowledgment available as an argument, the listener container must have a MANUAL ack mode.
```

plus 的消费者长得几乎一样，只是它继承了一个 `AbstractConsumerHandler`：

```java
@KafkaListener(topics = {SPRING_INJECT_PREFIX_DISTINCTION_NAME + "-" + SECKILL_VOUCHER_TOPIC})
public void onMessage(String value,
                      @Headers Map<String, Object> headers,
                      @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                      Acknowledgment acknowledgment) {
    consumeRaw(value, key, headers);
    if (acknowledgment != null) {
        acknowledgment.acknowledge();
    }
}
```

`consumeRaw` 内部：`beforeConsume` → `doConsume` → `afterConsumeSuccess`；异常走 `afterConsumeFailure` 再抛出。它的 `beforeConsume` 做超时判断 + 回滚，`doConsume` 调 `createVoucherOrderV2`，`afterConsumeFailure` 做失败回滚 + 对账日志。这套模板你可以直接学结构，不必抄类。

### 6.6.6 第 5 步：把 `createVoucherOrder` 改成“消息驱动”

**Before**：

```java
@Transactional
public void createVoucherOrder(VoucherOrder voucherOrder) {
    Long userId = voucherOrder.getUserId();
    int count = query().eq("user_id", userId)
            .eq("voucher_id", voucherOrder.getVoucherId()).count();
    if (count > 0) {
        log.error("不允许重复下单");
        return;                                  // ← 静默成功
    }
    boolean success = seckillVoucherService.update()
            .setSql("stock = stock -1")
            .eq("voucher_id", voucherOrder.getVoucherId())
            .gt("stock", 0)
            .update();
    if (!success) {
        log.error("库存不足");
        return;                                  // ← 静默成功
    }
    save(voucherOrder);
}
```

**After**：

```java
@Override
@Transactional(rollbackFor = Exception.class)
public boolean createVoucherOrder(SeckillVoucherMessage msg) {
    // 1. 查重：只查“有效订单”
    Long count = lambdaQuery()
            .eq(VoucherOrder::getUserId, msg.getUserId())
            .eq(VoucherOrder::getVoucherId, msg.getVoucherId())
            .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
            .count();
    if (count > 0) {
        throw new VoucherOrderExistException(msg.getOrderId());
    }

    // 2. 扣库存：DB 是最终真相
    boolean success = seckillVoucherService.lambdaUpdate()
            .setSql("stock = stock - 1")
            .eq(SeckillVoucher::getVoucherId, msg.getVoucherId())
            .gt(SeckillVoucher::getStock, 0)
            .update();
    if (!success) {
        throw new BizException("优惠券库存不足");
    }

    // 3. 写订单
    VoucherOrder order = new VoucherOrder()
            .setId(msg.getOrderId())
            .setUserId(msg.getUserId())
            .setVoucherId(msg.getVoucherId())
            .setStatus(OrderStatus.NORMAL.getCode())
            .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
            .setCreateTime(LocalDateTime.now());
    save(order);

    // 4. 写路由：和订单同一事务
    routerService.save(new VoucherOrderRouter()
            .setId(snowflakeIdGenerator.nextId())
            .setOrderId(order.getId())
            .setUserId(msg.getUserId())
            .setVoucherId(msg.getVoucherId())
            .setCreateTime(LocalDateTime.now())
            .setUpdateTime(LocalDateTime.now()));

    // 5. 写对账日志：和订单同一事务
    reconcileLogService.saveDeductLog(msg);

    // 6. 订单缓存（可选）：查询接口先读它，挡住“异步落单”的窗口
    redisCache.set(RedisKey.dbSeckillOrder(msg.getOrderId()), order, 60, TimeUnit.SECONDS);

    return true;
}
```

四个关键变化：

1. **失败抛异常**，不再 `return`。消费者才知道“这单没成”。
2. **方法签名从 `VoucherOrder` 改成 `SeckillVoucherMessage`**：消费端需要 `messageId/traceId/beforeQty`，订单实体没有。
3. **路由 + 对账日志进同一个事务**：要么都写，要么都不写。
4. **缓存写在事务里**是 plus 的做法（`redisCache.set(..., 60, SECONDS)`），严格说也应该 `afterCommit`；60 秒的缓存影响不大，但你要知道这是一个“事务内写 Redis”的点。

> 异常说明：`VoucherOrderExistException` 和 `BizException` 都要自己建。`VoucherOrderExistException` 建议带 `orderId`，消费者靠它区分“订单已存在（不回滚用户）”和“真的失败（回滚用户）”。

```java
public class VoucherOrderExistException extends RuntimeException {
    private final Long orderId;
    public VoucherOrderExistException(Long orderId) {
        super("订单已存在: " + orderId);
        this.orderId = orderId;
    }
    public Long getOrderId() { return orderId; }
}
```

### 6.6.7 第 6 步：删旧代码，清旧 key

迁移完成后的清理清单：

```text
□ 删除 VoucherOrderServiceImpl 里的：
    - @PostConstruct init()
    - VoucherOrderHandler 内部类
    - handlerPendingList()
    - seckill_order_executorservice
    - private IVoucherOrderService proxy
    - handleVoucherOrder()（如果只被 Stream 用）
□ IVoucherOrderService 里同步删掉：
    - createVoucherOrder(VoucherOrder)
    - handleVoucherOrder(VoucherOrder)
    - 新增 createVoucherOrder(SeckillVoucherMessage)
□ 删除 seckill.lua 里的 XADD
□ 删除 RedisConstants 里不再用的 STREAM 相关常量（如果有）
□ 删除无用的 import：StreamReadOptions / StreamOffset / MapRecord / Consumer / Duration
□ 确认没有任何地方再读写 stream.orders
```

Redis 里的旧数据：

```bash
# 确认没有消费者还在用
redis-cli XINFO GROUPS stream.orders

# 活动结束后再删，别在切换过程中删
redis-cli DEL stream.orders
```

**切换顺序**（重要）：

1. 先发新版本（Lua 不再 XADD，改发 Kafka），但**保留**旧消费者代码，开关控制；
2. 观察新链路，确认订单正常落库；
3. 把旧 Stream 里的消息消费完（或确认没有）；
4. 再删旧代码、删 stream key。

别一上来就删，否则切换窗口里的消息全丢。

### 6.6.8 迁移前后对照表

| 维度 | Redis Stream（你现在） | Kafka（改造后） |
|---|---|---|
| 扣减 + 入队原子性 | **有**（同一个 Lua） | **无**，靠发送失败补偿 |
| 消费模型 | 单线程 `XREADGROUP` | 消费组 + 分区 + 多线程 |
| 水平扩展 | 消费者名写死 `c1`，基本不能扩 | 加实例即可，分区数决定上限 |
| 确认机制 | `XACK` + PEL | offset + 手动 `ack` |
| 失败重试 | 自己写 pending 循环 | `DefaultErrorHandler` / `@RetryableTopic` / DLQ |
| 消息保留 | Stream 无限增长，手动 `XTRIM` | 按 `retention.ms` 自动清理，可重放 |
| 顺序 | 单 stream 全局有序 | 按 key 分区有序；key=userId 则同用户有序 |
| 延迟消息 | 不支持 | 原生不支持，需要延迟 topic/外部调度 |
| 运维 | Redis 里看，工具少 | Kafka 工具链成熟（lag、offset、console） |
| 适用 | 小规模、想省一个中间件 | 要吞吐、要生态、要重放 |

一句话：**Stream 不是错，错在你把它当“轻量 Kafka”用，却没处理 group、pending、ack、扩缩容。**

### 6.6.9 常见坑（这一节建议反复看）

#### 坑 1：重复消费

Kafka 至少一次，以下场景都会重投：

- 消费者处理完，ACK 前进程挂了；
- `max.poll.interval.ms` 超时，rebalance；
- 网络抖动导致 offset 未提交。

所以 `createVoucherOrder` 必须幂等。三层防线：

1. **Redis 层**：`seckill:user:{voucherId}` 的 `sismember`，挡住 99% 的重复；
2. **消息层**：`messageId` 做幂等表/Redis SETNX（plus 用 `@RepeatExecuteLimit`，但注意它 `durationTime=0` 时只防“并发重复”，不防“事后重复”）；
3. **DB 层**：`UNIQUE(user_id, voucher_id, active_flag)`，最后一道，必须加。

#### 坑 2：重试与补偿冲突

plus 的 `AbstractConsumerHandler` 在 `catch` 里调 `afterConsumeFailure`（回滚 Redis），然后**把异常重新抛出**。默认 `DefaultErrorHandler` 会重试 9 次（加上首次共 10 次尝试），每次失败都回滚一次：

- 第 1 次失败：删库存 key、`srem` 用户、写恢复流水；
- 第 2 次重试：库存 key 不在 → 回滚 Lua 返回 10004 → 又写一条恢复流水；
- ……

结果：流水重复、用户被反复 `srem`，如果中间某次重试成功了，Redis 和 DB 已经对不上。

**建议**：要么“失败即补偿 + ACK”（本章示例），要么“失败不补偿，等重试耗尽后在 recoverer 里补偿一次”。**不要**在每次失败回调里补偿。plus 这里是个可以改进的点，别盲目照抄。

#### 坑 3：`UserHolder` 在消费线程是空的

```java
Long userId = UserHolder.getUser().getId();   // NullPointerException
```

消费线程没有请求上下文。所有用户信息从消息体拿。`cancel` 这类请求线程里的方法可以用 `UserHolder`，消费者里不行。

#### 坑 4：事务自调用

```java
public void a() {
    b();          // b 上的 @Transactional 不生效
}
@Transactional
public void b() { ... }
```

消费者里注入的是代理对象，`voucherOrderService.createVoucherOrder(msg)` 是跨 Bean 调用，事务生效。但如果你在 `VoucherOrderServiceImpl` 内部再调 `this.createVoucherOrder(...)`，事务就没了。plus 用 `AopContext.currentProxy()` 解决，但那是给请求线程用的；消费者场景直接注入接口即可。

#### 坑 5：`@Transactional` 里发 Kafka

```java
@Transactional
public void createOrder() {
    save(order);
    kafkaTemplate.send(...);   // 事务还没提交，消息可能先到消费者
}
```

消费者可能查不到订单。正确做法：

- 事务提交后再发（`TransactionSynchronization.afterCommit`）；
- 或者用 **Outbox 模式**：同一个事务写 `outbox` 表，后台任务扫表发送；
- 本章的链路是“先发 Kafka，消费者再开事务”，不涉及这个问题；但你以后做支付/退款时会遇到。

#### 坑 6：分区数与并发数

- `concurrency: 3` 但 topic 只有 1 个分区 → 实际只有 1 个线程干活；
- 分区数一旦增加，**不能减少**，且 key 到分区的映射会变，顺序性只保证“单分区内”；
- 生产环境建议分区数 = 峰值消费线程数，留一倍余量。

#### 坑 7：消息体太大

把整个 `VoucherOrder` + 用户信息 + 券信息都塞进去，消息可能几 KB。只放 ID 和必要数量，消费端按需查。plus 的 `SeckillVoucherMessage` 只有 8 个字段，就是这个思路。

#### 坑 8：`delivery.timeout.ms` 默认 120 秒

Kafka 完全不可达时，`kafkaTemplate.send(...).whenComplete(...)` 的失败回调默认要等 `delivery.timeout.ms = 120000ms`。这期间 Redis 库存已经被扣、用户已经在已购集合里，等于**锁死两分钟**。秒杀 producer 必须把这个值调到 3~5 秒：

```yaml
spring:
  kafka:
    producer:
      properties:
        delivery.timeout.ms: 5000
        request.timeout.ms: 3000
```

或者干脆用同步等待：`kafkaTemplate.send(...).get(3, TimeUnit.SECONDS)`，失败当场回滚、当场返回错误。异步 + 补偿看起来优雅，但超时参数不调，就是灾难。

---

## 6.7 消费端 DB 事务：五件事，一个事务

> **你的文件**：`VoucherOrderServiceImpl.java`、新增 `VoucherOrderRouterServiceImpl`、`VoucherReconcileLogServiceImpl`
> **现在**：只有“查重 + 扣库存 + 写订单”，没有路由、没有对账、失败静默。
> **改成**：查重 → 扣库存 → 写订单 → 写路由 → 写对账日志，五件事在一个 `@Transactional` 里；任何一步失败都抛异常回滚。
> **为什么**：这五件事描述的是同一个事实——“这单成立了”。少写一件，后面就得靠猜；分开事务，就会出现“订单有了、路由没有”“库存扣了、流水没有”的脏数据。
> **参考 plus**：`VoucherOrderServiceImpl.createVoucherOrderV2`（`hmdp-plus/.../service/impl/VoucherOrderServiceImpl.java:470-520`）、`VoucherReconcileLogServiceImpl`、`VoucherOrderRouterServiceImpl`。
> **验证**：故意让第 4 步抛异常，检查订单表和库存表都没有变化；故意让第 5 步抛异常，检查前四步全部回滚。

### 6.7.1 顺序为什么是“查重 → 扣库存 → 写订单”

```text
查重：      SELECT ... WHERE user_id=? AND voucher_id=? AND status=1
扣库存：    UPDATE tb_seckill_voucher SET stock=stock-1 WHERE voucher_id=? AND stock>0
写订单：    INSERT tb_voucher_order
写路由：    INSERT tb_voucher_order_router
写流水：    INSERT tb_voucher_reconcile_log (log_type=-1, business_type=1)
```

- **查重在前**：已经买过的用户不要再扣 DB 库存；否则库存被重复扣，订单却被唯一键挡住。
- **扣库存在写订单前**：`UPDATE ... WHERE stock > 0` 是行锁 + 条件更新，能挡住超卖；如果先插订单再扣库存，扣失败还要删订单，多一次写。
- **路由/流水在后**：它们依赖订单 ID；订单插入失败，它们本来也不该有。

### 6.7.2 对账日志写什么

```java
public boolean saveDeductLog(SeckillVoucherMessage msg) {
    VoucherReconcileLog log = new VoucherReconcileLog()
            .setId(snowflakeIdGenerator.nextId())
            .setOrderId(msg.getOrderId())
            .setUserId(msg.getUserId())
            .setVoucherId(msg.getVoucherId())
            .setMessageId(msg.getMessageId())
            .setDetail("order created")
            .setBeforeQty(msg.getBeforeQty())
            .setChangeQty(msg.getChangeQty())
            .setAfterQty(msg.getAfterQty())
            .setTraceId(msg.getTraceId())
            .setLogType(LogType.DEDUCT.getCode())
            .setBusinessType(BusinessType.SUCCESS.getCode())
            .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
            .setCreateTime(LocalDateTime.now())
            .setUpdateTime(LocalDateTime.now());
    return save(log);
}
```

恢复流水（回滚时）要把 before/after 反过来：

```java
if (LogType.RESTORE.getCode().equals(logType)) {
    log.setBeforeQty(msg.getAfterQty());
    log.setAfterQty(msg.getBeforeQty());
}
```

plus 的 `VoucherReconcileLogServiceImpl` 里就是这么处理的（`saveReconcileLog` 方法，`if logType == RESTORE` 时交换）。别写反，否则对账任务会认为库存变化方向错了。

### 6.7.3 幂等：三层防线怎么写

```java
// 第 1 层：Redis Set（Lua 已做）
//   SISMEMBER seckill:user:{voucherId} userId

// 第 3 层：DB 唯一索引（最后一道）
//   UNIQUE(user_id, voucher_id, active_flag)

// 第 2 层：messageId 标记，只用于“短时间去重/事后排查”，不要拿它当唯一幂等
// 正确姿势：业务成功（事务提交）后再标记
afterCommit(() -> redis.opsForValue().set(
        "seckill:msg:" + msg.getMessageId(),
        "1",
        Duration.ofMinutes(30)));
```

**错误姿势**：方法开头 `setIfAbsent(idempotentKey, ...)`，然后再执行业务。业务失败后 key 还在，重试会被当成“重复消息”直接返回，订单永远建不出来。

所以：真正兜底的是第 1 + 第 3 层；第 2 层要么不做，要么只做“成功标记”，别把它做成“处理锁”。

plus 的 `@RepeatExecuteLimit(name = SECKILL_VOUCHER_ORDER, keys = {"#message.uuid"})` 是本地锁 + Redisson 公平锁，`durationTime` 默认 0，**不记录成功标记**，所以它只防“同一消息并发执行”，不防“事后重复”。真正兜底的是 `createVoucherOrderV2` 里的 `lambdaQuery().one()` 查重 + `VOUCHER_ORDER_EXIST` 异常。

---

## 6.8 失败与超时回滚

> **你的文件**：新增 `SeckillRollbackService`、`resources/lua/seckillVoucherRollBack.lua`
> **现在**：没有回滚。发送失败/消费失败都是“记日志然后算了”。
> **改成**：三个失败点统一走一个补偿方法：删库存 key、按需 `srem` 用户、写恢复流水、重试 + 落库 + 告警。
> **为什么**：Kafka 版本失去了 Lua 的原子性，补偿是正确性的一部分，不是“可选优化”。
> **参考 plus**：`RedisVoucherData.rollbackRedisVoucherData`、`lua/seckillVoucherRollBack.lua`、`SeckillVoucherConsumer.beforeConsume/afterConsumeFailure`、`SeckillVoucherProducer.afterSendFailure`。
> **验证**：见 6.11 的故障注入 1/2/3。

### 6.8.1 三个失败点

```text
① 发送失败：Lua 扣了，Kafka send 失败
   → 回滚：删库存 key + srem 用户 + 恢复流水

② 消费超时：消息在 Kafka 里 > 10s
   → 丢弃 + 回滚（同上），业务上让用户重抢

③ 消费异常：DB 扣库存失败/订单重复/DB 挂
   → 回滚；订单重复时“不 srem 用户”（订单已存在，用户确实买到了）
```

### 6.8.2 回滚 Lua

```lua
-- resources/lua/seckillVoucherRollBack.lua
-- KEYS[1] seckill:stock:{voucherId}
-- KEYS[2] seckill:user:{voucherId}
-- KEYS[3] seckill:trace:log:{voucherId}
-- ARGV[1] voucherId
-- ARGV[2] userId
-- ARGV[3] orderId
-- ARGV[4] removeUser  1 删除用户资格；0 保留
-- ARGV[5] traceId
-- ARGV[6] logType     1 恢复
-- ARGV[7] beforeQty   恢复方向：变更前（扣减回滚时 = 扣减后的数量）
-- ARGV[8] changeQty
-- ARGV[9] afterQty    恢复方向：变更后（扣减回滚时 = 扣减前的数量）

local stockKey = KEYS[1]
local userKey  = KEYS[2]
local traceKey = KEYS[3]

local voucherId = ARGV[1]
local userId    = ARGV[2]
local orderId   = ARGV[3]
local removeUser = tonumber(ARGV[4])
local traceId   = ARGV[5]
local logType   = tonumber(ARGV[6])
local beforeQty = tonumber(ARGV[7])
local changeQty = tonumber(ARGV[8])
local afterQty  = tonumber(ARGV[9])

-- 关键：不是 incrby +1，而是删掉库存 key，下次从 DB 重新加载
redis.call('del', stockKey)

if removeUser == 1 then
    redis.call('srem', userKey, userId)
end

local t = redis.call('TIME')
local ts = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local entry = cjson.encode({
    logType = logType,
    ts = ts,
    orderId = orderId,
    traceId = traceId,
    userId = userId,
    voucherId = voucherId,
    beforeQty = beforeQty,
    changeQty = changeQty,
    afterQty = afterQty
})
redis.call('hset', traceKey, traceId, entry)
return 0
```

**为什么是 `DEL` 而不是 `INCRBY 1`？**

因为 Redis 的扣减和 DB 的扣减不是同一时刻发生的。回滚时，可能还有别的订单在飞。`INCRBY 1` 会让 Redis 库存比 DB 多 1，后面继续超卖；`DEL` 则让下一次请求从 DB 重新加载**当前真实库存**（DB 里已经扣掉了所有成功的订单）。这是“缓存失效”思路，不是“反向记账”思路。

代价有两个：

1. `DEL` 之后到重新加载之间，库存 key 不存在，Lua 返回 10004。所以 `seckillVoucher()` 入口要先 `loadVoucherStock(voucherId)`，把窗口缩到最小。plus 的 `doSeckillVoucherV2` 第一行就是 `seckillVoucherService.loadVoucherStock(voucherId)`。
2. 重新加载的是“DB 当前库存”，它还没扣掉在途消息。所以在途订单的资格会短暂重叠，可能多放几个请求进来；最终由 DB 的 `WHERE stock > 0` 兜底，超出的那几单在消费端失败并回滚。**不会 DB 超卖，但会有一部分用户“抢到后又失败”**。这是删 key 方案的固有权衡，接受不了就改用“版本号 + 增量补偿”，复杂度会高很多。

**plus 的回滚脚本有个小坑**：

```lua
local stock = redis.call('get', stockKey);
if not stock then
    return 10004
end
redis.call('del', stockKey)
```

库存 key 不存在时直接返回，**跳过了后面的 `srem`**。如果第一次回滚已经删了 key，第二次回滚会把用户留在已购集合里。你的版本不要这个提前返回，`DEL` 本身对不存在的 key 是安全的。

### 6.8.3 回滚服务：重试 + 落库 + 告警

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class SeckillRollbackService {

    private final StringRedisTemplate redis;
    private final SnowflakeIdGenerator idGenerator;
    private final RollbackFailureLogService failureLogService;

    private static final DefaultRedisScript<Long> ROLLBACK;

    static {
        ROLLBACK = new DefaultRedisScript<>();
        ROLLBACK.setLocation(new ClassPathResource("lua/seckillVoucherRollBack.lua"));
        ROLLBACK.setResultType(Long.class);
    }

    /** 扣减失败的回滚：把方向反过来，再走同一个 restore */
    public void rollbackAfterDeduct(SeckillVoucherMessage msg, boolean removeUser, String reason) {
        restore(msg.getVoucherId(), msg.getUserId(), msg.getOrderId(),
                msg.getAfterQty(), msg.getBeforeQty(), removeUser, reason);
    }

    /** 恢复库存：beforeQty/afterQty 按“恢复方向”传，别传反 */
    public void restore(Long voucherId, Long userId, Long orderId,
                        Integer beforeQty, Integer afterQty,
                        boolean removeUser, String reason) {
        List<String> keys = List.of(
                RedisKey.seckillStock(voucherId),
                RedisKey.seckillUser(voucherId),
                RedisKey.seckillTrace(voucherId));

        String[] args = {
                String.valueOf(voucherId),
                String.valueOf(userId),
                String.valueOf(orderId),
                removeUser ? "1" : "0",
                String.valueOf(idGenerator.nextId()),
                String.valueOf(LogType.RESTORE.getCode()),
                String.valueOf(beforeQty),
                String.valueOf(afterQty - beforeQty),
                String.valueOf(afterQty)
        };

        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                Long r = redis.execute(ROLLBACK, keys, args);
                if (r != null && r == 0L) {
                    return;
                }
            } catch (Exception e) {
                log.warn("Redis 回滚失败，第 {} 次，orderId={}", attempt, orderId, e);
            }
            sleep(200L * attempt);
        }

        // 补偿失败：落库 + 告警，交给对账任务/人工
        try {
            failureLogService.save(new RollbackFailureLog()
                    .setOrderId(orderId)
                    .setUserId(userId)
                    .setVoucherId(voucherId)
                    .setDetail("rollback failed: " + reason)
                    .setCreateTime(LocalDateTime.now())
                    .setUpdateTime(LocalDateTime.now()));
        } catch (Exception e) {
            // 落库也失败，只能靠日志/告警，别再往上抛导致重复消费
            log.error("回滚失败日志落库失败，orderId={}", orderId, e);
        }
        log.error("Redis 回滚最终失败，已落库，orderId={}", orderId);
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

这样“扣减回滚”和“取消恢复”共用一个方法，但调用方必须把方向写清楚：

```java
// 扣减失败：扣减时的 before=10 / after=9 → 恢复 before=9 / after=10
rollbackService.rollbackAfterDeduct(msg, true, "send failed");

// 取消：当前 DB 库存 9 → 恢复 before=9 / after=10
rollbackService.restore(voucherId, userId, orderId, 9, 10, true, "cancel");
```

> 并发取消时，`sv.getStock()` 可能已经过期，流水里的数量会有偏差。严格做法：`SELECT ... FOR UPDATE` 锁住券行，或 `UPDATE stock = stock + 1` 后再查一次实际库存。秒杀场景取消量不大，先接受偏差、靠对账兜底也可以，但要知道这个口子。

plus 的 `RedisVoucherData` 就是这套：3 次重试 + 指数退避 + 抖动 + `RollbackFailureLog` + `IRollbackAlertService` 告警。你先把“重试 + 落库”做了，告警可以先用日志。

`RollbackFailureLog` 没有现成表就建一张最小的：

```sql
CREATE TABLE tb_rollback_failure_log (
    id             BIGINT NOT NULL,
    order_id       BIGINT NOT NULL,
    user_id        BIGINT UNSIGNED NOT NULL,
    voucher_id     BIGINT UNSIGNED NOT NULL,
    detail         VARCHAR(512) DEFAULT NULL,
    result_code    INT DEFAULT NULL,
    trace_id       BIGINT DEFAULT NULL,
    retry_attempts INT DEFAULT NULL,
    source         VARCHAR(64) DEFAULT NULL,
    create_time    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_order_id (order_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
```

### 6.8.4 回滚的边界：什么时候不能回滚

- **订单已存在**：说明 DB 事务已经提交，用户确实买到了。此时只能 `removeUser=false`（保留已购标记），不能把用户放出来重复买。
- **库存 key 已被删**：可能别的补偿已经做过，或者 `loadVoucherStock` 正在加载。删除是幂等的，继续 `srem` 即可（plus 这里提前返回，是坑）。
- **DB 事务提交了但 ACK 失败**：消费者重试会查重命中，走“订单已存在”分支，不回滚用户；但库存 key 会被 `DEL`，下次从 DB 重新加载——DB 已经扣过，所以不会多卖。这就是“以 DB 为准”的好处。

---

## 6.9 订单查询与取消

> **你的文件**：`VoucherOrderController.java`、`IVoucherOrderService.java`
> **现在**：只有秒杀接口，没有查询、没有取消。
> **改成**：加 `GET /voucher-order/{orderId}`、`POST /voucher-order/cancel`。
> **为什么**：异步落单后，前端必须能轮询“我的订单好了没”；取消要同时恢复 DB 库存和 Redis 资格，否则券永远“已抢光”。
> **参考 plus**：`VoucherOrderController`、`VoucherOrderServiceImpl.getSeckillVoucherOrder/cancel`、`VoucherOrderRouterServiceImpl`。
> **验证**：秒杀成功后 100ms 内查询，可能返回“创建中”；1 秒后能查到；取消后库存 +1，用户能重新抢。

### 6.9.1 查询：缓存 → 路由 → 订单

```java
@GetMapping("/{orderId}")
public Result getOrder(@PathVariable Long orderId) {
    Long userId = UserHolder.getUser().getId();

    // 1. 缓存：创建订单时写入，60s，挡住“异步落单”的窗口
    VoucherOrder cached = redisCache.get(RedisKey.dbSeckillOrder(orderId), VoucherOrder.class);
    if (cached != null) {
        if (!cached.getUserId().equals(userId)) {
            return Result.fail("无权查看");
        }
        return Result.ok(cached);
    }

    // 2. 路由表：orderId → userId，顺便确认订单已落库
    VoucherOrderRouter router = routerService.lambdaQuery()
            .eq(VoucherOrderRouter::getOrderId, orderId)
            .one();
    if (router == null) {
        // 异步落单还没完成，或者消息失败被回滚了；让前端隔 200ms 重试，30s 后按失败处理
        return Result.fail("订单创建中，请稍后");
    }
    if (!router.getUserId().equals(userId)) {
        return Result.fail("无权查看");
    }

    // 3. 订单表
    VoucherOrder order = getById(orderId);
    return order == null ? Result.fail("订单创建中，请稍后") : Result.ok(order);
}
```

plus 的 `getSeckillVoucherOrder` 只返回 orderId（先查 `db:seckill:order:{orderId}` 缓存，再查路由表）；因为它前端还有别的详情接口。你的项目直接返回订单更实用，但**一定要校验 `userId`**，否则谁都能按 orderId 查别人的订单。

### 6.9.2 取消：DB 事务 + Redis 回滚

```java
@Override
@Transactional(rollbackFor = Exception.class)
public Boolean cancel(Long voucherId) {
    Long userId = UserHolder.getUser().getId();

    VoucherOrder order = lambdaQuery()
            .eq(VoucherOrder::getUserId, userId)
            .eq(VoucherOrder::getVoucherId, voucherId)
            .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
            .one();
    if (order == null) {
        throw new BizException("订单不存在");
    }

    SeckillVoucher sv = seckillVoucherService.lambdaQuery()
            .eq(SeckillVoucher::getVoucherId, voucherId)
            .one();
    if (sv == null) {
        throw new BizException("秒杀券不存在");
    }

    // 1. 订单状态
    boolean updated = lambdaUpdate()
            .set(VoucherOrder::getStatus, OrderStatus.CANCEL.getCode())
            .set(VoucherOrder::getUpdateTime, LocalDateTime.now())
            .eq(VoucherOrder::getId, order.getId())
            .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
            .update();
    if (!updated) {
        throw new BizException("取消失败，请重试");
    }

    // 2. DB 库存 +1（建议 SQL 带 stock < init_stock 上限）
    int stockBefore = sv.getStock();
    if (!seckillVoucherService.rollbackStock(voucherId)) {
        throw new BizException("恢复库存失败");
    }

    // 3. 恢复流水：恢复方向 before=9 / after=10
    reconcileLogService.save(new VoucherReconcileLog()
            .setId(idGenerator.nextId())
            .setOrderId(order.getId())
            .setUserId(userId)
            .setVoucherId(voucherId)
            .setBeforeQty(stockBefore)
            .setChangeQty(1)
            .setAfterQty(stockBefore + 1)
            .setTraceId(idGenerator.nextId())
            .setLogType(LogType.RESTORE.getCode())
            .setBusinessType(BusinessType.CANCEL.getCode())
            .setReconciliationStatus(ReconciliationStatus.PENDING.getCode())
            .setCreateTime(LocalDateTime.now())
            .setUpdateTime(LocalDateTime.now()));

    // 4. Redis 回滚放到事务提交后，避免“DB 回滚了、Redis 已经改了”
    afterCommit(() -> rollbackService.restore(
            voucherId, userId, order.getId(),
            stockBefore, stockBefore + 1, true, "cancel"));

    return true;
}

private void afterCommit(Runnable action) {
    TransactionSynchronizationManager.registerSynchronization(
            new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
}
```

plus 的 `cancel` 是：

```java
boolean updateResult = lambdaUpdate()
        .set(VoucherOrder::getStatus, OrderStatus.CANCEL.getCode())
        .set(VoucherOrder::getUpdateTime, LocalDateTimeUtil.now())
        .eq(VoucherOrder::getUserId, UserHolder.getUser().getId())
        .eq(VoucherOrder::getVoucherId, cancelVoucherOrderDto.getVoucherId())
        .update();

long traceId = snowflakeIdGenerator.nextId();
// ... 构造 VoucherReconcileLogDto（RESTORE / CANCEL）
boolean saveReconcileLogResult = voucherReconcileLogService.saveReconcileLog(dto);
boolean rollbackStockResult = seckillVoucherService.rollbackStock(voucherId);

Boolean result = updateResult && saveReconcileLogResult && rollbackStockResult;
if (result) {
    redisVoucherData.rollbackRedisVoucherData(...);   // ← 在事务里执行
    redisCache.delForHash(...);                        // 订阅状态
    redisCache.incrementScoreForSortedSet(...);        // Top 买家 -1
    autoIssueVoucherToEarliestSubscriber(...);         // 自动发给最早订阅者
}
return result;
```

**一个必须指出的问题**：plus 把 `redisVoucherData.rollbackRedisVoucherData(...)` 写在 `@Transactional` 方法体里。如果后面 `autoIssueVoucherToEarliestSubscriber` 抛异常，或者事务提交失败，Redis 已经改了，DB 回滚——又是不一致。正确做法是 `TransactionSynchronization.afterCommit` 里做 Redis 操作。plus 这里有改进空间，你按上面的写法来。

另外：

- `rollbackStock` 的 SQL 是 `UPDATE ... SET stock = stock + 1`，没有 `WHERE stock < init_stock` 之类的上限；取消多了会超过初始库存。建议加 `AND stock < init_stock`。
- 取消后要不要“自动发给订阅者”是第 8 章的事；本章先把取消做对。

---

## 6.10 对账：Redis 流水 vs DB 订单

> **你的文件**：新增 `ReconciliationTaskService`、`@Scheduled` 任务
> **现在**：没有对账，Redis 和 DB 对不上只能靠人肉发现。
> **改成**：定时扫 Redis 的 `seckill:trace:log:{voucherId}` 和 DB 的订单/流水，做三件事：补流水、删脏库存、标记异常。
> **为什么**：再多的补偿代码也有漏网之鱼。对账是最后一道防线，也是你做“秒杀系统”和“玩具项目”的分界线。
> **参考 plus**：`ReconciliationTaskServiceImpl`（`hmdp-plus/.../service/impl/ReconciliationTaskServiceImpl.java`）、`VoucherReconcileLogServiceImpl`。
> **验证**：手动删一条订单但保留 Redis 流水，跑对账，库存 key 应被删除、用户应被 `srem`、流水应被清理。

### 6.10.1 三份数据，三种状态

```text
Redis:
  seckill:stock:{voucherId}          当前可售库存
  seckill:user:{voucherId}           已抢到的用户
  seckill:trace:log:{voucherId}      HASH: traceId → {logType, orderId, userId, before/after}

DB:
  tb_voucher_order                   订单（id, user_id, voucher_id, status, reconciliation_status）
  tb_voucher_reconcile_log           每次扣减/恢复的流水
  tb_voucher_order_router            orderId → userId
```

正常情况：每条 Redis DEDUCT 流水都有一条 DB DEDUCT 流水 + 一条订单；每条 RESTORE 流水都对应一次回滚/取消。

异常情况：

| 现象 | 含义 | 处理 |
|---|---|---|
| Redis 有 DEDUCT，DB 没订单/没流水，且超过 10s | 扣了没落单 | 删库存 key、`srem` 用户、删 Redis 流水 |
| DB 有订单，Redis 没流水 | 漏记流水 | 用 DB 流水回填 Redis |
| DB 流水条数 > 2（同一订单） | 重复扣减/重复补偿 | 标记订单“异常”，人工介入 |
| Redis 流水在，DB 流水在，但数量对不上 | 数据不一致 | 标记“不一致”，删库存 key 强制重载 |

### 6.10.2 任务代码（简化版）

```java
@Slf4j
@Component
@RequiredArgsConstructor
public class ReconciliationTask {

    private final ISeckillVoucherService seckillVoucherService;
    private final IVoucherOrderService voucherOrderService;
    private final IVoucherReconcileLogService reconcileLogService;
    private final StringRedisTemplate redis;
    private final RedissonClient redisson;

    /** 每 5 分钟跑一次 */
    @Scheduled(cron = "0 */5 * * * ?")
    public void run() {
        RLock lock = redisson.getLock("lock:reconcile:seckill");
        if (!lock.tryLock()) {
            return;
        }
        try {
            List<SeckillVoucher> list = seckillVoucherService.list();
            for (SeckillVoucher sv : list) {
                reconcile(sv.getVoucherId());
            }
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void reconcile(Long voucherId) {
        String traceKey = RedisKey.seckillTrace(voucherId);
        Map<Object, Object> traceMap = redis.opsForHash().entries(traceKey);
        if (traceMap.isEmpty()) {
            return;
        }

        for (Map.Entry<Object, Object> e : traceMap.entrySet()) {
            String traceId = String.valueOf(e.getKey());
            cn.hutool.json.JSONObject trace = JSONUtil.parseObj(String.valueOf(e.getValue()));
            if (trace.getInt("logType") != LogType.DEDUCT.getCode()) {
                continue;
            }

            Long orderId = trace.getLong("orderId");
            VoucherOrder order = voucherOrderService.getById(orderId);
            if (order != null) {
                continue;   // 落单成功，正常
            }

            // 给消费者 10s + 2s 的缓冲，别把正在处理的消息误判
            long ts = trace.getLong("ts");
            if (System.currentTimeMillis() - ts < 12_000L) {
                continue;
            }

            log.error("发现 Redis 扣减但 DB 无订单，voucherId={}, orderId={}", voucherId, orderId);
            // 1. 删库存 key，强制从 DB 重载
            redis.delete(RedisKey.seckillStock(voucherId));
            // 2. 放开用户资格
            redis.opsForSet().remove(RedisKey.seckillUser(voucherId),
                    String.valueOf(trace.getLong("userId")));
            // 3. 删 Redis 流水
            redis.opsForHash().delete(traceKey, traceId);
        }
    }
}
```

这是简化版：`HGETALL` 全量加载只适合小活动；量大时用 `HSCAN` 分批，或按 trace 时间范围扫。`@Scheduled` 扫所有券也一样，数据量大要分页/分片。

plus 的 `ReconciliationTaskServiceImpl` 更完整：

- `redisDeductTraceWithoutDbOrder`：Redis 有扣减、DB 无订单 → 删库存 key + `srem` + 删流水；
- `backfillMissingTraceLogs`：DB 有流水、Redis 没流水 → 回填；
- 每个订单的流水条数只能是 1 或 2（扣减 + 可能的恢复），超过就标记 `ABNORMAL`；
- 最后把订单和对账日志的 `reconciliation_status` 标成 `CONSISTENT/ABNORMAL`。

它靠 `AopContext.currentProxy()` 调 `@Transactional` 的 `markOrderStatus`，前提是启动类有 `@EnableAspectJAutoProxy(exposeProxy = true)`。你的 `HmDianPingApplication` 已经有这个注解，别删。

**plus 的一个 bug，别抄**：

```java
.le(VoucherOrder::getCreateTime,
    LocalDateTimeUtil.offset(LocalDateTimeUtil.now(), 2, ChronoUnit.MINUTES))
```

这是“创建时间 ≤ 现在 + 2 分钟”，等于**所有订单**，过滤条件形同虚设。本意应该是“创建时间 ≤ 现在 - 2 分钟”（只对账两分钟前的老订单）。你改成：

```java
.le(VoucherOrder::getCreateTime, LocalDateTime.now().minusMinutes(2))
```

### 6.10.3 对账的触发方式

plus 是暴露一个 HTTP 接口 `POST /voucher-order/reconciliation/task/all` 手动触发。你的项目没有任务调度框架，用 Spring 的 `@Scheduled` 就够：

```java
@SpringBootApplication
@EnableScheduling
public class HmDianPingApplication { ... }
```

多实例部署时，`@Scheduled` 会在每个实例都跑，所以要用 Redisson 锁（上面代码已加）。数据量大以后，再换成 XXL-JOB/ElasticJob。

---

## 6.11 验证与故障注入

> **验证原则**：秒杀系统的正确性，不能靠“点一下成功了”，要靠**不变量**和**故障注入**。

### 6.11.1 五个不变量

每次压测/故障注入后，检查：

```sql
-- 1. 不超卖
SELECT voucher_id, stock FROM tb_seckill_voucher WHERE stock < 0;   -- 必须为空

-- 2. 订单数 ≤ 初始库存
SELECT sv.voucher_id, sv.init_stock, COUNT(o.id) AS orders
FROM tb_seckill_voucher sv
LEFT JOIN tb_voucher_order o
  ON o.voucher_id = sv.voucher_id AND o.status = 1
GROUP BY sv.voucher_id, sv.init_stock
HAVING orders > sv.init_stock;                                     -- 必须为空

-- 3. 一人一单（有效订单）
SELECT user_id, voucher_id, COUNT(*) c
FROM tb_voucher_order
WHERE status = 1
GROUP BY user_id, voucher_id
HAVING c > 1;                                                      -- 必须为空

-- 4. 订单必有路由
SELECT o.id FROM tb_voucher_order o
LEFT JOIN tb_voucher_order_router r ON r.order_id = o.id
WHERE r.id IS NULL;                                                -- 必须为空

-- 5. 成功订单必有扣减流水
SELECT o.id FROM tb_voucher_order o
LEFT JOIN tb_voucher_reconcile_log l
  ON l.order_id = o.id AND l.log_type = -1 AND l.business_type = 1
WHERE o.status = 1 AND l.id IS NULL;                               -- 必须为空
```

Redis 侧：

```bash
# 库存 key 的 TTL 应该还在
redis-cli TTL 'seckill:stock:{1}'

# 流水数量应 ≈ 成功订单数 + 回滚次数
redis-cli HLEN 'seckill:trace:log:{1}'

# 不应该再有 stream
redis-cli EXISTS stream.orders      # 切换完成后应为 0
```

### 6.11.2 六个故障注入实验

| # | 操作 | 预期 |
|---|---|---|
| 1 | 停掉 Kafka，再秒杀 | Lua 扣减成功；send 失败；Redis 回滚（库存恢复、用户移除）；DB 无订单；用户可重试 |
| 2 | 停掉消费者，秒杀 10 单，等 15s 再启动（确保 group 已有 committed offset） | 10 条消息延迟 > 10s，全部丢弃 + 回滚；DB 无订单；无超卖 |
| 3 | 消费者里手动抛异常（模拟 DB 挂） | Redis 回滚 + 恢复流水；DB 无订单；日志有 `consume failed` |
| 4 | 同一条消息重复投递（同 orderId） | 第二次查重命中；DB 只有一单；不重复扣库存；用户不被 `srem` |
| 5 | `redis-cli DEL seckill:stock:{id}` 后秒杀 | `loadVoucherStock` 从 DB 回填；库存正确；不报“库存不足” |
| 6 | 取消订单后再次秒杀 | DB 库存 +1；Redis 资格恢复；能再次下单；只有一条有效订单 |

实验 1 的做法：

```bash
# 停 Kafka（或改错 bootstrap-servers）
docker stop kafka

# 秒杀
curl -X POST 'http://localhost:8081/voucher-order/seckill/1?accessToken=xxx' \
  -H 'authorization: xxx'

# 检查
redis-cli GET 'seckill:stock:{1}'        # 应恢复原值
redis-cli SISMEMBER 'seckill:user:{1}' 用户id   # 应为 0
```

注意：`send` 是异步的，失败回调可能晚几百毫秒；但如果 Kafka **完全不可达**，默认 `delivery.timeout.ms = 120s`，回调要等两分钟——库存被占两分钟，这不可接受。所以 6.6.3 的配置里把它调到了 5s；测试时也按 5s 等，别只等 1 秒。

### 6.11.3 压测

```bash
# 1000 请求，100 并发
ab -n 1000 -c 100 -p /tmp/body.json -T application/json \
  'http://localhost:8081/voucher-order/seckill/1?accessToken=xxx'
```

观察：

- 接口 RT：P99 应该 < 50ms（只碰 Redis + 发 Kafka）；
- Redis 库存：单调递减，不为负；
- Kafka lag：消费能力 ≥ 生产速度，否则加分区/消费者；
- DB 订单数：最终等于 `init_stock - 剩余库存`；
- 对账任务：跑完后 `reconciliation_status` 全部为 4（一致）。

### 6.11.4 日志与指标

最少加这些日志/计数：

```text
seckill.request          请求数
seckill.lua.fail         各返回码计数（10002/10003/10005/10006...）
seckill.kafka.send.fail  发送失败
seckill.consume.success  消费成功
seckill.consume.fail     消费失败
seckill.rollback.success 回滚成功
seckill.rollback.fail    回滚失败（要告警）
seckill.reconcile.dirty  对账发现的脏数据
```

plus 用 Micrometer 记了 `seckill_access_token_*`、`seckill_rollback_*` 这些指标；你先把日志打对，第 9 章再接 Prometheus。

---

## 6.12 本章改动清单

### 6.12.1 文件级

| 文件 | 动作 |
|---|---|
| `src/main/resources/seckill.lua` | 重写：KEYS + 时间窗 + 状态 + 流水；删 `XADD` |
| `src/main/resources/lua/seckillVoucher.lua` | 新增（或直接用上面的 `seckill.lua`） |
| `src/main/resources/lua/seckillVoucherRollBack.lua` | 新增 |
| `src/main/resources/lua/seckill_access_token.lua` | 新增 |
| `src/main/resources/lua/rate_limit_fixed.lua` | 新增 |
| `src/main/java/com/hmdp/lua/SeckillVoucherOperate.java` | 新增 |
| `src/main/java/com/hmdp/lua/SeckillVoucherDomain.java` | 新增 |
| `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` | 重写：删 Stream，改 Kafka 生产；`createVoucherOrder` 改消息入参 + 抛异常 + 路由/流水 |
| `src/main/java/com/hmdp/service/IVoucherOrderService.java` | 删 `createVoucherOrder(VoucherOrder)`/`handleVoucherOrder`，加 `createVoucherOrder(SeckillVoucherMessage)`、查询、取消 |
| `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java` | `addSeckillVoucher` 改 afterCommit + TTL；`addVoucher` 走统一入口 |
| `src/main/java/com/hmdp/service/ISeckillVoucherService.java` | 加 `loadVoucherStock`、`queryByVoucherId`、`rollbackStock` |
| `src/main/java/com/hmdp/service/impl/SeckillVoucherServiceImpl.java` | 实现上面三个方法 |
| `src/main/java/com/hmdp/mapper/SeckillVoucherMapper.java` | 加 `@Update("UPDATE ... SET stock = stock + 1 WHERE voucher_id = #{voucherId} AND stock < init_stock")` |
| `src/main/java/com/hmdp/controller/VoucherOrderController.java` | 加令牌、限流、查询、取消 |
| `src/main/java/com/hmdp/controller/VoucherController.java` | `addVoucher` 走 Service，不直接 `save` |
| `src/main/java/com/hmdp/mq/SeckillVoucherProducer.java` | 新增 |
| `src/main/java/com/hmdp/mq/SeckillVoucherConsumer.java` | 新增 |
| `src/main/java/com/hmdp/mq/message/SeckillVoucherMessage.java` | 新增 |
| `src/main/java/com/hmdp/service/SeckillRollbackService.java` | 新增 |
| `src/main/java/com/hmdp/service/impl/VoucherOrderRouterServiceImpl.java` | 新增（按 orderId 查路由） |
| `src/main/java/com/hmdp/service/impl/VoucherReconcileLogServiceImpl.java` | 新增（写/查对账流水） |
| `src/main/java/com/hmdp/entity/VoucherOrderRouter.java` | 新增 |
| `src/main/java/com/hmdp/entity/VoucherReconcileLog.java` | 新增 |
| `src/main/java/com/hmdp/entity/RollbackFailureLog.java` + `service/RollbackFailureLogService.java` | 新增（补偿失败落库） |
| `src/main/java/com/hmdp/enums/{LogType,BusinessType,OrderStatus,ReconciliationStatus}.java` | 新增 |
| `src/main/java/com/hmdp/task/ReconciliationTask.java` | 新增 |
| `src/main/resources/application.yaml` | 加 `spring.kafka.*` |
| `pom.xml` | 加 `spring-kafka` |

### 6.12.2 分阶段提交（别一次改完）

```text
commit 1  表结构 + 实体 + 枚举（不改逻辑，能编译）
commit 2  VoucherServiceImpl：afterCommit + TTL + loadVoucherStock
commit 3  Lua 重写 + SeckillVoucherOperate + Kafka 生产/消费（同一次提交，保证链路完整）
commit 4  灰度接单：新链路跑，旧 Stream 代码保留但不启动，观察 1 天
commit 5  删 Stream 代码、删 stream.orders
commit 6  令牌 + 限流
commit 7  订单查询 + 取消
commit 8  对账任务 + 故障注入
```

**注意**：`commit 3` 不能只改一半。Lua 不再 `XADD`、但 Kafka 生产/消费还没上，链路就断了。要么同一次提交把生产/消费补齐，要么用开关让“旧 Stream / 新 Kafka”二选一，**绝不能两个消费者同时处理同一批订单**。

每一步都能回滚，每一步都有验证。**别学“一把梭”**。

### 6.12.3 自检清单

- [ ] 能画出秒杀请求从 Controller 到 DB 的完整时序
- [ ] 能解释为什么 Lua 里不能再 `XADD`，以及失去原子性后怎么补
- [ ] 能说出 `XGROUP`/`XACK`/PEL 三个概念，以及你旧代码错在哪
- [ ] 能解释为什么回滚是 `DEL` 库存 key 而不是 `INCRBY 1`
- [ ] 能解释 `UserHolder` 为什么在消费者里是空的
- [ ] 能解释 `@Transactional` 自调用为什么失效
- [ ] 能手写“查重 → 扣库存 → 写订单 → 写路由 → 写流水”的事务
- [ ] 能构造出“Redis 扣了、DB 没单”的场景，并用对账修好
- [ ] 能在停 Kafka/停消费者/重复消息三种故障下保证不超卖
