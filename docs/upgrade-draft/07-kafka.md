# 7. Kafka/MQ 深潜：从 Redis Stream 到 Kafka

> 本章面向“已经会用 Redis Stream 做异步下单，但没有系统用过 Kafka”的读者。
> 目标不是背概念，而是把 `hm-dianping` 现有的 `stream.orders` 链路换成 Kafka 之后，
> 你能说清楚：消息在哪、为什么可能丢、为什么可能重、出了问题去哪看、怎么补。
>
> 基线版本：目标项目升级到 JDK17 + Spring Boot 3.5.x + Spring Kafka 3.x；
> 参考项目 `hmdp-plus` 使用 Spring Boot 3.5.4 + Spring Kafka。
> 如果你还在 Boot 2.6 / JDK8，代码里的 `jakarta.annotation.Resource` 要换回 `javax.annotation.Resource`，
> 其余 Kafka 客户端 API 基本一致。
>
> 分工：`06-seckill.md` 负责令牌、限流、Lua、订单路由；本章只讲 MQ 本身和“从 Stream 迁到 Kafka”的可靠性问题。
> 两章会有少量代码重叠，以 06 的业务流程为准，以本章的 MQ 细节为准。

---

## 目录

- [7.0 先定位：你现在的 Redis Stream 链路](#70-先定位你现在的-redis-stream-链路)
- [7.1 为什么需要 MQ：从秒杀链路说起](#71-为什么需要-mq从秒杀链路说起)
- [7.2 Kafka 核心概念：只讲这个项目会用到的](#72-kafka-核心概念只讲这个项目会用到的)
- [7.3 Spring Kafka 配置：application.yml 逐项拆解](#73-spring-kafka-配置applicationyml-逐项拆解)
- [7.4 消息模型：MessageExtend 与业务消息](#74-消息模型messageextend-与业务消息)
- [7.5 生产端可靠性：异步发送、回调、回滚与 Outbox](#75-生产端可靠性异步发送回调回滚与-outbox)
- [7.6 消费端可靠性：手动 ACK、幂等、超时与 Lag](#76-消费端可靠性手动-ack幂等超时与-lag)
- [7.7 重试与 DLQ：DefaultErrorHandler、停车场、人工重放](#77-重试与-dqldefault-errorhandler停车场人工重放)
- [7.8 延迟消息：Kafka 不支持，怎么办](#78-延迟消息kafka-不支持怎么办)
- [7.9 顺序、重复、事务与一致性](#79-顺序重复事务与一致性)
- [7.10 从 Redis Stream 迁移：映射表与改造步骤](#710-从-redis-stream-迁移映射表与改造步骤)
- [7.11 运维命令与观测](#711-运维命令与观测)
- [7.12 六个实验](#712-六个实验)
- [7.13 上线检查清单](#713-上线检查清单)
- [7.14 常见问题与自测](#714-常见问题与自测)

---

## 7.0 先定位：你现在的 Redis Stream 链路

### 7.0.1 现在的代码

你的秒杀链路集中在两个文件：

- `D:\java-project\xaingmu\hm-dianping\src\main\java\com\hmdp\service\impl\VoucherOrderServiceImpl.java`
- `D:\java-project\xaingmu\hm-dianping\src\main\resources\seckill.lua`

生产端在 `seckillVoucher()` 里：

1. 生成 `orderId`；
2. 执行 `seckill.lua`；
3. Lua 内 `GET stock` → `SISMEMBER orderKey` → `INCRBY stock -1` → `SADD orderKey` → `XADD stream.orders`；
4. 返回 `Result.ok()`。

消费端是 `@PostConstruct init()` 启动的一个单线程 `VoucherOrderHandler`：

```text
XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >
  → BeanUtil.fillBeanWithMap(...)
  → handleVoucherOrder(order)
      → Redisson lock:order:{userId}
      → proxy.createVoucherOrder(order)   // @Transactional
  → XACK stream.orders g1 <recordId>
异常 → handlerPendingList()
      → XREADGROUP ... STREAMS stream.orders 0   // 读 PEL
      → createVoucherOrder(order)
      → XACK "s1" ...                            // 已知 bug：流名写错
```

### 7.0.2 它现在能跑，但埋了五个雷

| # | 问题 | 后果 |
|---|---|---|
| 1 | 单线程消费，`XREADGROUP` 一次一条 | 吞吐有上限，扩容只能加实例并拆 stream |
| 2 | `handlerPendingList()` 里 `XACK("s1", ...)` 写错流名 | 孤儿消息永远留在 PEL，反复被读 |
| 3 | `handlerPendingList()` 没走 Redisson 锁 | 同一用户并发重复建单窗口 |
| 4 | 没有重试/DLQ/告警 | 一条毒消息卡住整个消费循环 |
| 5 | 消息结构是 `Map` 字段，没有版本号、没有消息 ID | 字段变更、排查、幂等都靠猜 |

这五个雷不是“Redis Stream 不行”，而是“当前实现只做到了 demo 级可靠”。
Kafka 不是银弹，它会把这些问题换一种形式摆到你面前：
分区、位点、重平衡、副本、保留策略、消费者组、DLQ。
所以这一章先讲清楚 Kafka 的“物理事实”，再讲怎么把代码改对。

### 7.0.3 升级后的目标链路

```text
请求线程
  → 校验券/用户/活动时间（缓存）
  → Lua：扣 Redis 库存 + 记录用户 + 写 trace（原子）
  → 构造 SeckillVoucherMessage
  → KafkaTemplate.send(topic, key=userId, MessageExtend)
  → 立即返回 orderId

Kafka topic: hmdp-seckill_voucher_topic
  ├─ partition 0
  ├─ partition 1
  └─ partition 2

消费端（consumer group: create_voucher_order）
  → @KafkaListener 拉取
  → AbstractConsumerHandler.convert
  → beforeConsume：延迟检查/基础校验
  → doConsume：createVoucherOrderV2（DB 事务：查重、扣库存、建单、路由、对账）
  → 成功 → Acknowledgment.acknowledge()
  → 失败 → DefaultErrorHandler 重试/进 DLQ
```

记住一句话：

> **Redis 负责“抢资格”，Kafka 负责“传命令”，MySQL 负责“记账”，对账负责“兜底”。**
> 四者不是互相替代，而是各自干各自的活。

---

## 7.1 为什么需要 MQ：从秒杀链路说起

### 7.1.1 同步下单为什么扛不住

最朴素的秒杀：

```text
HTTP 请求
  → 查券
  → 查库存
  → 扣库存（UPDATE stock = stock - 1 WHERE stock > 0）
  → 写订单
  → 返回
```

问题不在“代码写得对不对”，而在“所有事情都挤在请求线程里”：

- 数据库连接池是有限的，峰值一来就被打满；
- 行锁/间隙锁让同一张券的更新串行化；
- 任何一个慢查询都会把 Tomcat 线程拖住；
- 失败是“一起失败”，没有缓冲带；
- 无法把“下单”这件事延后、重放、审计。

### 7.1.2 异步下单解决了什么

```text
请求线程：校验 + 扣 Redis + 发消息 + 返回 orderId   （快）
消费线程：慢慢写 MySQL                              （稳）
```

四个收益：

1. **削峰**：请求线程只做 Redis 原子操作和一次发送，DB 按自己的节奏消费。
2. **解耦**：下单接口不依赖订单表的写入延迟；后续加积分、发券、通知，不用改主链路。
3. **失败隔离**：DB 抖动时消息留在 Kafka，恢复后继续消费；不会把请求线程全部拖死。
4. **可重放**：消息在 retention 内可以重新消费，用于修数据、补逻辑、审计。

### 7.1.3 MQ 不解决什么

必须提前说清楚，否则你会对它产生错误期待：

| 你以为 MQ 能解决 | 实际 |
|---|---|
| 消息一定不丢 | 生产、Broker、消费、ACK 每一段都可能丢，要靠配置 + 对账 |
| 消息一定不重 | 默认是 at-least-once，重复是常态，要靠幂等 |
| 消息一定有序 | 只有同一 partition 内有序；key 选错就没有 |
| 分布式事务 | Kafka 事务只覆盖 Kafka 本身，不覆盖 MySQL/Redis |
| 延迟消息 | Kafka 没有原生延迟，要自己搭 |
| 自动重试 | 要配 `DefaultErrorHandler`/`@RetryableTopic`，否则默认行为可能不是你想要的 |

### 7.1.4 Redis Stream vs Kafka：一张表说清

| 维度 | Redis Stream | Kafka |
|---|---|---|
| 存储 | 内存为主，RDB/AOF 持久化 | 磁盘日志，顺序写 |
| 吞吐 | 单 key 受 Redis 单线程限制，几万级 | 分区并行，十万级以上很常见 |
| 分区/并行 | 一个 stream 是一个 key，天然单点；要并行得拆多个 stream | topic 多 partition，天然并行 |
| 消费组 | `XGROUP`，PEL，`XACK`，`XAUTOCLAIM` | consumer group，offset 提交，rebalance |
| 位点 | PEL + last-delivered-id | 每分区 committed offset |
| 重平衡 | 无（消费者自己抢） | 有，消费者增减会触发分区重分配 |
| 副本 | 依赖 Redis 主从/哨兵/集群 | partition replica + ISR |
| 保留 | `MAXLEN`/`MINID`，或删除 key | `retention.ms`/`retention.bytes`，按段删除 |
| 顺序 | 单 stream 内有序 | 单 partition 内有序 |
| 延迟消息 | 可用 `ZSET` + 轮询自己搭 | 不支持，需外部方案 |
| 事务 | `MULTI/EXEC`，Lua | producer transaction + `read_committed` |
| 运维 | Redis 一套，轻 | Kafka 一套，重（磁盘、分区、副本、组） |
| 适合 | 轻量异步、站内消息、小规模订单、已有 Redis | 订单主链路、审计、重放、多实例水平扩展 |

### 7.1.5 什么时候 Redis Stream 就够了

- 单机/小流量，订单量每天几万以内；
- 消费逻辑简单，失败可以人工补；
- 不需要长期保留和审计；
- 团队不想维护 Kafka。

你现在的项目就处在这个阶段，所以 Stream 能跑。
但一旦出现下面任意一条，Kafka 的收益就会超过它的运维成本：

- 需要 3 个以上实例同时消费，且不想手动拆 stream；
- 需要按用户/券分区，保证同一业务键有序；
- 需要 7 天以上的消息保留，用于重放/审计；
- 需要成熟的 lag、DLQ、消费组监控；
- 需要和外部系统（数据平台、风控、搜索）共用一条事件流。

### 7.1.6 本项目的选型结论

| 场景 | 选型 | 理由 |
|---|---|---|
| 秒杀下单 | **Kafka** | 需要分区、消费组、重试、DLQ、审计 |
| 缓存失效广播 | **Kafka**（plus 已这么做） | 多实例广播、可观测；但注意随机 group 的语义 |
| 开抢提醒 | **Redisson 延迟队列** | 量大、精度要求秒级、可容忍偶发丢失 |
| 订单超时关闭 | **DB 定时扫描** 或 **延迟 topic** | 必须可靠，不能丢；DB 扫描最简单可控 |
| 分布式锁/库存 | **Redis** | 原子、低延迟，不需要 MQ |
| 对账日志 | **MySQL** | 需要查询、审计、人工处理 |

> 不要把“所有异步”都塞进 Kafka。Kafka 适合“事件/命令”，不适合“定时器”和“短 TTL 状态”。

---

## 7.2 Kafka 核心概念：只讲这个项目会用到的

### 7.2.1 一张图

```text
                    ┌─────────────────────────────┐
                    │        Kafka Cluster        │
                    │                             │
  Producer ────────▶│  Topic: hmdp-seckill...     │
                    │   ┌─────────┐ ┌─────────┐   │
                    │   │Partition│ │Partition│   │
                    │   │    0    │ │    1    │   │
                    │   │ leader  │ │ leader  │   │
                    │   │ follower│ │ follower│   │
                    │   └────┬────┘ └────┬────┘   │
                    └────────┼───────────┼────────┘
                             │           │
                    ┌────────▼───┐  ┌────▼───────┐
                    │ Consumer A │  │ Consumer B │
                    │ group=order│  │ group=order│
                    └────────────┘  └────────────┘
```

### 7.2.2 broker / controller

- **broker**：一个 Kafka 服务进程，负责收发消息、存盘、副本同步。`bootstrap-servers` 里写的是 broker 地址。
- **controller**：集群里负责管理元数据、分区 leader 选举的 broker。KRaft 模式下由 controller 角色承担，不再依赖 ZooKeeper。
- 生产环境至少 3 个 broker；本地学习 1 个就够，但要知道 1 个 broker 没有真正的高可用。

### 7.2.3 topic / partition

- **topic**：逻辑上的消息分类，比如 `hmdp-seckill_voucher_topic`。
- **partition**：topic 的物理分片，每个 partition 是一个有序、追加写的日志文件。
- **partition 是 Kafka 并行和有序的最小单位**。

关键事实：

1. 同一 partition 内，消息按 offset 严格有序。
2. 不同 partition 之间，顺序不保证。
3. 一个 topic 的 partition 数在创建时决定，后续可以增加，但不能减少。
4. 增加 partition 会改变 key 到 partition 的映射，**旧 key 的顺序保证会被打破**，生产环境要谨慎。

### 7.2.4 offset

- offset 是消息在 **某个 partition** 内的位置，从 0 开始递增。
- 它不是全局 ID，也不是“第几条消息”。
- 消费者提交的是“我下一条要消费的位置”，即 `committed offset`。
- 同一个 group 在不同 partition 各有一个 committed offset。
- 不同 group 之间互不影响，可以各自从不同位置读。

```text
partition 0:  offset 0 1 2 3 4 5 6 7 ...
                          ▲
                          └── group A committed offset = 3（下一条读 3）
group B committed offset = 7（下一条读 7）
```

### 7.2.5 replica / leader / follower / ISR

- 每个 partition 可以有多个 **replica**（副本），分布在不同的 broker。
- 其中一个是 **leader**，生产者和消费者只和 leader 交互。
- 其他是 **follower**，不断从 leader 拉取消息，保持同步。
- **ISR（In-Sync Replicas）**：当前与 leader 保持同步的副本集合。
- `acks=all` 表示 leader 要等到 ISR 里所有副本都写入才返回成功。
- `min.insync.replicas` 是 topic/broker 配置，表示“至少多少个 ISR 才允许写入”。

三个常见误区：

| 误区 | 事实 |
|---|---|
| `acks=all` 就一定不丢 | 如果 `replication.factor=1`，ISR 只有 leader，leader 挂了照样丢 |
| 副本越多越好 | 副本多写放大、延迟高；通常 3 副本足够 |
| `acks=1` 也还行 | leader 写入成功就返回，leader 挂掉且未同步的消息会丢 |

生产建议：

```text
replication.factor = 3
min.insync.replicas = 2
acks = all
unclean.leader.election.enable = false
```

本地单 broker 只能是 `replication.factor=1`、`min.insync.replicas=1`，
这时候 `acks=all` 只代表“leader 写完了”，不代表有冗余。

### 7.2.6 HW / LEO

- **LEO（Log End Offset）**：leader 当前最后一条消息的下一个位置。
- **HW（High Watermark）**：ISR 里所有副本都同步到的位置；消费者只能读到 HW 之前的消息（`read_uncommitted` 下）。
- **LSO（Last Stable Offset）**：事务场景下，`read_committed` 消费者只能读到 LSO 之前已提交的事务消息。

你不需要手算 HW/LEO，但看到“消息明明写进去了，消费者读不到”时，
要想到：副本没同步完、HW 没推进、或者事务没提交。

### 7.2.7 consumer group / rebalance

- **consumer group**：一组消费者共同消费一个 topic，组内每个 partition 只分给一个消费者。
- 同一个 group 的消费者数量超过 partition 数时，多出来的消费者空闲。
- **rebalance**：消费者加入/离开、订阅变化、partition 数变化时，重新分配 partition。

rebalance 的代价：

- 期间消费暂停（eager 协议会 stop-the-world）；
- 未提交的 offset 可能被重复消费；
- 频繁 rebalance 会导致 lag 飙升。

触发 rebalance 的常见原因：

| 原因 | 说明 |
|---|---|
| 消费者启动/停止 | 发布、扩容、缩容 |
| `max.poll.interval.ms` 超时 | 单条/一批处理太久，消费者被踢出组 |
| `session.timeout.ms` 超时 | 心跳线程没赶上 |
| 订阅的 topic 变化 | 比如正则订阅匹配到新 topic |
| partition 数变化 | 运维扩分区 |
| 消费者处理异常退出 | OOM、崩溃 |

减少 rebalance 的手段：

- 控制单条处理时间，确保小于 `max.poll.interval.ms`；
- 使用 cooperative sticky assignor（增量重平衡）；
- 配置 `group.instance.id` 做静态成员（滚动发布时减少抖动）；
- 避免在 listener 里做长时间阻塞操作。

### 7.2.8 retention

- Kafka 不是“消费完就删”，而是按 **retention** 删除。
- `retention.ms` 默认 7 天；`retention.bytes` 默认 -1（不按大小限制）。
- `cleanup.policy=delete` 按时间/大小删；`compact` 按 key 保留最新值。
- 消费者 lag 太大、停机时间超过 retention，消息会被删，之后无法重放。

订单 topic 建议：

```text
retention.ms = 1209600000   # 14 天，至少覆盖一次长假 + 故障恢复窗口
retention.bytes = -1        # 或按磁盘容量设置
```

DLQ topic 建议更长（30 天），因为要人工处理。

### 7.2.9 一条消息的完整生命周期

```text
Producer.send(topic, key, value)
  → 序列化
  → 按 key hash 选 partition（key=null 则 sticky）
  → 发往 partition leader
  → leader 追加写本地日志
  → follower 拉取并写入
  → ISR 满足 acks 要求
  → 返回 RecordMetadata(topic, partition, offset)
  → 消费者 poll 到消息
  → 反序列化
  → 业务处理
  → 提交 offset（手动 ACK）
  → 消息保留到 retention 到期，按段删除
```

### 7.2.10 概念映射到本项目

| Kafka 概念 | 本项目里的值 | 说明 |
|---|---|---|
| broker | `192.168.100.101:9092` / `localhost:9092` | `spring.kafka.bootstrap-servers` |
| topic | `hmdp-seckill_voucher_topic` | 下单主 topic |
| topic | `hmdp-seckill_voucher_cache_invalidation_topic` | 缓存失效广播 |
| topic | `hmdp-seckill_voucher_topic.DLQ` | 下单死信（建议补） |
| partition | 本地 3 个，生产按吞吐定 | 见 7.11 建 topic 命令 |
| key | 建议 `userId` | 同一用户进同一分区，保证用户维度有序 |
| group | `create_voucher_order` | `spring.kafka.consumer.group-id` |
| offset | 手动 ACK 后提交 | `ack-mode=manual_immediate` |
| replica | 本地 1，生产 3 | `replication-factor` |
| ISR | 本地 1，生产 2 | `min.insync.replicas` |
| retention | 默认 7 天 | 订单建议 14 天 |

---

## 7.3 Spring Kafka 配置：application.yml 逐项拆解

### 7.3.1 plus 的原始配置

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\resources\application.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: 192.168.100.101:9092
    producer:
      acks: all
      retries: 5
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
    consumer:
      group-id: create_voucher_order
      enable-auto-commit: false
      auto-offset-reset: latest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
    listener:
      ack-mode: manual_immediate
```

这段配置不是“随便抄的”，每一行都对应一个可靠性选择。下面逐项拆。

### 7.3.2 生产端配置

| 配置 | plus 值 | 作用 | 配错的后果 |
|---|---|---|---|
| `bootstrap-servers` | `192.168.100.101:9092` | 初始连接地址，客户端会自动发现 broker | 连不上/只能连到部分 broker |
| `acks` | `all` | leader 等 ISR 全部写入才确认 | `1` 可能丢；`0` 不等待，最快但最容易丢 |
| `retries` | `5` | 生产端自动重试次数 | 太小容易失败；太大可能重复（靠幂等） |
| `enable.idempotence` | `true` | 生产端幂等，避免重试造成重复 | `false` 时重试可能重复/乱序 |
| `max.in.flight...` | `5` | 每个连接最多 5 个未确认请求 | 幂等开启时允许 ≤5，保证重试顺序 |
| `key-serializer` | `StringSerializer` | key 按字符串写 | key 乱码/分区错 |
| `value-serializer` | `JsonSerializer` | 把 `MessageExtend` 写成 JSON 字节 | 消费端解析不了 |

#### acks

```text
acks=0：发出去就不管，可能丢
acks=1：leader 写入就返回，leader 挂且未同步会丢
acks=all：ISR 全部写入才返回，最可靠
```

`acks=all` 不是“绝对不丢”，还要配合：

```text
replication.factor >= 3
min.insync.replicas >= 2
unclean.leader.election.enable=false
```

如果 `min.insync.replicas=2`，但 ISR 只剩 1 个，生产者会收到
`NotEnoughReplicasException`，这是“宁可不可写，也不丢数据”的选择。

#### retries / delivery.timeout.ms

Kafka 3.x 的 `retries` 默认很大（接近无限），真正限制总时间的是
`delivery.timeout.ms`（默认 120 秒）。plus 显式写 `retries=5`，
意味着最多重试 5 次；如果每次 `request.timeout.ms` 很长，
可能还没到 5 次，`delivery.timeout.ms` 就先到了。

建议理解这三个时间的关系：

```text
delivery.timeout.ms >= linger.ms + request.timeout.ms
```

- `request.timeout.ms`：单次请求等 broker 响应的最长时间；
- `linger.ms`：发送前攒批时间；
- `delivery.timeout.ms`：从 send 到最终成功/失败的总预算；
- `retries`：最多重试次数，受 `delivery.timeout.ms` 约束。

#### 幂等与 max.in.flight

`enable.idempotence=true` 解决的是：

> 生产者重试时，同一条消息可能被 broker 写入多次。

它通过 producer id + sequence number 去重，保证 **单个 producer 会话、单个 partition** 内不重复。
它不是端到端 exactly-once，也不跨重启（除非配 transactional.id）。

约束：

- `acks` 必须是 `all`；
- `retries` 必须 > 0；
- `max.in.flight.requests.per.connection` 必须 ≤ 5。

如果 `max.in.flight > 1` 且没开幂等，重试可能导致消息乱序；
开了幂等后，Kafka 会保证重试消息的顺序。

#### 序列化

plus 的组合是：

```text
生产者：StringSerializer(key) + JsonSerializer(value)
消费者：StringDeserializer(key) + StringDeserializer(value)
```

为什么消费者不用 `JsonDeserializer`？

- `JsonSerializer` 会把 `MessageExtend` 序列化成 JSON 字节；
- 消费端用 `StringDeserializer` 拿到原始 JSON 字符串；
- `AbstractConsumerHandler.convert` 再用 fastjson 解析成 `MessageExtend<T>`。

这样做的好处：

- 消费端不依赖 `__TypeId__` 头，不被包名/类名绑定；
- 可以手动控制反序列化逻辑和异常处理；
- DLQ/控制台查看时就是可读 JSON。

坏处：

- 类型安全靠代码，字段改了要自己保证兼容；
- 如果生产者换成 `StringSerializer` + 手动 JSON，消费端不用改；
- 如果消费者改成 `JsonDeserializer`，要配 `spring.json.trusted.packages`，否则会报
  `The class ... is not in the trusted packages`。

> **关键：两端必须配套。**
> 生产端 `JsonSerializer` + 消费端 `StringDeserializer` 是 plus 的现状；
> 你不要只改一边。

### 7.3.3 消费端配置

| 配置 | plus 值 | 作用 | 配错的后果 |
|---|---|---|---|
| `group-id` | `create_voucher_order` | 消费组 ID | 改了就变成新组，从 `auto-offset-reset` 开始 |
| `enable-auto-commit` | `false` | 关闭自动提交 | `true` 可能在业务处理前就提交，丢消息 |
| `auto-offset-reset` | `latest` | 新组从最新开始 | `latest` 会跳过停机期间的消息；订单链路要评估 |
| `key-deserializer` | `StringDeserializer` | key 按字符串读 | 分区 key 乱码 |
| `value-deserializer` | `StringDeserializer` | value 按字符串读 | 与生产端 `JsonSerializer` 配套 |
| `ack-mode` | `manual_immediate` | 手动 ACK，调用即提交 | 自动 ACK 可能丢；手动忘记 ACK 会重复 |

#### auto-offset-reset 怎么选

| 值 | 行为 | 适用 |
|---|---|---|
| `latest` | 没有已提交 offset 时，从最新开始 | 实时性优先；新组不补历史 |
| `earliest` | 从最早开始 | 订单/审计；新组要补历史，但必须幂等 |
| `none` | 没有 offset 就抛异常 | 强制运维显式初始化 |

plus 用 `latest`，对秒杀订单意味着：

- 已有 group 有 committed offset 时，停机再启动会从上次位置继续，不会丢；
- 但如果 group 是全新的（比如第一次上线、group-id 改了），启动前产生的消息不会被消费；
- 所以上线时要么先建好 group 并确认 offset，要么临时用 `earliest` 回放。

#### enable-auto-commit=false + manual_immediate

```text
enable-auto-commit=true
  → 客户端按 auto.commit.interval.ms 自动提交
  → 可能在业务处理前就提交 → 进程崩溃 → 消息丢

enable-auto-commit=false
  → 业务代码调用 Acknowledgment.acknowledge()
  → 提交时机可控
  → 忘记调用 → 重复消费（至少不丢）
```

`manual_immediate` 和 `manual` 的区别：

| 模式 | 提交时机 | 特点 |
|---|---|---|
| `manual` | 本次 poll 的批次处理完，统一提交 | 提交次数少，延迟略高 |
| `manual_immediate` | 每次 `acknowledge()` 立即提交 | 延迟低，提交次数多，broker 压力大 |

秒杀订单量级下 `manual_immediate` 足够；如果吞吐很高，可以评估 `manual` + 批量提交。

#### 补充：plus 的缓存失效广播为什么用随机 group

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\consumer\SeckillVoucherInvalidationConsumer.java`

```java
@KafkaListener(
        topics = {SPRING_INJECT_PREFIX_DISTINCTION_NAME + "-" + SECKILL_VOUCHER_CACHE_INVALIDATION_TOPIC},
        groupId = "${prefix.distinction.name:hmdp}-seckill_voucher_cache_invalidation-${random.uuid}"
)
```

`${random.uuid}` 让每个应用实例启动时生成一个**新的消费组**：

- 每个实例都能收到全量消息（广播语义），适合“清本地缓存”；
- 不需要处理同一个 group 的分区分配；
- 代价是每次重启都会留下旧的 group 元数据/offset，`__consumer_offsets` 会增长；
- 配合 `auto-offset-reset=latest`，实例停机期间的消息不会被补消费；
- 所以本地缓存必须还有 TTL/版本号兜底，不能假设“广播一定收到”。

如果改成固定 group，多实例会**分摊**消息，而不是广播；缓存失效会漏。
这是一个“广播 vs 集群消费”的典型取舍，不要无脑改。

### 7.3.4 listener 配置

| 配置 | 默认 | 建议 | 说明 |
|---|---|---|---|
| `ack-mode` | `BATCH` | `manual_immediate` | 手动 ACK |
| `concurrency` | 1 | 等于 partition 数（或按实例分配） | 一个线程一个 consumer |
| `missing-topics-fatal` | false | 生产 true | topic 不存在时启动失败，避免静默不消费 |
| `poll-timeout` | 5000ms | 默认 | 单次 poll 等待 |
| `max-poll-records` | 500 | 按处理能力调小 | 一次拉太多会拉长处理时间 |
| `idle-event-interval` | 无 | 可选 | 长时间无消息时发事件，便于监控 |

`concurrency` 怎么定：

```text
topic partition = 3
应用实例 = 3
每个实例 concurrency = 1
→ 每个实例分到 1 个 partition

应用实例 = 1
concurrency = 3
→ 一个 JVM 内 3 个 consumer 线程，各分 1 个 partition
```

注意：`concurrency` 超过 partition 数没有意义，多出来的线程会空闲。

### 7.3.5 topic 预建：plus 没做，你要做

plus 代码里没有 `KafkaAdmin`/`NewTopic`，topic 要提前建。
生产环境通常关闭自动创建 topic（`auto.create.topics.enable=false`），
所以不建 topic 会直接报：

```text
TimeoutException: Topic hmdp-seckill_voucher_topic not present in metadata after 60000 ms.
```

建 topic 命令见 7.11。也可以在 Spring 里声明：

```java
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic seckillVoucherTopic() {
        return TopicBuilder.name("hmdp-seckill_voucher_topic")
                .partitions(3)
                .replicas(1)                 // 本地 1；生产 3
                .config("retention.ms", String.valueOf(14L * 24 * 3600 * 1000))
                .config("min.insync.replicas", "1") // 生产 2
                .build();
    }

    @Bean
    public NewTopic seckillVoucherDlqTopic() {
        return TopicBuilder.name("hmdp-seckill_voucher_topic.DLQ")
                .partitions(3)
                .replicas(1)
                .config("retention.ms", String.valueOf(30L * 24 * 3600 * 1000))
                .build();
    }
}
```

> `NewTopic` 依赖 `KafkaAdmin`，Boot 会自动配置。
> 如果生产环境禁止应用建 topic，就把这段只用于本地/测试。

### 7.3.6 配置自检表

启动前逐项确认：

- [ ] `bootstrap-servers` 能从应用容器访问（不是只有宿主机能访问）。
- [ ] topic 已创建，partition 数 ≥ 消费并发数。
- [ ] `acks=all` 且 `enable.idempotence=true` 且 `max.in.flight ≤ 5`。
- [ ] `replication.factor` 和 `min.insync.replicas` 符合环境。
- [ ] 消费端 `enable-auto-commit=false`，`ack-mode=manual_immediate`。
- [ ] 生产端序列化器与消费端反序列化器配套。
- [ ] `auto-offset-reset` 的选择经过确认（尤其新 group）。
- [ ] `max.poll.interval.ms` > 单条/单批最大处理时间 + 重试退避总时间。
- [ ] DLQ topic 已创建，且有消费者/告警。
- [ ] `retention.ms` 大于最大允许停机时间。

### 7.3.7 常见配置错误

| 现象 | 原因 | 处理 |
|---|---|---|
| `Topic ... not present in metadata` | topic 没建 / broker 不可达 | 建 topic；检查 advertised.listeners |
| `ConfigException: Must set acks to all` | 开了幂等但 `acks != all` | 改 `acks: all` |
| `ConfigException: Must set retries to non-zero` | 开了幂等但 `retries=0` | 改 `retries > 0` |
| `The class ... is not in the trusted packages` | 用 `JsonDeserializer` 没配信任包 | 配 `spring.json.trusted.packages` 或用 StringDeserializer |
| `SerializationException` | 序列化器不匹配 | 检查 key/value serializer/deserializer |
| `RecordTooLargeException` | 消息超过 `max.request.size`/`message.max.bytes` | 减小消息；调大限制；用 claim check |
| `Offset commit failed ... rebalance` | 处理太久/心跳超时 | 调小批次、优化处理、调 `max.poll.interval.ms` |
| 消费者一直不消费 | group-id 变了/offset 在末尾 | 看 `consumer-groups --describe`，必要时 reset |

---

## 7.4 消息模型：MessageExtend 与业务消息

### 7.4.1 plus 的 MessageExtend

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-mq-framework\hmdp-mq-common-framework\src\main\java\org\javaup\message\MessageExtend.java`

```java
@Data
@NoArgsConstructor(force = true)
@AllArgsConstructor
@RequiredArgsConstructor
public final class MessageExtend<T> implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @NonNull
    private T messageBody;

    private String key;

    private Map<String, String> headers;

    private String uuid = UUID.randomUUID().toString();

    private Date producerTime = DateTime.now();

    public static <T> MessageExtend<T> of(T body) {
        return new MessageExtend<>(body);
    }

    public static <T> MessageExtend<T> of(T body, String key, Map<String, String> headers) {
        MessageExtend<T> msg = new MessageExtend<>(body);
        msg.setKey(key);
        msg.setHeaders(headers);
        return msg;
    }
}
```

这是一个“信封（envelope）”，业务消息是信纸。字段逐个看：

| 字段 | 作用 | 谁生成 | 注意事项 |
|---|---|---|---|
| `messageBody` | 业务载荷 | 生产者 | 只放消费端能独立完成业务所需的字段 |
| `key` | Kafka 分区键 | 生产者 | 决定 partition；null 则 sticky |
| `headers` | 消息元数据 | 生产者/重试逻辑 | 会写进 Kafka record headers；不要放敏感信息 |
| `uuid` | 消息唯一 ID | 构造时自动生成 | 重试要复用；DLQ 要保留 |
| `producerTime` | 生产时间 | 构造时自动生成 | 用于延迟/新鲜度判断；受时钟影响 |

### 7.4.2 一条消息长什么样

`JsonSerializer` 序列化后大致是：

```json
{
  "messageBody": {
    "userId": 1001,
    "voucherId": 10,
    "orderId": 1750000000000000001,
    "traceId": 1750000000000000002,
    "beforeQty": 100,
    "changeQty": 1,
    "afterQty": 99,
    "autoIssue": false
  },
  "key": "1001",
  "headers": {
    "eventType": "SECKILL_ORDER_CREATE",
    "schemaVersion": "1"
  },
  "uuid": "5f0c2f0e-9d0a-4b7e-9f4e-2f1c8a6b7d11",
  "producerTime": 1750000000123
}
```

消费端 `AbstractConsumerHandler.convert` 只取：

- `messageBody` → 反序列化成 `SeckillVoucherMessage`；
- `key`；
- `uuid`；
- `producerTime`；
- Kafka record headers → `headers`（不是 JSON 里的 `headers`）。

> 注意：`convert` 没有从 JSON 里读 `headers`。
> 如果你的 headers 只放在 `message.headers` 里、没有通过 `sendRecord` 写进 Kafka record headers，
> 消费端会丢 headers。要用 `sendPayload(topic, key, payload, headers)` 或 `sendRecord`。

### 7.4.3 业务消息：SeckillVoucherMessage

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\message\SeckillVoucherMessage.java`

```java
@Data
@AllArgsConstructor
@NoArgsConstructor
public class SeckillVoucherMessage {

    private Long userId;

    private Long voucherId;

    private Long orderId;

    private Long traceId;

    private Integer beforeQty;

    private Integer changeQty;

    private Integer afterQty;

    private Boolean autoIssue;
}
```

每个字段为什么存在：

| 字段 | 用途 | 为什么不能省 |
|---|---|---|
| `userId` | 谁下单 | 建单、幂等、分区 key |
| `voucherId` | 哪张券 | 扣库存、查券、对账 |
| `orderId` | 订单唯一 ID | 建单主键、幂等键、路由 |
| `traceId` | 全链路追踪 | 串 Redis Lua、Kafka、DB、对账日志 |
| `beforeQty` | 扣减前库存 | 失败时回滚/对账，不用再查 Redis |
| `changeQty` | 本次扣减量 | 回滚/对账 |
| `afterQty` | 扣减后库存 | 回滚/对账 |
| `autoIssue` | 是否自动发券 | 消费成功后决定是否发通知/统计 |

为什么带 `before/change/after`：

> 消费失败时，消费者要回滚 Redis。
> 如果只带 `orderId`，回滚时还得去查当前库存/流水，可能已经被别的请求改了。
> 把“这次变更的三元组”带上，回滚逻辑可以按消息里的数量做条件判断，减少二次查询。

### 7.4.4 消息设计的六条硬规则

1. **必须有业务唯一键**
   - 订单消息：`orderId`；
   - 消息去重：`uuid`；
   - 业务唯一：`(userId, voucherId)`。
2. **消息体只放消费端独立完成业务所需字段**
   - 不要把整个 `VoucherOrder`/`SeckillVoucher` 实体塞进去；
   - 实体字段一变，消息兼容性就崩。
3. **消息必须可重放**
   - 同一条消息执行 1 次和 N 次，结果一致；
   - 不能依赖“消息只来一次”。
4. **消息必须可观测**
   - 至少带 `uuid`、`orderId`、`userId`、`voucherId`、`traceId`；
   - 日志按这些字段串起来。
5. **消息必须可演进**
   - 加字段要有默认值；
   - 不要改字段名/类型；
   - 消费端忽略未知字段（`@JsonIgnoreProperties(ignoreUnknown = true)`）。
6. **消息不能太大**
   - 建议 < 100KB；
   - 大对象存 DB/OSS，消息里放 ID（claim check）。

### 7.4.5 key 怎么选：顺序与热点的权衡

| key | 分区效果 | 顺序保证 | 风险 |
|---|---|---|---|
| `userId` | 同一用户进同一分区 | 同一用户订单有序 | 大 V 用户造成热分区 |
| `orderId` | 均匀分布 | 无业务顺序 | 同一用户并发消息可能乱序 |
| `voucherId` | 同一张券进同一分区 | 同一张券的订单有序 | 爆款券热分区 |
| `null` | sticky，批量粘一个分区 | 无 | 分区倾斜、顺序不可控 |

plus 的现状：

```java
seckillVoucherProducer.sendPayload(
        SpringUtil.getPrefixDistinctionName() + "-" + SECKILL_VOUCHER_TOPIC,
        seckillVoucherMessage);
```

`sendPayload(topic, payload)` 内部调用 `MessageExtend.of(payload)`，
**没有设置 key**，所以 `KafkaTemplate.send(topic, message)` 的 key 是 null，
走 sticky partitioner。

这意味着：

- 同一用户的订单不保证进同一分区；
- 消费端多线程/多实例时，同一用户的重复消息可能并发处理；
- “按 userId 有序”这个假设不成立。

建议改成：

```java
String topic = SpringUtil.getPrefixDistinctionName() + "-" + SECKILL_VOUCHER_TOPIC;
Map<String, String> headers = Map.of(
        "eventType", "SECKILL_ORDER_CREATE",
        "schemaVersion", "1"
);
seckillVoucherProducer.sendPayload(
        topic,
        String.valueOf(seckillVoucherMessage.getUserId()), // key
        seckillVoucherMessage,
        headers);
```

这样同一用户的订单进同一分区；消费端单线程处理该分区时，用户维度有序。
如果更看重均匀分布，可以用 `orderId` 做 key，但要在消费端用唯一键兜底乱序。

### 7.4.6 headers 怎么用

适合放：

- `eventType`：事件类型，便于多事件共用一个 topic；
- `schemaVersion`：消息版本；
- `traceId`：链路 ID（也可以放 body）；
- `retryCount`：重试次数；
- `dlqReason`：进 DLQ 的原因；
- `replayCount`：人工重放次数；
- `source`：来源系统。

不适合放：

- 大段 JSON（header 也有大小限制）；
- 手机号/身份证/密钥等敏感信息；
- 依赖 header 才能完成核心业务的字段（header 容易在转发中丢）。

### 7.4.7 消息版本与兼容

推荐在 body 里加：

```java
private Integer schemaVersion = 1;
```

消费端策略：

- 只加字段：给默认值，老消息反序列化后字段为 null，代码要容忍；
- 改字段：不要直接改名，新增字段并双写/双读过渡；
- 删字段：先确认所有消费者都不再用，再删；
- 类型变更：禁止（`Integer` → `Long` 在 JSON 里可能能读，但不要赌）。

### 7.4.8 消息大小与 claim check

Kafka 默认 `max.request.size=1MB`、broker `message.max.bytes=1MB`。
超过会报 `RecordTooLargeException`。

大消息的处理：

```text
消息体只放 orderId + 对象存储地址
消费端用 orderId 查 DB/OSS
```

代价：消费端多一次查询；收益：Kafka 不被大消息拖垮。

### 7.4.9 一个可直接用的消息构造示例

```java
public SeckillVoucherMessage buildMessage(Long userId,
                                          Long voucherId,
                                          Long orderId,
                                          Long traceId,
                                          SeckillVoucherDomain domain,
                                          boolean autoIssue) {
    SeckillVoucherMessage body = new SeckillVoucherMessage();
    body.setUserId(userId);
    body.setVoucherId(voucherId);
    body.setOrderId(orderId);
    body.setTraceId(traceId);
    body.setBeforeQty(domain.getBeforeQty());
    body.setChangeQty(domain.getDeductQty());
    body.setAfterQty(domain.getAfterQty());
    body.setAutoIssue(autoIssue);
    return body;
}
```

```java
String topic = SpringUtil.getPrefixDistinctionName() + "-" + SECKILL_VOUCHER_TOPIC;
MessageExtend<SeckillVoucherMessage> message = MessageExtend.of(
        body,
        String.valueOf(body.getUserId()),
        Map.of("eventType", "SECKILL_ORDER_CREATE", "schemaVersion", "1")
);
kafkaTemplate.send(topic, message.getKey(), message);
```

### 7.4.10 消息模型检查清单

- [ ] 有业务唯一键（`orderId`）。
- [ ] 有消息唯一键（`uuid`）。
- [ ] 有 `traceId`。
- [ ] 有补偿所需的数量字段。
- [ ] 有版本字段/兼容策略。
- [ ] key 的选择与顺序需求匹配。
- [ ] headers 不承载核心业务字段。
- [ ] 消息大小 < 100KB。
- [ ] 消费端忽略未知字段。
- [ ] 日志能按 `uuid/orderId/traceId` 串起来。

---

## 7.5 生产端可靠性：异步发送、回调、回滚与 Outbox

### 7.5.1 生产端到底做了什么

一条消息从业务代码到 Kafka，经历这些步骤：

```text
业务代码
  → KafkaTemplate.send(topic, key, value)
      → 序列化 key/value
      → 从 Metadata 里找 topic/partition 的 leader
      → 放进 RecordAccumulator（按 partition 攒批）
      → Sender 线程发送
      → broker 写入
      → 返回 RecordMetadata
  → CompletableFuture 完成
  → whenComplete 回调
```

关键点：

1. `send()` 是**异步**的，返回 `CompletableFuture`；
2. 但 `send()` 内部可能**同步阻塞**在“等 metadata”上（见 7.5.5）；
3. 回调通常由 Kafka producer 的 Sender 线程执行，不是业务线程；
4. 回调里做耗时操作，会拖慢整个 producer 的发送。

### 7.5.2 plus 的 AbstractProducerHandler

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-mq-framework\hmdp-mq-producer-framework\src\main\java\org\javaup\AbstractProducerHandler.java`

核心方法：

```java
public final CompletableFuture<SendResult<String, M>> sendMqMessage(String topic, M message) {
    Assert.hasText(topic, "topic must not be blank");
    Assert.notNull(message, "message must not be null");
    try {
        CompletableFuture<SendResult<String, M>> future = kafkaTemplate.send(topic, message);
        return future.whenComplete((result, throwable) -> {
            if (throwable == null) {
                afterSendSuccess(result);
            } else {
                afterSendFailure(topic, message, throwable);
            }
        });
    } catch (Exception ex) {
        afterSendFailure(topic, message, ex);
        CompletableFuture<SendResult<String, M>> failed = new CompletableFuture<>();
        failed.completeExceptionally(ex);
        return failed;
    }
}
```

逐行解释：

- `Assert`：参数校验，失败抛 `IllegalArgumentException`，属于同步异常；
- `kafkaTemplate.send(topic, message)`：key 为 null，value 是 `MessageExtend`；
- `whenComplete`：成功/失败都回调；
- `catch`：处理 `send()` 同步抛出的异常（序列化失败、 producer 关闭、metadata 超时等）；
- 返回一个失败的 future，让调用方还能链式处理。

其他方法：

| 方法 | 用途 | 关键点 |
|---|---|---|
| `sendPayload(topic, payload)` | 自动包 `MessageExtend` | **不设置 key** |
| `sendPayload(topic, key, payload, headers)` | 指定 key/headers | 走 `sendRecord` |
| `sendRecord(topic, message)` | 发完整 `MessageExtend` | 把 `message.headers` 写进 Kafka record headers |
| `sendBatch(topic, payloads)` | 批量发 | `CompletableFuture.allOf`，任一失败整体失败 |
| `sendAndWait(topic, payload)` | 同步等结果 | `.get()` 无超时，可能长时间阻塞 |
| `sendToDlq(originalTopic, payload, reason)` | 发 DLQ | 新 `MessageExtend`，**丢原 uuid/key** |

### 7.5.3 SeckillVoucherProducer 的失败回滚

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\producer\SeckillVoucherProducer.java`

```java
@Override
protected void afterSendFailure(final String topic,
                                final MessageExtend<SeckillVoucherMessage> message,
                                final Throwable throwable) {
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
            message.getMessageBody().getBeforeQty());
}
```

这段代码的意图：

> Kafka 明确发送失败时，把 Lua 已经扣掉的库存和“已购用户”标记回滚。

参数顺序要注意：

```java
rollbackRedisVoucherData(
    operate, traceId, voucherId, userId, orderId,
    beforeQty, changeQty, afterQty)
```

这里传的是：

```text
beforeQty = message.afterQty    // 回滚前（当前）库存
changeQty = message.changeQty
afterQty  = message.beforeQty   // 回滚后库存
```

也就是把“扣减”反过来。

`SeckillVoucherOrderOperate`：

| 值 | 含义 | 用在哪 |
|---|---|---|
| `YES(1)` | 从已购集合移除用户 | 发送失败/延迟丢弃：没有订单，应该让用户能重试 |
| `NO(0)` | 保留用户 | 订单已存在：不能再让用户重复下单 |

### 7.5.4 生产端失败矩阵

| 失败点 | Redis | Kafka | MySQL | 结果 | 处理 |
|---|---|---|---|---|---|
| Lua 失败 | 未扣 | 未发 | 无 | 直接返回错误 | 无 |
| Lua 成功，send 同步抛异常 | 已扣 | 未发 | 无 | `afterSendFailure` 回滚 | 回滚 + 告警 |
| Lua 成功，send future 失败 | 已扣 | 未发 | 无 | `afterSendFailure` 回滚 | 回滚 + 告警 |
| Lua 成功，进程在 send 前崩溃 | 已扣 | 未发 | 无 | **消息丢失** | 对账/Outbox |
| send 成功，消费失败 | 已扣 | 已发 | 无 | 重试/DLQ/回滚 | 消费端处理 |
| 消费成功，ACK 前崩溃 | 已扣 | 已发 | 有 | 重投，重复消费 | 幂等 |
| 消费成功，ACK 失败 | 已扣 | 已发 | 有 | 重投，重复消费 | 幂等 |

这张表要背下来。面试和排障都从这里出发。

### 7.5.5 一个容易忽略的坑：max.block.ms

`KafkaTemplate.send()` 虽然是异步的，但它在**等 metadata** 时是同步阻塞的。
如果 broker 挂了、或者 topic 不存在导致 metadata 拿不到，
`KafkaTemplate.send()` 会在 `KafkaProducer.send()` 里阻塞到 `max.block.ms`（默认 60000ms），
然后抛出 `TimeoutException`：

```text
org.apache.kafka.common.errors.TimeoutException:
Topic hmdp-seckill_voucher_topic not present in metadata after 60000 ms.

# broker 完全不可达时可能是：
org.apache.kafka.common.errors.TimeoutException:
Failed to update metadata after 60000 ms.
```

如果 metadata 还在缓存、只是 leader 不可写，`send()` 可能立即返回，
失败会通过 `CompletableFuture` 回调体现，而不是同步阻塞。

这意味着：

- 秒杀接口可能卡 60 秒才返回；
- Tomcat 线程被大量占用；
- 你以为“异步发送不阻塞”，实际上被 metadata 打脸。

解决：

```yaml
spring:
  kafka:
    producer:
      properties:
        max.block.ms: 3000          # 最多等 3 秒 metadata
        delivery.timeout.ms: 10000  # 最多 10 秒完成发送（含重试）
        request.timeout.ms: 3000
```

或者把发送放到有界线程池，接口只负责“提交发送任务”：

```java
private final ThreadPoolExecutor sendExecutor = new ThreadPoolExecutor(
        4, 4, 0, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(2000),
        new ThreadPoolExecutor.AbortPolicy());

public void sendAsync(String topic, MessageExtend<SeckillVoucherMessage> message) {
    try {
        sendExecutor.execute(() -> seckillVoucherProducer.sendRecord(topic, message));
    } catch (RejectedExecutionException e) {
        // 队列满：直接回滚 + 告警，不能让请求线程无限堆积
        rollback(message);
        throw new HmdpFrameException("系统繁忙，请稍后重试");
    }
}
```

代价：接口返回时消息还没真正发出去；如果进程崩溃，队列里的消息丢失。
所以线程池方案必须配合对账/Outbox，不是单独使用。

### 7.5.6 回调线程不能做重活

`whenComplete` 的回调通常跑在 Kafka producer 的 Sender 线程。
plus 的 `afterSendFailure` 里做了：

- Redis Lua 回滚；
- 可能的重试（`SeckillVoucherInvalidationProducer` 里还有 `sleep`）；
- 保存失败日志/告警。

这些操作如果很慢，会阻塞 Sender 线程，导致：

- 其他消息发送延迟；
- 回调堆积；
- `delivery.timeout.ms` 提前触发。

建议：

```java
private final ExecutorService compensationExecutor =
        Executors.newFixedThreadPool(2, r -> new Thread(r, "kafka-compensation"));

@Override
protected void afterSendFailure(String topic, MessageExtend<SeckillVoucherMessage> message, Throwable t) {
    super.afterSendFailure(topic, message, t);
    compensationExecutor.execute(() -> {
        try {
            rollback(message);
        } catch (Exception e) {
            log.error("compensation failed, orderId={}", message.getMessageBody().getOrderId(), e);
            // 写失败表/告警
        }
    });
}
```

注意：线程池要有界，拒绝策略要明确；补偿任务本身要幂等。

### 7.5.7 回滚不是“库存 +1”这么简单

plus 的回滚 Lua：

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\resources\lua\seckillVoucherRollBack.lua`

```lua
local stock = redis.call('get', stockKey);
if not stock then
    return 10004
end
redis.call('del', stockKey)
if seckillVoucherOrderOperate == 1 then
    if (redis.call('sismember', seckillUserKey, userId) == 1) then
        redis.call('srem', seckillUserKey, userId)
    end
end
-- 写 trace log ...
return 0
```

它做的是：

1. 删除 `seckill:stock:{voucherId}`；
2. 可选地从 `seckill:order:{voucherId}` 移除用户；
3. 写一条回滚流水。

为什么是删 key，而不是 `INCRBY +1`？

因为下一次请求会调用 `loadVoucherStock(voucherId)`：
stock key 不存在时，从 MySQL 重新加载库存。
这样回滚后的库存以 DB 为准，避免 Redis 和 DB 越漂越远。

但这里有一个**高并发窗口**：

```text
Redis stock = 100
A 扣减成功 → 99
B 扣减成功 → 98
A 发送失败 → DEL stock key
C 请求 loadVoucherStock → 从 DB 读到 100（DB 还没扣）
→ Redis stock 被重置为 100，B 的扣减丢了
```

plus 的代码没有在回滚时对 stock key 加锁，极端情况下会少扣。
这类问题最终要靠**对账**兜底，不能只靠回滚。

更稳的回滚方式（建议）：

```lua
-- 只有当前库存等于“扣减后库存”时才回滚，避免覆盖别人的扣减
local current = tonumber(redis.call('get', stockKey))
if current == tonumber(afterQty) then
    redis.call('incrby', stockKey, changeQty)
end
if operate == 1 then
    redis.call('srem', seckillUserKey, userId)
end
```

或者用版本号/流水号做条件回滚：

```lua
-- stockKey 旁边维护 version，扣减时 +1
-- 回滚时只有 version 匹配才执行
```

> 结论：回滚逻辑必须幂等、可重入、可对账。
> 不要假设“回调只执行一次”“回滚一定成功”。

### 7.5.8 Outbox / 本地消息表

#### 为什么需要 Outbox

看这个窗口：

```text
1. Lua 扣 Redis 成功
2. 进程崩溃 / kill -9 / 机器断电
3. Kafka 消息没发出去
4. DB 没有订单
→ 用户看到“抢到了”，但没有订单；库存被扣了
```

回调不会执行，因为进程已经没了。`afterSendFailure` 救不了这种情况。

Outbox 的核心思想：

> 把“业务状态变更”和“待发送消息”写在同一个本地事务里，
> 再由一个 relay 异步把消息发到 Kafka，发成功才标记完成。

#### 经典 DB Outbox（适用于 DB 是业务事实源的场景）

```sql
CREATE TABLE tb_outbox (
  id BIGINT PRIMARY KEY,
  message_id VARCHAR(64) NOT NULL,
  topic VARCHAR(128) NOT NULL,
  message_key VARCHAR(128),
  payload TEXT NOT NULL,
  headers_json VARCHAR(2048),
  status TINYINT NOT NULL DEFAULT 0,      -- 0 NEW, 1 SENDING, 2 SENT, 3 FAILED
  retry_count INT NOT NULL DEFAULT 0,
  next_retry_time DATETIME,
  last_error VARCHAR(1024),
  create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_message_id (message_id),
  KEY idx_status_retry (status, next_retry_time)
);
```

业务事务：

```java
@Transactional
public void createOrderAndOutbox(Order order) {
    orderMapper.insert(order);                 // 业务表
    outboxMapper.insert(Outbox.from(order));   // 消息表，同一事务
}
```

relay：

```java
@Scheduled(fixedDelay = 1000)
public void relay() {
    List<Outbox> list = outboxMapper.selectDue(100); // status=0 and next_retry_time<=now
    for (Outbox outbox : list) {
        try {
            kafkaTemplate.send(outbox.getTopic(), outbox.getMessageKey(),
                    JSON.parseObject(outbox.getPayload(), MessageExtend.class))
                    .get(3, TimeUnit.SECONDS);
            outboxMapper.markSent(outbox.getId());
        } catch (Exception e) {
            outboxMapper.markFailed(outbox.getId(), e.getMessage());
        }
    }
}
```

`selectDue` 用 `FOR UPDATE SKIP LOCKED` 避免多实例抢同一行：

```sql
SELECT * FROM tb_outbox
WHERE status = 0 AND next_retry_time <= NOW()
ORDER BY id
LIMIT 100
FOR UPDATE SKIP LOCKED;
```

注意：

- 不要把 Kafka 发送放在长事务里；先抢占/标记 SENDING，提交事务，再发送；
- 发送成功后再标记 SENT；发送失败更新 `retry_count`、`next_retry_time`；
- relay 发送也要幂等（消息带 `messageId`，消费端去重）；
- 定期清理 SENT 的历史数据。

#### 为什么秒杀生产端不能直接套 DB Outbox

秒杀生产端的“本地事务”是 Redis Lua，不是 MySQL：

```text
Lua：扣 Redis 库存 + 写用户集合 + 写 trace
DB：还没有订单（订单是消费者创建的）
```

你无法把“Redis Lua”和“MySQL outbox insert”放在同一个事务里。
所以有两个选择：

**方案 A：Redis Outbox（推荐给秒杀）**

在 Lua 里同时写一个 Redis Stream / ZSET，作为“待发 Kafka”的队列：

```lua
-- 扣库存、记录用户 ...
redis.call('xadd', 'stream.mq_outbox', '*',
    'topic', topic,
    'key', userId,
    'payload', cjson.encode(message))
```

然后一个 relay 消费 `stream.mq_outbox`，发送 Kafka，成功后再 `XACK`：

```text
Lua 原子写 outbox
  → relay XREADGROUP 读
  → KafkaTemplate.send(...).get(timeout)
  → 成功 XACK
  → 失败留在 PEL，重试
```

优点：

- 和扣减在同一个 Redis Lua 里，原子；
- 复用你熟悉的 Stream；
- 进程崩溃后，消息还在 Redis，relay 重启会继续发。

缺点：

- 多一次 Redis 读写和一次网络 hop；
- 需要额外维护 relay 和 PEL；
- Redis 本身要持久化（AOF `everysec` 仍可能丢 1 秒）。

**方案 B：接受窗口 + 对账（plus 现状）**

- 发送失败回调回滚；
- 进程崩溃窗口靠定时对账：
  - 扫 Redis 已购集合/流水；
  - 查 DB 是否有对应订单；
  - 没有则补单或回滚；
- 实现简单，但故障期间用户体验差。

**方案 C：同步发送 + 失败回滚**

```java
kafkaTemplate.send(topic, key, message).get(3, TimeUnit.SECONDS);
```

- 缩小窗口，但接口延迟变高；
- 进程崩溃窗口仍然存在（发送成功但 ACK 前崩溃，或发送前崩溃）；
- 不推荐作为唯一方案。

#### 方案对比

| 方案 | 原子性 | 复杂度 | 延迟 | 适用 |
|---|---|---|---|---|
| 异步发送 + 回调回滚 | 弱 | 低 | 低 | plus 现状，能接受少量对账 |
| 同步发送 + 回滚 | 中 | 低 | 高 | 低峰/强一致要求 |
| Redis Outbox | 强（Redis 内） | 中 | 中 | 秒杀生产端推荐 |
| DB Outbox | 强（DB 内） | 中 | 中 | 订单创建/支付等 DB 业务 |
| 事务消息（Kafka TX） | 仅 Kafka 内 | 高 | 中 | Kafka-to-Kafka 流处理 |

#### 本项目建议

分阶段：

1. **第一阶段**：保留 plus 的异步发送 + `afterSendFailure` 回滚，先把 Kafka 跑通；
2. **第二阶段**：加对账任务，扫“Redis 已扣但 DB 无单”的订单；
3. **第三阶段**：如果故障窗口不可接受，上 Redis Outbox 或 DB Outbox。

不要一上来就上分布式事务。秒杀场景下，**对账 + 幂等**比 2PC 更实用。

### 7.5.9 生产端监控指标

至少盯这几个：

| 指标 | 含义 | 告警建议 |
|---|---|---|
| `record-send-rate` | 发送速率 | 突降说明生产阻塞 |
| `record-error-rate` | 发送失败率 | > 0 持续 1 分钟 |
| `request-latency-avg` | 请求 broker 平均延迟 | 明显升高 |
| `batch-size-avg` | 平均批量大小 | 太小说明攒批不足 |
| `buffer-available-bytes` | 剩余缓冲 | 接近 0 说明发送跟不上 |
| `record-queue-time-avg` | 消息在缓冲队列时间 | 升高说明 broker/网络慢 |
| 回调失败数 | 业务侧统计 | 按 topic/异常分类告警 |

### 7.5.10 生产端检查清单

- [ ] `acks=all` + `enable.idempotence=true`。
- [ ] `max.in.flight ≤ 5`。
- [ ] `max.block.ms` 不要用默认 60 秒。
- [ ] `delivery.timeout.ms` 合理。
- [ ] 回调不做长阻塞；补偿走有界线程池。
- [ ] 发送失败有回滚 + 对账。
- [ ] 关键消息有 key，顺序需求明确。
- [ ] 发送结果被记录/监控，不是“发出去就不管”。
- [ ] Outbox/对账至少有一个。

---

## 7.6 消费端可靠性：手动 ACK、幂等、超时与 Lag

### 7.6.1 plus 的 AbstractConsumerHandler

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-mq-framework\hmdp-mq-consumer-framework\src\main\java\org\javaup\consumer\AbstractConsumerHandler.java`

核心逻辑：

```java
public final void consume(MessageExtend<T> message) {
    Boolean result = beforeConsume(message);
    try {
        if (result) {
            doConsume(message);
        } else {
            return;
        }
    } catch (Throwable t) {
        afterConsumeFailure(message, t);
        throw t;
    }
    afterConsumeSuccess(message);
}
```

四个钩子：

| 钩子 | 作用 | 失败/返回 false 的后果 |
|---|---|---|
| `beforeConsume` | 校验、延迟检查、幂等预检 | 返回 false：跳过消费，但外层仍会 ACK |
| `doConsume` | 核心业务 | 抛异常：不 ACK，交给 error handler |
| `afterConsumeSuccess` | 成功后副作用 | 异常被捕获则不影响 ACK；不捕获则可能重复 |
| `afterConsumeFailure` | 失败补偿/日志 | 执行后重新抛异常 |

`convert` 做的事：

```java
JSONObject root = JSON.parseObject(value);
Object rawBody = root.get("messageBody");
T body = rawBody == null ? null : JSON.parseObject(JSON.toJSONString(rawBody), payloadType);

MessageExtend<T> message = new MessageExtend<>(body);
message.setKey(root.getString("key"));
if (headers != null && !headers.isEmpty()) {
    message.setHeaders(headers);
}
String uuid = root.getString("uuid");
if (uuid != null) {
    message.setUuid(uuid);
}
Date producerTime = root.getDate("producerTime");
if (producerTime != null) {
    message.setProducerTime(producerTime);
}
return message;
```

注意：

- `payloadType` 由子类构造函数传入，比如 `SeckillVoucherMessage.class`；
- `headers` 来自 Kafka record headers，不是 JSON 里的 `headers`；
- 如果 `messageBody` 为 null，后续 `doConsume` 可能 NPE，要在 `beforeConsume` 校验。

### 7.6.2 SeckillVoucherConsumer 逐段看

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\consumer\SeckillVoucherConsumer.java`

#### 监听入口

```java
@KafkaListener(
        topics = {SPRING_INJECT_PREFIX_DISTINCTION_NAME + "-" + SECKILL_VOUCHER_TOPIC}
)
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

要点：

- `topics` 里是 `"${prefix.distinction.name:hmdp}-seckill_voucher_topic"`，默认 `hmdp-seckill_voucher_topic`；
- 没有写 `groupId`，使用 `spring.kafka.consumer.group-id=create_voucher_order`；
- `consumeRaw` 抛异常时，`acknowledge()` 不会执行；
- `acknowledgment != null` 是防御式写法；如果 `enable-auto-commit=true`，它会是 null，但 plus 配了手动 ACK。

#### beforeConsume：延迟丢弃

```java
@Override
protected Boolean beforeConsume(MessageExtend<SeckillVoucherMessage> message) {
    long producerTimeTimestamp = message.getProducerTime().getTime();
    long delayTime = System.currentTimeMillis() - producerTimeTimestamp;
    if (delayTime > MESSAGE_DELAY_TIME) { // 10 秒
        long traceId = snowflakeIdGenerator.nextId();
        redisVoucherData.rollbackRedisVoucherData(
                SeckillVoucherOrderOperate.YES,
                traceId,
                message.getMessageBody().getVoucherId(),
                message.getMessageBody().getUserId(),
                message.getMessageBody().getOrderId(),
                message.getMessageBody().getAfterQty(),
                message.getMessageBody().getChangeQty(),
                message.getMessageBody().getBeforeQty()
        );
        voucherReconcileLogService.saveReconcileLog(
                LogType.RESTORE.getCode(),
                BusinessType.TIMEOUT.getCode(),
                "message delayed " + delayTime + "ms, rollback redis",
                traceId,
                message);
        return false;
    }
    return true;
}
```

这段的业务含义：

> 秒杀订单有时效性。消息在 Kafka 里躺了 10 秒以上，活动可能结束、库存可能变化，
> 再落单会制造“超卖/超时单”。所以直接丢弃并回滚 Redis。

但注意：

- 返回 false 后，`consume` 直接 return；
- `onMessage` 仍然会 `acknowledge()`；
- 所以消息被 ACK 掉，不会重投；
- 回滚用的 `traceId` 是新生成的，不是消息里的 `traceId`，排查时会断链。

#### doConsume：真正落单

```java
@Override
protected void doConsume(MessageExtend<SeckillVoucherMessage> message) {
    voucherOrderService.createVoucherOrderV2(message);
}
```

`createVoucherOrderV2` 在 `VoucherOrderServiceImpl` 里，核心步骤：

```java
@RepeatExecuteLimit(name = SECKILL_VOUCHER_ORDER, keys = {"#message.uuid"})
@Transactional(rollbackFor = Exception.class)
public boolean createVoucherOrderV2(MessageExtend<SeckillVoucherMessage> message) {
    SeckillVoucherMessage body = message.getMessageBody();

    // 1. 查重
    VoucherOrder normalVoucherOrder = lambdaQuery()
            .eq(VoucherOrder::getVoucherId, body.getVoucherId())
            .eq(VoucherOrder::getUserId, body.getUserId())
            .eq(VoucherOrder::getStatus, OrderStatus.NORMAL.getCode())
            .one();
    if (normalVoucherOrder != null) {
        throw new HmdpFrameException(BaseCode.VOUCHER_ORDER_EXIST);
    }

    // 2. 扣 DB 库存（条件更新，防超卖）
    boolean success = seckillVoucherService.update()
            .setSql("stock = stock - 1")
            .eq("voucher_id", body.getVoucherId())
            .gt("stock", 0)
            .update();
    if (!success) {
        throw new HmdpFrameException("优惠券库存不足！");
    }

    // 3. 建单
    VoucherOrder order = new VoucherOrder();
    order.setId(body.getOrderId());
    order.setUserId(body.getUserId());
    order.setVoucherId(body.getVoucherId());
    order.setCreateTime(LocalDateTimeUtil.now());
    save(order);

    // 4. 路由表
    VoucherOrderRouter router = new VoucherOrderRouter();
    router.setId(snowflakeIdGenerator.nextId());
    router.setOrderId(order.getId());
    router.setUserId(body.getUserId());
    router.setVoucherId(order.getVoucherId());
    voucherOrderRouterService.save(router);

    // 5. 缓存订单
    redisCache.set(..., order, 60, TimeUnit.SECONDS);

    // 6. 对账日志
    voucherReconcileLogService.saveReconcileLog(
            LogType.DEDUCT.getCode(),
            BusinessType.SUCCESS.getCode(),
            "order created",
            message);

    return true;
}
```

事务边界：

- `@Transactional` 在 `createVoucherOrderV2` 上；
- 消费者注入的是 `IVoucherOrderService` 代理，所以事务生效；
- 如果消费者直接 `new` 或自调用，事务不生效。

#### afterConsumeSuccess：成功后副作用

```java
@Override
protected void afterConsumeSuccess(MessageExtend<SeckillVoucherMessage> message) {
    super.afterConsumeSuccess(message);
    SeckillVoucherMessage body = message.getMessageBody();
    SECKILL_ORDER_CONSUME_TASK_EXECUTOR.execute(() -> {
        // 1. 清理订阅 ZSET
        // 2. 自动发券通知
        // 3. 店铺 Top 买家 +1
    });
}
```

为什么放在线程池：

- 这些副作用不影响“订单是否创建成功”；
- 不想让它们拖慢 ACK；
- 每个副作用都有 try/catch，失败只记日志。

风险：

- 线程池是静态的，`CallerRunsPolicy` 在队列满时会让 Kafka 消费线程自己执行；
- 如果副作用慢，会延迟 ACK，进而拉高 lag；
- 如果 JVM 在 ACK 后、副作用执行前崩溃，副作用丢失（可接受）。

#### afterConsumeFailure：失败补偿

```java
@Override
protected void afterConsumeFailure(MessageExtend<SeckillVoucherMessage> message, Throwable throwable) {
    super.afterConsumeFailure(message, throwable);
    SeckillVoucherMessage body = message.getMessageBody();
    SeckillVoucherOrderOperate operate = SeckillVoucherOrderOperate.YES;
    if (throwable instanceof HmdpFrameException e
            && BaseCode.VOUCHER_ORDER_EXIST.getCode().equals(e.getCode())) {
        operate = SeckillVoucherOrderOperate.NO;
    }
    long traceId = snowflakeIdGenerator.nextId();
    redisVoucherData.rollbackRedisVoucherData(
            operate, traceId,
            body.getVoucherId(), body.getUserId(), body.getOrderId(),
            body.getAfterQty(), body.getChangeQty(), body.getBeforeQty());
    voucherReconcileLogService.saveReconcileLog(
            LogType.RESTORE.getCode(), BusinessType.FAIL.getCode(),
            "consume failed: " + throwable.getMessage(), traceId, message);
}
```

这段的逻辑：

- 订单已存在：`NO`，不要移除用户（否则用户可以重复下单）；
- 其他失败：`YES`，移除用户，允许重试；
- 写对账日志。

### 7.6.3 手动 ACK 到底怎么才对

正确顺序：

```text
poll 到消息
  → 反序列化
  → 业务处理（DB 事务提交）
  → acknowledge()
  → 下一轮 poll
```

错误顺序：

```text
poll 到消息
  → acknowledge()        // 先 ACK
  → 业务处理             // 失败 → 消息已提交，丢失
```

或者：

```text
poll 到消息
  → 丢给线程池异步处理
  → 立刻 acknowledge()   // 异步任务失败 → 丢失
```

如果你要异步处理，必须满足：

- 异步任务自己持久化/重试；
- 或者使用 `pause/resume` + 手动位点管理；
- 不能“ACK 完就不管”。

### 7.6.4 重复消费从哪来

| 来源 | 场景 |
|---|---|
| 生产端重试 | `retries` 导致同一条消息写入多次（幂等可缓解） |
| 生产端超时 | broker 已写入，但客户端认为失败并重发 |
| 消费端 rebalance | 处理完未提交 offset，分区被重新分配 |
| ACK 失败 | DB 已提交，`acknowledge()` 抛异常 |
| 消费者崩溃 | 处理完/处理中崩溃，offset 未提交 |
| 人工重放 | DLQ/对账回放 |
| 多实例重复消费 | group-id 不一致/随机 group |

结论：**重复是常态，幂等是义务。**

### 7.6.5 幂等三层

#### 第一层：消息层（message uuid）

目标：同一条消息（同一个 `uuid`）只处理一次。

方案 A：DB 去重表

```sql
CREATE TABLE tb_mq_consume_log (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  message_id VARCHAR(64) NOT NULL,
  topic VARCHAR(128) NOT NULL,
  partition_no INT NOT NULL,
  offset_no BIGINT NOT NULL,
  consumer_group VARCHAR(128) NOT NULL,
  business_key VARCHAR(128),
  status TINYINT NOT NULL DEFAULT 0,  -- 0 PROCESSING, 1 SUCCESS, 2 FAILED
  error_message VARCHAR(1024),
  create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_message_id (message_id)
);
```

流程：

```java
@Transactional
public void consumeOnce(MessageExtend<SeckillVoucherMessage> message) {
    try {
        consumeLogMapper.insert(ConsumeLog.processing(message));
    } catch (DuplicateKeyException e) {
        ConsumeLog old = consumeLogMapper.selectByMessageId(message.getUuid());
        if (old != null && old.getStatus() == SUCCESS) {
            return; // 已成功，直接幂等返回
        }
        // PROCESSING/FAILED：根据业务决定等待、重试或抛异常
        throw new HmdpFrameException("message is processing or failed");
    }
    // 业务处理...
    consumeLogMapper.markSuccess(message.getUuid());
}
```

注意：

- 去重表要和业务表在**同一个事务**里，否则“去重记录成功、业务失败”会导致消息被误判为已处理；
- 如果业务处理很久，`PROCESSING` 状态可能被其他消费者看到，要设计超时/接管；
- 去重表会增长，按时间分区/归档；
- **不要在同一事务里 catch `DuplicateKeyException` 后继续 commit**：
  MySQL/Spring 可能已经把事务标记为 rollback-only，最后抛 `UnexpectedRollbackException`。
  用 `INSERT IGNORE` / `INSERT ... ON DUPLICATE KEY UPDATE` 并检查影响行数，
  或者用 `REQUIRES_NEW` 单独提交去重记录，再处理业务。

方案 B：Redis SETNX

```java
Boolean first = redis.opsForValue().setIfAbsent(
        "mq:consumed:" + message.getUuid(), "1", 24, TimeUnit.HOURS);
if (Boolean.FALSE.equals(first)) {
    return;
}
```

优点：快、简单。
缺点：

- Redis 丢失/过期后去重失效；
- 业务失败后 key 已存在，重试会被误判；
- 只能作为**第一道缓冲**，不能作为唯一保障。

建议：

```text
Redis SETNX（快） + DB 唯一键（最终防线） + 状态机（业务正确性）
```

#### 第二层：业务层（业务唯一键）

订单消息的业务唯一键：

```text
(orderId)            消息级订单 ID
(userId, voucherId)  业务级一人一单
```

plus 的 `tb_voucher_order` 只有主键 `id`，没有 `(user_id, voucher_id)` 唯一索引。
`createVoucherOrderV2` 是“先查再插”，并发下可能两个事务都查不到，然后都插入。

建议加唯一索引（单库）：

```sql
ALTER TABLE tb_voucher_order
  ADD UNIQUE KEY uk_user_voucher (user_id, voucher_id);
```

如果业务允许取消后再次购买，唯一索引会挡住历史订单。可以用“活跃订单”唯一：

```sql
ALTER TABLE tb_voucher_order
  ADD COLUMN active_flag TINYINT
      GENERATED ALWAYS AS (IF(status = 1, 1, NULL)) STORED,
  ADD UNIQUE KEY uk_user_voucher_active (user_id, voucher_id, active_flag);
```

MySQL 唯一索引允许多个 NULL，所以取消后的历史订单不冲突，正常订单只能有一条。
如果实体用 MyBatis-Plus 映射，`active_flag` 要加 `@TableField(exist = false)`，
或者干脆不映射这个字段，避免 insert/update 时把它带进去。

> 分库分表后，唯一索引只在单分片内生效。plus 用 ShardingSphere，
> 如果 `(user_id, voucher_id)` 落在不同分片，数据库唯一键不能兜底。
> 这时要么保证按 `user_id` 分片（同一用户同一分片），
> 要么用独立去重表/Redis 做全局唯一。

#### 第三层：状态层（状态机/版本号）

重复消息可能“顺序颠倒”：

```text
消息 A：创建订单（orderId=1）
消息 B：取消订单（orderId=1）
如果 B 先到，A 后到，订单会被“复活”
```

解决：

- 订单状态机只允许合法迁移：
  ```text
  NORMAL → CANCEL
  CANCEL → 不允许回到 NORMAL
  ```
- 乐观锁/版本号：
  ```sql
  UPDATE tb_voucher_order
  SET status = 2, version = version + 1
  WHERE id = ? AND status = 1 AND version = ?;
  ```
- 消息带 `eventTime`/`version`，消费端只接受比当前状态更新的消息。

### 7.6.6 plus 幂等实现的真实水平

| 层 | plus 做了什么 | 是否足够 |
|---|---|---|
| 消息层 | `@RepeatExecuteLimit(keys="#message.uuid")` | **不够**：默认 `durationTime=0`，只在执行期间加锁，不记录“已完成”标记；顺序重复不拦 |
| 业务层 | 先查 `(voucherId,userId,status=NORMAL)` 再插 | **不够**：查-插不是原子，缺唯一索引 |
| 状态层 | `OrderStatus.NORMAL/CANCEL` | **部分**：有状态字段，但没有版本号/条件更新 |
| Redis 层 | Lua `SADD` 已购集合 | **强**：正常路径能挡住一人一单 |
| DB 主键 | `orderId` 主键 | **部分**：同一条消息重复插入会冲突，但不同消息同一用户不同 orderId 不会 |

`@RepeatExecuteLimit` 的切面逻辑（简化）：

```java
String repeatFlagName = PREFIX_NAME + lockName;
String flagObject = redissonDataHandle.get(repeatFlagName);
if (SUCCESS_FLAG.equals(flagObject)) {
    throw new HmdpFrameException(message);
}
// 本地锁 + 分布式公平锁
obj = joinPoint.proceed();
if (durationTime > 0) {
    redissonDataHandle.set(repeatFlagName, SUCCESS_FLAG, durationTime, TimeUnit.SECONDS);
}
```

默认 `durationTime=0`：

- 执行前查标记；
- 执行后不写标记；
- 只保证“同一时刻只有一个线程执行同一个 uuid”；
- 不保证“执行完之后再来一次会被拒绝”。

所以它更像“防并发重入”，不是“消费幂等”。

结论：

> 如果你要把 plus 的秒杀链路搬到生产，至少补上：
> 1）`(user_id, voucher_id)` 活跃唯一索引；
> 2）`tb_mq_consume_log` 或等价去重表；
> 3）订单状态机/版本号；
> 4）补偿只在“终态失败”执行。

### 7.6.7 消费失败 + 重试的冲突：plus 的一个真问题

plus 的 `afterConsumeFailure` 会立刻回滚 Redis，然后重新抛异常。
如果配置了 `DefaultErrorHandler` 重试：

```text
第 1 次消费：DB 超时 → afterConsumeFailure 回滚 Redis → 抛异常
第 2 次消费：DB 恢复 → 建单成功 → afterConsumeSuccess
```

结果：

- DB 有订单；
- Redis 已经被回滚（库存恢复/用户移除）；
- 下一次 `loadVoucherStock` 从 DB 重新加载，库存看起来又对了；
- 但在这之间，用户可能已经再次下单，造成重复/超卖。

更糟的是：

```text
第 1 次：建单成功，提交事务，但 ACK 前崩溃
第 2 次：查重发现订单存在 → 抛 VOUCHER_ORDER_EXIST
         → afterConsumeFailure 用 NO（不移除用户），但写 RESTORE 日志
```

这不是致命错误，但日志会误导对账。

正确设计：

1. **重试期间不补偿**，只记录失败；
2. **终态失败（重试耗尽/进 DLQ）才补偿**；
3. 补偿前先查 DB：订单存在则不回滚；
4. 补偿本身幂等，用 `orderId`/`traceId` 去重；
5. 对账任务定期比对 Redis 与 DB。

代码结构：

```java
public final void consume(MessageExtend<T> message) {
    Boolean result = beforeConsume(message);
    if (!result) {
        return;
    }
    try {
        doConsume(message);
        afterConsumeSuccess(message);
    } catch (Throwable t) {
        afterConsumeFailure(message, t); // 只记录，不补偿
        throw t;
    }
}
```

终态补偿放在 DLQ consumer / `DeadLetterPublishingRecoverer` 的自定义逻辑里：

```java
public void onTerminalFailure(MessageExtend<SeckillVoucherMessage> message, Throwable t) {
    if (orderExists(message.getMessageBody().getOrderId())) {
        return; // 已经成功，不补偿
    }
    rollbackRedis(message); // 幂等补偿
}
```

### 7.6.8 消费超时：max.poll.interval.ms

Kafka 消费者有两个“超时”：

| 配置 | 作用 | 默认（Kafka 3.x） |
|---|---|---|
| `session.timeout.ms` | 心跳超时，broker 认为消费者死了 | 45000ms |
| `heartbeat.interval.ms` | 心跳间隔 | 3000ms |
| `max.poll.interval.ms` | 两次 poll 之间最大间隔 | 300000ms（5 分钟） |

`max.poll.interval.ms` 是最容易踩的：

```text
listener 处理一条消息 6 分钟
→ 超过 max.poll.interval.ms
→ 消费者被踢出组
→ rebalance
→ 消息被另一个消费者重投
→ 重复处理
```

`DefaultErrorHandler` 的阻塞重试也会占用这个时间：

```java
new ExponentialBackOffWithMaxRetries(5) // 1s,2s,4s,8s,16s ≈ 31s
```

如果每次重试的业务处理要 30 秒，总时间很容易超过 5 分钟。
要么：

- 减少重试次数/退避总时间；
- 用 `@RetryableTopic` 非阻塞重试；
- 把长任务拆成异步，但要做位点管理。

### 7.6.9 Lag：怎么定义、怎么排、怎么告警

**Lag = 分区最新 offset（LEO） - 消费组已提交 offset。**

```text
partition 0: LEO = 1000, committed = 900 → lag = 100
partition 1: LEO = 800,  committed = 800 → lag = 0
group lag = 100
```

Lag 大的原因：

| 原因 | 判断 | 处理 |
|---|---|---|
| 消费者停了 | 实例数/心跳 | 拉起实例 |
| 处理太慢 | 单条耗时、DB 慢查询 | 优化 SQL/批量/加并发 |
| 分区不够 | 消费者数 > 分区数，空闲 | 扩分区（谨慎）或扩实例 |
| 毒消息重试 | 日志反复同一 offset | 修代码/进 DLQ |
| Rebalance 风暴 | 日志频繁 rebalance | 调 `max.poll.interval`/静态成员 |
| 下游限流 | DB/Redis 超时 | 限流/降级/扩容 |
| 生产突增 | 发送速率飙升 | 扩容消费者/限流 |

排查顺序：

```text
1. kafka-consumer-groups.sh --describe --group create_voucher_order
2. 看哪个 partition lag 最大、consumer-id 是否为空
3. 看应用日志有没有 rebalance/超时/重复
4. 看 DB 慢查询、连接池、Redis 延迟
5. 看 topic 分区数、消费者实例数、concurrency
```

告警建议：

- `lag > 1000` 持续 5 分钟；
- `lag` 持续增长 10 分钟；
- 最老未消费消息年龄 > 5 分钟；
- `records-lag-max` 突增；
- 消费者实例数为 0（分区无人消费）。

### 7.6.10 消费端代码骨架（建议版）

```java
@Slf4j
@Component
public class SeckillVoucherConsumer extends AbstractConsumerHandler<SeckillVoucherMessage> {

    @Resource
    private IVoucherOrderService voucherOrderService;

    public SeckillVoucherConsumer() {
        super(SeckillVoucherMessage.class);
    }

    @KafkaListener(
            topics = "${prefix.distinction.name:hmdp}-seckill_voucher_topic",
            groupId = "create_voucher_order",
            concurrency = "3"
    )
    public void onMessage(String value,
                          @Headers Map<String, Object> headers,
                          @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                          Acknowledgment ack) {
        try {
            consumeRaw(value, key, headers);
            ack.acknowledge();
        } catch (Exception e) {
            // 不在这里补偿；交给 error handler 决定重试/终态
            throw e;
        }
    }

    @Override
    protected Boolean beforeConsume(MessageExtend<SeckillVoucherMessage> message) {
        if (message.getMessageBody() == null
                || message.getMessageBody().getOrderId() == null) {
            throw new IllegalArgumentException("invalid seckill message");
        }
        // 延迟丢弃：按业务决定是否保留
        long delay = message.getProducerTime() == null
                ? 0L
                : System.currentTimeMillis() - message.getProducerTime().getTime();
        if (delay > 10_000L) {
            log.warn("drop delayed message, orderId={}, delay={}ms",
                    message.getMessageBody().getOrderId(), delay);
            return false;
        }
        return true;
    }

    @Override
    protected void doConsume(MessageExtend<SeckillVoucherMessage> message) {
        voucherOrderService.createVoucherOrderV2(message);
    }
}
```

注意：

- `concurrency` 不要超过 partition 数；
- `beforeConsume` 返回 false 时，外层仍会 ACK；
- 失败补偿放到终态处理，不要在这里做。

### 7.6.11 消费端检查清单

- [ ] `enable-auto-commit=false` + `ack-mode=manual_immediate`。
- [ ] 只在业务成功后 ACK。
- [ ] 有消息去重表/Redis 去重。
- [ ] 有业务唯一键（DB 唯一索引或等价方案）。
- [ ] 有状态机/版本号防乱序。
- [ ] `max.poll.interval.ms` > 处理时间 + 重试退避。
- [ ] 消费并发 ≤ 分区数。
- [ ] 有 lag 监控和告警。
- [ ] 有毒消息隔离（DLQ）。
- [ ] 失败补偿幂等，且只在终态执行。
- [ ] 日志带 `uuid/orderId/traceId`。

---

## 7.7 重试与 DLQ：DefaultErrorHandler、停车场、人工重放

### 7.7.1 先给异常分类

不是所有异常都该重试。消费端异常分三类：

| 类型 | 例子 | 处理 |
|---|---|---|
| 瞬时/可重试 | DB 连接超时、死锁、Redis 超时、网络抖动 | 退避重试 |
| 终态/业务失败 | 库存不足、券不存在、用户不满足条件 | 不重试，记录/补偿/DLQ |
| 毒消息 | JSON 解析失败、字段缺失、类型错误 | 不重试，直接 DLQ |

分类错误会导致：

- 把瞬时故障当终态 → 订单丢失；
- 把业务失败当可重试 → 重试到天荒地老，堵住分区；
- 把毒消息反复重试 → lag 永远不降。

### 7.7.2 DefaultErrorHandler 是什么

Spring Kafka 的 `DefaultErrorHandler` 是消费端默认错误处理器：

- 捕获 listener 抛出的异常；
- 按 `BackOff` 重试；
- 重试耗尽后，交给 `ConsumerRecordRecoverer`（通常是 `DeadLetterPublishingRecoverer`）；
- 如果 recoverer 成功，提交 offset（可配置）；
- 如果 recoverer 失败，记录日志/继续抛。

默认行为（Spring Kafka 3.x）：

```text
FixedBackOff(0ms, FixedBackOff.DEFAULT_MAX_ATTEMPTS)
→ 默认间隔 0，重试次数接近 9 次（不同版本文档对“attempts/retries”的表述略有差异）
→ 没有 recoverer 时，重试耗尽后记录日志并跳过
```

这个默认值对秒杀订单不合适：

- 间隔 0 的默认重试，很快打完，没有给 DB 恢复时间；
- 没有 DLQ，消息丢了也不知道。

### 7.7.3 推荐配置

```java
@Configuration
public class KafkaErrorHandlerConfig {

    /**
     * 专用于 DLQ 的 KafkaOperations。
     *
     * 重要：这里故意把返回类型写成 KafkaOperations，而不是 KafkaTemplate。
     * Boot 的 KafkaAutoConfiguration 用 @ConditionalOnMissingBean(KafkaTemplate.class)
     * 决定是否创建默认 KafkaTemplate；如果你再声明一个 KafkaTemplate Bean，
     * 默认的 KafkaTemplate 会退避，业务生产者可能注入到错误的模板。
     */
    @Bean("dlqKafkaOperations")
    public KafkaOperations<String, String> dlqKafkaOperations(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    @Bean
    public CommonErrorHandler kafkaErrorHandler(
            @Qualifier("dlqKafkaOperations") KafkaOperations<String, String> dlqTemplate) {

        // 目标 topic = 原 topic + ".DLQ"；partition = -1 让 producer 自己选
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                dlqTemplate,
                (record, ex) -> new TopicPartition(record.topic() + ".DLQ", -1));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(4);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(5000);
        // 总退避约 0.5 + 1 + 2 + 4 = 7.5 秒，远小于 max.poll.interval

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.setCommitRecovered(true); // 恢复成功后提交 offset，避免无限重投
        handler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                DeserializationException.class,
                MessageConversionException.class,
                HmdpFrameException.class
        );
        return handler;
    }
}
```

逐项解释：

- `DeadLetterPublishingRecoverer`：把失败消息发到 DLQ；
- destination resolver：`record.topic() + ".DLQ"`，partition `-1`；
- `ExponentialBackOffWithMaxRetries(4)`：初始 500ms，倍数 2，最多 5 次尝试；
- `setCommitRecovered(true)`：恢复成功后提交 offset；
- `addNotRetryableExceptions`：这些异常不重试，直接进 DLQ；
- `HmdpFrameException` 是否该全部不重试？不一定。如果它包的是“库存不足”这种终态，直接 DLQ；
  如果是“DB 暂时不可用”，应该重试。实际项目建议细分异常类型，不要一刀切。
- 为什么 DLQ 的 Bean 返回 `KafkaOperations` 而不是 `KafkaTemplate`：
  Boot 的 `KafkaAutoConfiguration` 在创建默认 `KafkaTemplate` 时带有
  `@ConditionalOnMissingBean(KafkaTemplate.class)`。你只要声明了任意一个 `KafkaTemplate` Bean，
  默认的 `KafkaTemplate` 就不会创建，业务代码可能注入到 DLQ 的 String 模板上。
  返回类型写 `KafkaOperations` 可以避开这个条件，同时 `DeadLetterPublishingRecoverer`
  只依赖 `KafkaOperations`，完全够用。

### 7.7.4 序列化器的坑：DLQ 消息变成带引号的字符串

这是最容易踩的坑之一。

场景：

```text
生产端：JsonSerializer
消费端：StringDeserializer（拿到 JSON 字符串）
DLQ：DeadLetterPublishingRecoverer 用默认 KafkaTemplate（value-serializer=JsonSerializer）
```

`DeadLetterPublishingRecoverer` 拿到的 value 是 `String`（因为消费端是 StringDeserializer）。
如果它用 `JsonSerializer` 发 DLQ，会把字符串再序列化成 JSON 字符串：

```text
原消息：{"messageBody":{...}}
DLQ：  "{\"messageBody\":{...}}"
```

DLQ 消费者再用 `JSON.parseObject` 解析，就会失败。

解决：

1. **给 DLQ 单独配 `StringSerializer` 的 `KafkaTemplate`**（上面的代码）；
2. 或者让 DLQ 消费者用 `JsonDeserializer`/`StringDeserializer` 匹配；
3. 或者用 `ByteArraySerializer` 保留原始字节。

推荐方案 1：DLQ 就是给人看的，保持原始 JSON 字符串最直观。

### 7.7.5 @RetryableTopic：非阻塞重试

`DefaultErrorHandler` 是**阻塞重试**：

```text
listener 线程 sleep → 重试 → 再 sleep → ...
```

优点：实现简单，顺序保持。
缺点：占着分区，重试期间 lag 上涨；总退避时间受 `max.poll.interval.ms` 限制。

`@RetryableTopic` 是**非阻塞重试**：

```java
@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
        autoCreateTopics = "true",
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        dltTopicSuffix = ".DLQ"
)
@KafkaListener(topics = "hmdp-seckill_voucher_topic", groupId = "create_voucher_order")
public void onMessage(String value, Acknowledgment ack) {
    // ...
}
```

它会创建：

```text
hmdp-seckill_voucher_topic-retry-0
hmdp-seckill_voucher_topic-retry-1
hmdp-seckill_voucher_topic-retry-2
hmdp-seckill_voucher_topic.DLQ
```

对比：

| 维度 | DefaultErrorHandler | @RetryableTopic |
|---|---|---|
| 是否阻塞分区 | 是 | 否 |
| 顺序 | 保持 | 可能乱序 |
| 实现复杂度 | 低 | 中（多 topic） |
| 适用 | 短重试、强顺序 | 长退避、高吞吐 |
| 运维 | 简单 | 多 topic、多消费者组 |

秒杀订单建议：

- 先用 `DefaultErrorHandler` + 短退避（总时间 < 30 秒）；
- 如果重试需要几分钟，用 `@RetryableTopic`；
- 不管哪种，最终都要有 DLQ 和人工处理。

### 7.7.6 DLQ 设计

#### topic 命名

```text
主 topic：hmdp-seckill_voucher_topic
DLQ：   hmdp-seckill_voucher_topic.DLQ
```

统一规则，不要一个 topic 一个命名法。

#### DLQ topic 配置

| 配置 | 建议 | 理由 |
|---|---|---|
| partition | 与主 topic 相同或更多 | 避免消费瓶颈 |
| replication.factor | 3（生产） | DLQ 也不能丢 |
| retention.ms | 30 天 | 人工处理需要时间 |
| cleanup.policy | delete | 不要 compact，保留所有失败消息 |
| min.insync.replicas | 2 | 与主 topic 一致 |

#### DLQ 消息里要有什么

`DeadLetterPublishingRecoverer` 会自动加一些 header（不同版本名称略有差异）：

```text
kafka_dlt-original-topic
kafka_dlt-original-partition
kafka_dlt-original-offset
kafka_dlt-original-timestamp
kafka_dlt-exception-fqcn
kafka_dlt-exception-message
kafka_dlt-exception-stacktrace
```

你自己的业务 header：

```text
uuid
orderId
userId
voucherId
traceId
retryCount
firstSeen
```

这些 header 是人工排查的命脉。没有它们，DLQ 只是一堆 JSON。

#### DLQ 消费者不要自动回主 topic

错误做法：

```text
DLQ consumer → 直接 send 回主 topic → 又失败 → 又进 DLQ → 无限循环
```

正确做法：

```text
DLQ consumer → 落库（停车场）→ 告警 → 人工/工具重放 → 标记结果
```

### 7.7.7 停车场表

“停车场”不是比喻，就是一张表，记录每一条死信的处理状态。

```sql
CREATE TABLE tb_mq_dead_letter (
  id BIGINT PRIMARY KEY,
  message_id VARCHAR(64) NOT NULL COMMENT '消息 uuid',
  original_topic VARCHAR(128) NOT NULL,
  partition_no INT NOT NULL,
  offset_no BIGINT NOT NULL,
  message_key VARCHAR(128),
  payload TEXT NOT NULL,
  headers_json TEXT,
  exception_class VARCHAR(256),
  exception_message VARCHAR(1024),
  status TINYINT NOT NULL DEFAULT 0 COMMENT '0 NEW,1 REPLAYING,2 REPLAYED,3 IGNORED',
  replay_count INT NOT NULL DEFAULT 0,
  first_seen DATETIME NOT NULL,
  last_seen DATETIME NOT NULL,
  remark VARCHAR(512),
  create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_message_id (message_id),
  KEY idx_status (status),
  KEY idx_topic_partition_offset (original_topic, partition_no, offset_no)
);
```

字段解释：

- `message_id`：消息 `uuid`，幂等键；
- `original_topic/partition/offset`：定位原始消息；
- `payload`：原始 JSON；
- `headers_json`：DLT headers；
- `exception_class/message`：失败原因；
- `status`：NEW/REPLAYING/REPLAYED/IGNORED；
- `replay_count`：重放次数，防止无限重放。

### 7.7.8 DLQ 消费者代码

```java
@Slf4j
@Component
public class SeckillVoucherDlqConsumer {

    @Resource
    private MqDeadLetterService deadLetterService;

    @KafkaListener(
            topics = "${prefix.distinction.name:hmdp}-seckill_voucher_topic.DLQ",
            groupId = "seckill_voucher_dlq"
    )
    public void onMessage(String value,
                          @Headers Map<String, Object> headers,
                          @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                          Acknowledgment ack) {
        try {
            deadLetterService.save(value, key, headers);
            ack.acknowledge();
        } catch (Exception e) {
            log.error("save DLQ message failed", e);
            throw e; // 让 error handler 重试/记录
        }
    }
}
```

`MqDeadLetterService.save`：

```java
@Transactional
public void save(String value, String key, Map<String, Object> headers) {
    MessageExtend<SeckillVoucherMessage> message =
            JSON.parseObject(value, new TypeReference<MessageExtend<SeckillVoucherMessage>>() {});
    SeckillVoucherMessage body = message.getMessageBody();

    MqDeadLetter entity = new MqDeadLetter();
    entity.setId(snowflakeIdGenerator.nextId());
    entity.setMessageId(message.getUuid());
    entity.setOriginalTopic(header(headers, "kafka_dlt-original-topic"));
    entity.setPartitionNo(intHeader(headers, "kafka_dlt-original-partition"));
    entity.setOffsetNo(longHeader(headers, "kafka_dlt-original-offset"));
    entity.setMessageKey(key);
    entity.setPayload(value);
    entity.setHeadersJson(JSON.toJSONString(headers));
    entity.setExceptionClass(header(headers, "kafka_dlt-exception-fqcn"));
    entity.setExceptionMessage(header(headers, "kafka_dlt-exception-message"));
    entity.setStatus(0);
    entity.setFirstSeen(LocalDateTime.now());
    entity.setLastSeen(LocalDateTime.now());

    try {
        deadLetterMapper.insert(entity);
    } catch (DuplicateKeyException e) {
        deadLetterMapper.updateLastSeen(message.getUuid());
    }
}
```

注意：

- DLQ 消费者自己也可能失败，所以它也需要重试/告警；
- 落库用 `message_id` 唯一键去重；
- 不要把 DLQ 消费者的异常吞掉，否则消息会“静默消失”。

### 7.7.9 人工重放

重放流程：

```text
1. 查询 tb_mq_dead_letter where status=0
2. 选择一条/一批
3. 校验原因是否已修复（代码发布/数据修复）
4. 发送回原 topic，带 replayCount+1 header
5. 发送成功 → status=2 REPLAYED
6. 发送失败 → status=0，记录错误
```

代码骨架：

```java
@Transactional
public void replay(Long id, String operator) {
    MqDeadLetter entity = deadLetterMapper.selectByIdForUpdate(id);
    if (entity == null || entity.getStatus() == 2) {
        return;
    }
    if (entity.getReplayCount() >= 3) {
        throw new HmdpFrameException("replay count exceeded");
    }
    entity.setStatus(1);
    entity.setReplayCount(entity.getReplayCount() + 1);
    deadLetterMapper.updateById(entity);

    Map<String, String> headers = new HashMap<>();
    headers.put("replayCount", String.valueOf(entity.getReplayCount()));
    headers.put("replayOperator", operator);

    kafkaTemplate.send(entity.getOriginalTopic(),
            entity.getMessageKey(),
            JSON.parseObject(entity.getPayload(), MessageExtend.class))
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    deadLetterMapper.markReplayed(id);
                } else {
                    deadLetterMapper.markReplayFailed(id, ex.getMessage());
                }
            });
}
```

安全要求：

- 重放要限流，避免把主 topic 再打爆；
- 重放要审批/审计，记录操作人；
- 重放必须幂等，消费端能处理重复；
- 不要自动重放，尤其是毒消息。

### 7.7.10 plus 的生产端 DLQ 实现

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\producer\SeckillVoucherInvalidationProducer.java`

它的 `afterSendFailure` 做了：

```java
int retryCount = headers.getOrDefault("retryCount", 0);
if (retryCount < retryMaxAttempts) {
    long backoff = Math.min(initialBackoffMillis * (1L << retryCount), maxBackoffMillis);
    headers.put("retryCount", String.valueOf(retryCount + 1));
    headers.put("lastError", truncate(errMsg));
    message.setHeaders(headers);
    sleepQuietly(backoff);
    sendRecord(topic, message);
    return;
}
sendToDlq(topic, body, "send_invalid_cache_broadcast_failed: " + truncate(errMsg));
```

这是**生产端重试**，不是消费端重试：

```text
KafkaTemplate.send 失败
  → 回调里 sleep + 重发
  → 超过次数 → 发 .DLQ
```

问题：

1. `sleepQuietly` 在 producer 回调线程上睡，会阻塞其他发送；
2. 递归 `sendRecord` 失败会再次进入 `afterSendFailure`，靠 `retryCount` 防无限递归；
3. `sendToDlq` 用 `MessageExtend.of(payload)` 新建消息，**丢失原 uuid/key/headers**；
4. `sendToDlq` 设置 `Map.of("dlqReason", reason)` 覆盖原 headers，`retryCount`/`lastError` 也没了；
5. DLQ 消费者 `SeckillVoucherInvalidationDlqConsumer` 只审计，不重放。

文件：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\consumer\SeckillVoucherInvalidationDlqConsumer.java`

```java
@Override
protected void doConsume(MessageExtend<SeckillVoucherInvalidationMessage> message) {
    SeckillVoucherInvalidationMessage body = message.getMessageBody();
    if (Objects.isNull(body.getVoucherId())) {
        safeInc("seckill_invalidation_dlq_replay_skipped", "reason", "invalid_payload");
        return;
    }
    safeInc("seckill_invalidation_dlq", "reason", "invalid_payload");
    auditLog.error("SECKILL_INVALIDATION_DLQ | message={}", JSON.toJSONString(message));
}
```

它只做：

- 空载荷检查；
- 指标 +1；
- 打 AUDIT 日志。

没有落库、没有告警升级、没有重放。对缓存失效这种“可丢”的场景可以接受；
对订单 DLQ 不够。

改进 `sendToDlq`：

```java
public final <T> CompletableFuture<SendResult<String, M>> sendToDlq(
        String originalTopic, M original, T payload, String reason) {
    String dlqTopic = originalTopic + ".DLQ";
    M message = (M) MessageExtend.of(payload, original.getKey(), original.getHeaders());
    message.setUuid(original.getUuid());     // 保留原 uuid
    message.setProducerTime(original.getProducerTime());
    Map<String, String> headers = new HashMap<>(original.getHeaders() == null
            ? Map.of() : original.getHeaders());
    headers.put("dlqReason", reason);
    headers.put("originalTopic", originalTopic);
    message.setHeaders(headers);
    return sendRecord(dlqTopic, message);
}
```

### 7.7.11 DLQ 反模式

| 反模式 | 后果 |
|---|---|
| DLQ 消费者自动重放回主 topic | 无限循环，lag 爆炸 |
| DLQ 用和主 topic 一样的短 retention | 还没处理就被删 |
| DLQ 没有消费者/告警 | 消息静默堆积 |
| DLQ 消息丢了 uuid/key | 无法关联业务 |
| DLQ 消费者吞异常 | 消息被 ACK，永久丢失 |
| 所有异常都重试 | 毒消息堵分区 |
| 重试没有上限 | 资源耗尽 |
| 重放不幂等 | 重复订单/重复扣款 |

### 7.7.12 DLQ 运行手册

当 DLQ 有消息：

1. **确认量级**：`kafka-consumer-groups.sh --describe --group seckill_voucher_dlq`；
2. **看异常分类**：`exception_class` 分组统计；
3. **看是否集中**：同一 topic/partition/时间段，可能是系统性问题；
4. **修复根因**：代码 bug、数据问题、下游故障；
5. **小批量重放**：先 1 条，验证成功再批量；
6. **观察主 topic lag/错误率**；
7. **标记/归档**：`REPLAYED`/`IGNORED`，写备注；
8. **复盘**：为什么会进 DLQ，如何提前发现。

---

## 7.8 延迟消息：Kafka 不支持，怎么办

### 7.8.1 Kafka 为什么没有延迟消息

Kafka 的设计目标是**高吞吐、顺序追加、分区日志**。
消息一旦写入，就按 offset 顺序被消费；broker 不会“等到某个时间再投递”。

你能做的只有：

- 消费者自己等（`Thread.sleep`）——会阻塞分区，绝对不要；
- 外部系统记录“什么时候该投递”，到点再发一条新消息；
- 用支持延迟的 MQ（RocketMQ 延迟级别、Pulsar delayed delivery）。

### 7.8.2 四种方案对比

| 方案 | 精度 | 可靠性 | 吞吐 | 复杂度 | 适用 |
|---|---|---|---|---|---|
| Redisson `RDelayedQueue` | 秒级 | 中（Redis 持久化） | 中 | 低 | 开抢提醒、通知 |
| 延迟 topic + 调度服务 | 秒级/分钟级 | 高（Kafka） | 高 | 中 | 订单超时、重试 |
| DB 定时扫描 | 秒级/分钟级 | 高（MySQL） | 低/中 | 低 | 订单关闭、补偿 |
| RocketMQ/Pulsar 延迟 | 秒级/级别 | 高 | 高 | 换 MQ | 不想自己搭 |

### 7.8.3 plus 的做法：Redisson 延迟队列

plus 有一套 `hmdp-service-delay-queue-framework`，底层是 Redisson `RDelayedQueue` + `RBlockingQueue`。

文件位置：

```text
D:\java-project\xaingmu\hmdp-plus\hmdp-redisson-framework\hmdp-service-delay-queue-framework\
  src\main\java\org\javaup\
    config\DelayQueueAutoConfig.java
    config\DelayQueueProperties.java
    context\DelayQueueContext.java
    context\DelayQueueProduceCombine.java
    context\DelayQueueBasePart.java
    context\DelayQueuePart.java
    core\DelayProduceQueue.java
    core\DelayConsumerQueue.java
    core\DelayBaseQueue.java
    core\ConsumerTask.java
    event\DelayQueueInitHandler.java
```

#### 发送端

`DelayQueueContext.sendMessage`：

```java
public void sendMessage(String topic, String content, long delayTime, TimeUnit timeUnit) {
    DelayQueueProduceCombine combine = delayQueueProduceCombineMap.computeIfAbsent(
            topic, k -> new DelayQueueProduceCombine(delayQueueBasePart, topic));
    combine.offer(content, delayTime, timeUnit);
}
```

`DelayQueueProduceCombine` 按 `isolationRegionCount` 分片：

```java
for (int i = 0; i < isolationRegionCount; i++) {
    delayProduceQueueList.add(new DelayProduceQueue(redissonClient, topic + "-" + i));
}
```

`DelayProduceQueue`：

```java
private final RDelayedQueue<String> delayedQueue;

public DelayProduceQueue(RedissonClient redissonClient, String relTopic) {
    super(redissonClient, relTopic);
    this.delayedQueue = redissonClient.getDelayedQueue(blockingQueue);
}

public void offer(String content, long delayTime, TimeUnit timeUnit) {
    delayedQueue.offer(content, delayTime, timeUnit);
}
```

Redisson 内部：

```text
RDelayedQueue.offer(value, delay, unit)
  → 写入一个 ZSET（score = 到期时间）
  → 后台任务扫描到期元素
  → 到期后移动到目标 RBlockingQueue
  → 消费者 take() 拿到
```

#### 消费端

`DelayQueueInitHandler` 在应用启动完成后，为每个 `ConsumerTask` 创建 `isolationRegionCount` 个 `DelayConsumerQueue`：

```java
for (int i = 0; i < isolationRegionCount; i++) {
    DelayConsumerQueue queue = new DelayConsumerQueue(
            delayQueuePart, consumerTask.topic() + "-" + i);
    queue.listenStart();
}
```

`DelayConsumerQueue.listenStart`：

```java
listenStartThreadPool.execute(() -> {
    while (!Thread.interrupted()) {
        String content = blockingQueue.take();       // 到期消息
        executeTaskThreadPool.execute(() -> {
            try {
                consumerTask.execute(content);
            } catch (Exception e) {
                log.error("consumer execute error", e);
            }
        });
    }
});
```

#### 业务使用

`VoucherServiceImpl`：

```java
String topic = SpringUtil.getPrefixDistinctionName() + "-" + DELAY_VOUCHER_REMINDER;
delayQueueContext.sendMessage(topic, content, delaySeconds, TimeUnit.SECONDS);
```

`ConsumerDelayedVoucherReminder` 实现 `ConsumerTask`：

```java
@Override
public void execute(String content) {
    DelayedVoucherReminderMessage msg = parseMessage(content);
    if (msg == null) return;

    SeckillVoucherFullModel voucher = seckillVoucherService.queryByVoucherId(msg.getVoucherId());
    if (voucher == null) return;

    Set<String> userIds = buildAudienceUserIds(voucher);
    notifyUsers(msg.getVoucherId(), msg.getBeginTime(), userIds);
}

@Override
public String topic() {
    return SpringUtil.getPrefixDistinctionName() + "-" + DELAY_VOUCHER_REMINDER;
}
```

它做了三件正确的事：

1. **到点重新查券**：不信任延迟消息里的状态；
2. **重新算人群**：等级/店铺/Top 买家可能变了；
3. **Redis SETNX 去重**：同一用户同一券在窗口内只提醒一次。

```java
boolean shouldNotify = redisCache.setIfAbsent(
        dedupKey(voucherId, userId), "1", dedupWindowSeconds, TimeUnit.SECONDS);
if (!shouldNotify) continue;
```

#### 这套方案的局限

| 局限 | 说明 | 缓解 |
|---|---|---|
| 没有 ACK | `blockingQueue.take()` 后消息已从队列移除 | 业务幂等 + 对账；重要消息用 DB 扫描 |
| 执行异常只记日志 | `consumerTask.execute` 抛异常被 catch | 落失败表 + 告警 + 重试 |
| 线程池满会丢消息 | `execute` 被拒绝时，消息已经 take 出来 | 用 `CallerRunsPolicy` 或有界队列 + 阻塞提交 |
| Redis 持久化窗口 | AOF `everysec` 可能丢 1 秒 | 重要场景用 DB；Redis 配 AOF + 主从 |
| 分片数必须一致 | 生产者和消费者都用 `isolationRegionCount` | 配置统一，变更时双写/迁移 |
| 时钟依赖 | 到期时间基于 Redis 时间 | 确保 Redis/应用时钟同步 |

> 结论：Redisson 延迟队列适合“提醒/通知”这种**可容忍偶发丢失**的场景。
> 订单超时关闭、支付超时这种“不能丢”的场景，用 DB 扫描或延迟 topic。

### 7.8.4 延迟 topic + 调度服务

思路：

```text
业务消息
  → 发到 delay topic（带 deliverAt）
  → 调度服务消费 delay topic
  → 存 DB/时间轮
  → 到点后发到真实 topic
  → 真实消费者处理
```

为什么不直接 `Thread.sleep`：

- 阻塞 consumer 线程 → `max.poll.interval.ms` 超时 → rebalance；
- 一个延迟 1 小时的消息会占住分区 1 小时；
- 重启后内存里的 sleep 全丢。

调度服务设计：

```text
表：tb_delay_task
  id, topic, message_key, payload, deliver_at, status, retry_count, ...
```

调度循环：

```sql
SELECT * FROM tb_delay_task
WHERE status = 0 AND deliver_at <= NOW()
ORDER BY deliver_at
LIMIT 100
FOR UPDATE SKIP LOCKED;
```

到点后：

```java
kafkaTemplate.send(task.getTopic(), task.getMessageKey(), task.getPayload())
        .get(3, TimeUnit.SECONDS);
markDone(task.getId());
```

优点：

- 消息持久化在 DB，重启不丢；
- 可以查询/补偿；
- 精度取决于扫描间隔（1s/5s）。

缺点：

- DB 压力；
- 需要处理“扫描到了但发送失败”的重试；
- 大量延迟任务需要分片/时间轮。

### 7.8.5 定时扫描：最简单可靠的方案

如果只是“订单 15 分钟未支付则关闭”，不需要 Kafka 延迟消息：

```sql
CREATE TABLE tb_order_timeout_task (
  id BIGINT PRIMARY KEY,
  order_id BIGINT NOT NULL,
  user_id BIGINT NOT NULL,
  voucher_id BIGINT NOT NULL,
  execute_time DATETIME NOT NULL,
  status TINYINT NOT NULL DEFAULT 0, -- 0待执行 1成功 2失败
  retry_count INT NOT NULL DEFAULT 0,
  last_error VARCHAR(512),
  create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_order_id (order_id),
  KEY idx_status_time (status, execute_time)
);
```

扫描：

```java
@Scheduled(fixedDelay = 5000)
public void scan() {
    List<OrderTimeoutTask> tasks = mapper.selectDue(100);
    for (OrderTimeoutTask task : tasks) {
        try {
            orderService.closeIfUnpaid(task.getOrderId());
            mapper.markDone(task.getId());
        } catch (Exception e) {
            mapper.markFailed(task.getId(), e.getMessage());
        }
    }
}
```

`closeIfUnpaid` 必须幂等：

```sql
UPDATE tb_voucher_order
SET status = CANCEL, update_time = NOW()
WHERE id = ? AND status = NORMAL;
```

优点：

- 简单、可靠、可查；
- 不依赖 Kafka/Redisson；
- 失败可重试。

缺点：

- 精度受扫描间隔限制；
- 任务量大时 DB 压力大；
- 需要分片/批量优化。

### 7.8.6 本项目怎么选

| 业务 | 方案 | 理由 |
|---|---|---|
| 开抢提醒 | Redisson 延迟队列 | 量大、可容忍偶发丢失、实现简单 |
| 订单 15 分钟未支付关闭 | DB 定时扫描 | 不能丢、要可查、逻辑简单 |
| 支付超时/退款重试 | DB 扫描 + 对账 | 涉及钱，必须可靠 |
| 通用延迟事件 | 延迟 topic + 调度服务 | 解耦、可扩展 |

### 7.8.7 延迟消息的三个原则

1. **到点必须重新校验**
   - 券是否还存在、是否开始/结束；
   - 订单是否已支付/取消；
   - 用户是否还有资格。
2. **延迟消息必须幂等**
   - 同一条提醒可能执行多次；
   - 用业务键 + 去重表/SETNX。
3. **延迟消息不能替代对账**
   - 延迟队列可能丢；
   - 定时对账发现“该关没关/该提醒没提醒”。

---

## 7.9 顺序、重复、事务与一致性

### 7.9.1 Kafka 能保证什么顺序

| 范围 | 是否有序 |
|---|---|
| 单 partition 内 | 有序 |
| 同一 topic 多 partition | 不保证 |
| 同一 key（同 partition） | 有序 |
| 生产端重试（幂等 + max.in.flight ≤ 5） | 保持顺序 |
| 消费端单线程处理单 partition | 保持顺序 |
| 消费端多线程/异步 handoff | 可能乱序 |
| 跨 topic | 不保证 |

### 7.9.2 顺序的三个前提

要让“同一用户的订单有序”，必须同时满足：

1. **生产端 key 一致**：同一用户用 `userId` 做 key；
2. **消费端单线程处理该 partition**：`concurrency` 分配后，一个 partition 只给一个线程；
3. **消费端不要异步 handoff**：如果 listener 把消息丢给线程池就 ACK，顺序丢失。

plus 的现状：

- `SeckillVoucherProducer.sendPayload(topic, payload)` 没有 key；
- sticky partitioner 可能把同一用户的消息分到不同分区；
- 消费端 `concurrency` 默认 1（单实例），多实例时按 partition 分配；
- `afterConsumeSuccess` 用了线程池，但只做副作用，不影响建单顺序。

所以：

> 建单本身在 listener 线程里同步执行，单 partition 内有序；
> 但“同一用户一定在同一 partition”不成立。

修复：

```java
seckillVoucherProducer.sendPayload(
        topic,
        String.valueOf(body.getUserId()),
        body,
        Map.of("eventType", "SECKILL_ORDER_CREATE"));
```

### 7.9.3 热点分区

按 `userId` 分区会有一个问题：

```text
大 V 用户/羊毛党批量账号 → 同一个 key → 同一个 partition → 热
```

缓解：

- 用 `userId` 的 hash 加随机后缀（牺牲同用户顺序）；
- 用 `orderId` 做 key（均匀，但无用户顺序）；
- 增加 partition 数（不能解决单 key 热）；
- 消费端按业务做并发控制，不依赖分区顺序。

秒杀场景通常不需要“同一用户严格有序”，因为：

- Lua 已经用 `SADD` 保证一人一单；
- DB 有唯一键/查重；
- 乱序的重复消息会被幂等拦住。

所以 key 的选择可以更偏向“均匀分布”：

```text
key = orderId   → 均匀，幂等靠 orderId
key = userId    → 用户维度有序，但可能热
```

plus 目前用 null，既不有序也不可控，建议至少选一个。

### 7.9.4 重复的三个层次

| 层次 | 重复来源 | 解决 |
|---|---|---|
| 消息重复 | 生产重试、ACK 失败、rebalance | `uuid` 去重表/Redis |
| 业务重复 | 同一用户多条不同消息 | `(userId, voucherId)` 唯一键 |
| 状态重复 | 旧消息覆盖新状态 | 状态机/版本号 |

### 7.9.5 Kafka 事务能做什么

Kafka 事务 API：

```java
@Bean
public ProducerFactory<String, MessageExtend<?>> producerFactory() {
    Map<String, Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "hmdp-tx-");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    return new DefaultKafkaProducerFactory<>(props);
}

@Bean
public KafkaTransactionManager<String, MessageExtend<?>> kafkaTransactionManager(
        ProducerFactory<String, MessageExtend<?>> producerFactory) {
    return new KafkaTransactionManager<>(producerFactory);
}
```

> 注意：上面声明了 `ProducerFactory` Bean，Boot 的默认 `ProducerFactory`/`KafkaTemplate` 会自动退避。
> 如果你只是想给某个局部场景加事务，不要覆盖全局默认 Bean；
> 应该建独立的 `ProducerFactory` + `KafkaTemplate` + `KafkaTransactionManager`，并用 `@Qualifier` 注入。
> 这段代码只用于说明概念，不要直接贴进主链路。

使用：

```java
@Transactional("kafkaTransactionManager")
public void sendInTransaction(String topic, MessageExtend<?> message) {
    kafkaTemplate.send(topic, message);
    // 其他 Kafka 写操作
}
```

消费端：

```yaml
spring:
  kafka:
    consumer:
      isolation-level: read_committed
```

事务能保证：

- 多条 Kafka 消息原子提交/回滚；
- `read_committed` 消费者看不到未提交消息；
- 配合 `sendOffsetsToTransaction`，可以做 consume-transform-produce 的 exactly-once（Kafka → Kafka）。

事务不能保证：

- MySQL 和 Kafka 的原子性；
- Redis 和 Kafka 的原子性；
- 跨系统 exactly-once。

### 7.9.6 三种一致性边界

#### 边界 1：Kafka → Kafka

```text
读 topic A → 处理 → 写 topic B + 提交 A 的 offset
```

可以用 Kafka 事务 + `sendOffsetsToTransaction` 做到 exactly-once。
但本项目不是这个场景。

#### 边界 2：Kafka → MySQL

```text
读 Kafka → 写 MySQL → 提交 offset
```

这是 at-least-once：

- DB 提交成功，offset 提交失败 → 重复消费；
- DB 提交失败，offset 未提交 → 重试；
- 解决：DB 唯一键/去重表 + 幂等。

不能用 Kafka 事务覆盖 MySQL。所谓“Kafka + DB 分布式事务”通常是：

- Outbox（DB 事务写消息表）；
- 或 Saga/对账；
- 不是 2PC。

#### 边界 3：Redis → Kafka

```text
Lua 扣 Redis → 发 Kafka
```

这是本项目生产端的场景。

- Lua 和 Kafka 发送不是原子的；
- 进程崩溃会丢消息；
- 解决：Redis Outbox / 对账 / 接受窗口。

### 7.9.7 Exactly-once 的真实边界

| 说法 | 真实性 |
|---|---|
| Kafka 支持 exactly-once | 仅在 Kafka 内部（producer TX + read_committed） |
| 开了幂等就是 exactly-once | 错，只是 producer 单会话单分区不重复 |
| 手动 ACK 就是 exactly-once | 错，是 at-least-once |
| DB 唯一键 + 去重表 = exactly-once | 效果上接近，本质是“幂等 + at-least-once” |
| 端到端 exactly-once 很容易 | 错，跨系统几乎都要业务幂等 |

工程上更准确的说法：

> **At-least-once + 幂等 = 效果上的 exactly-once（effectively-once）。**

### 7.9.8 秒杀链路的一致性模型

```text
1. Redis Lua：预占库存 + 记录用户 + 写 trace
   （强原子，但只是“预占”，不是最终事实）

2. Kafka：传递“创建订单”命令
   （至少一次，可能重复/延迟）

3. MySQL：订单表 + 库存表 + 对账日志
   （最终事实，事务保证单库原子）

4. 对账：Redis 预占 vs MySQL 订单
   （发现不一致，补偿/人工）
```

这不是“强一致”，而是“最终一致 + 业务补偿”。

状态机：

```text
Redis 预占
  → Kafka 消息已发
  → DB 订单已创建（NORMAL）
  → 支付/核销/取消
```

对账要覆盖的异常：

| 异常 | 表现 | 处理 |
|---|---|---|
| Redis 扣了，Kafka 没发 | 无订单，库存少 | 回滚/补发 |
| Kafka 发了，DB 没单 | 消息重试/DLQ | 重试/补单 |
| DB 有单，ACK 失败 | 重复消息 | 幂等 |
| Redis 回滚了，DB 有单 | 库存/用户状态不一致 | 以 DB 为准，修 Redis |
| 订单取消，Redis 没恢复 | 用户不能再买 | 取消时回滚 Redis |
| 延迟消息丢弃 | 库存回滚，用户可重试 | 对账确认 |

### 7.9.9 事务配置要不要上

对本项目：

| 场景 | 要不要 Kafka 事务 |
|---|---|
| 秒杀下单 | **不建议**：Redis + Kafka + DB 跨系统，事务覆盖不了；用幂等 + 对账 |
| 缓存失效广播 | 不需要 |
| 纯 Kafka 流处理 | 可以，但本项目没有 |
| 支付/账务 | 优先 DB 事务 + Outbox，不靠 Kafka 事务 |

Kafka 事务的代价：

- 事务超时、生产者 fencing；
- `read_committed` 增加延迟；
- 运维复杂度上升；
- 不能解决 DB/Redis 的原子性。

### 7.9.10 顺序与重复的检查清单

- [ ] 顺序需求明确：按用户/按券/不需要。
- [ ] key 与顺序需求匹配。
- [ ] 消费端没有“ACK 后异步处理”。
- [ ] 幂等三层至少有两层。
- [ ] 状态机只允许合法迁移。
- [ ] 没有滥用 Kafka 事务。
- [ ] 跨系统一致性有对账/补偿。
- [ ] 重复消息不会造成重复扣款/重复发券。

---

## 7.10 从 Redis Stream 迁移：映射表与改造步骤

### 7.10.1 概念映射表

| Redis Stream | Kafka | 说明 |
|---|---|---|
| `stream.orders` | `hmdp-seckill_voucher_topic` | 消息通道 |
| `XADD stream.orders * field value...` | `kafkaTemplate.send(topic, key, message)` | 生产 |
| `XGROUP CREATE stream.orders g1 0` | `group-id: create_voucher_order` + topic 预建 | 消费组 |
| `XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 2000 STREAMS stream.orders >` | `@KafkaListener` + `poll` | 消费 |
| consumer `c1` | 消费者实例/`concurrency` 线程 | 一个 partition 只给一个消费者 |
| `XACK stream.orders g1 <id>` | `Acknowledgment.acknowledge()` | 确认 |
| PEL（Pending Entries List） | 未提交 offset + 重试/DLQ | 未确认消息 |
| `XPENDING` | `kafka-consumer-groups.sh --describe` | 查看积压 |
| `XAUTOCLAIM` | rebalance + 重试 | 转移未确认消息 |
| `MAXLEN`/`MINID` | `retention.ms`/`retention.bytes` | 保留 |
| message ID | offset + `uuid` | 定位 |
| field map | `MessageExtend` + 业务 body | 结构化 |
| 阻塞读 | `poll` | 拉模型 |
| 单线程 `VoucherOrderHandler` | `concurrency` + 多实例 | 水平扩展 |
| `handlerPendingList()` | `DefaultErrorHandler` + DLQ | 异常兜底 |

### 7.10.2 当前代码清单

| 文件 | 现在 | 迁移动作 |
|---|---|---|
| `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` | `@PostConstruct` 启动 `VoucherOrderHandler`，`XREADGROUP`/`XACK`/`handlerPendingList` | 删除消费线程；生产改发 Kafka；新增 `createVoucherOrderV2` |
| `src/main/resources/seckill.lua` | 扣库存 + `SADD` + `XADD` | 删除 `XADD`；返回扣减数量 |
| `src/main/resources/application.yaml` | 只有 Redis/MySQL | 加 `spring.kafka` |
| `pom.xml` | 无 Kafka 依赖 | 加 `spring-kafka` |
| `IVoucherOrderService.java` | `createVoucherOrder(VoucherOrder)`/`handleVoucherOrder` | 新增 `createVoucherOrderV2(MessageExtend<...>)` |
| 新增 `com.hmdp.mq.*` | 无 | `MessageExtend`、生产者/消费者基类、消息类 |
| 新增 `com.hmdp.config.KafkaConfig` | 无 | 错误处理/DLQ/topic |

### 7.10.3 目标文件布局

阶段 1（单模块，先跑通）：

```text
src/main/java/com/hmdp/
  mq/
    MessageExtend.java
    AbstractProducerHandler.java
    AbstractConsumerHandler.java
    seckill/
      SeckillVoucherMessage.java
      SeckillVoucherProducer.java
      SeckillVoucherConsumer.java
  config/
    KafkaConfig.java
    KafkaTopicConfig.java
```

阶段 2（多模块）再搬到：

```text
hm-dianping-framework/src/main/java/com/hmdp/mq/...
hm-dianping-service/src/main/java/com/hmdp/mq/seckill/...
```

包名仍然是 `com.hmdp`，不要改成 `org.javaup`。

### 7.10.4 改造步骤 0：前置条件

在动代码之前确认：

- [ ] JDK17 + Boot 3.5.x 已经能启动原项目（阶段 1 完成）。
- [ ] Kafka 已启动，`bootstrap-servers` 可访问。
- [ ] topic 已创建（或允许本地自动创建）。
- [ ] Redis/MySQL 正常。
- [ ] 旧 `stream.orders` 的消费线程能停掉。
- [ ] 有一套回滚方案（git 分支/旧包）。

### 7.10.5 改造步骤 1：加依赖

你的文件：`D:\java-project\xaingmu\hm-dianping\pom.xml`

现在：没有 Kafka 依赖。

改成：

```xml
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

Boot 3.5 的 parent 会管理版本，不需要写 `<version>`。

为什么：`KafkaTemplate`、`@KafkaListener`、`DefaultErrorHandler` 都在 `spring-kafka` 里。

参考 plus：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\pom.xml` 第 121-122 行。

验证：

```bash
mvn -q dependency:tree -Dincludes=org.springframework.kafka:spring-kafka
```

能看到 `spring-kafka:3.x`。

### 7.10.6 改造步骤 2：加配置

你的文件：`D:\java-project\xaingmu\hm-dianping\src\main\resources\application.yaml`

现在：只有 MySQL/Redis。

改成：

```yaml
spring:
  kafka:
    bootstrap-servers: 192.168.100.101:9092
    producer:
      acks: all
      retries: 5
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
        max.block.ms: 3000
        delivery.timeout.ms: 10000
        request.timeout.ms: 3000
    consumer:
      group-id: create_voucher_order
      enable-auto-commit: false
      auto-offset-reset: latest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      properties:
        max.poll.interval.ms: 300000
        session.timeout.ms: 45000
        heartbeat.interval.ms: 3000
    listener:
      ack-mode: manual_immediate
      concurrency: 3
      missing-topics-fatal: true
```

为什么：

- `acks=all` + 幂等：生产端可靠；
- `max.block.ms=3000`：broker 挂了不要让接口卡 60 秒；
- `manual_immediate`：业务成功才提交；
- `concurrency=3`：与 3 个 partition 匹配；
- `missing-topics-fatal=true`：topic 没建就启动失败，别静默不消费。

参考 plus：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\resources\application.yml` 第 28-51 行。
plus 没有 `max.block.ms`/`concurrency`/`missing-topics-fatal`，这是本章建议的补强。

验证：启动应用，日志里能看到 `KafkaMessageListenerContainer` 启动；
`kafka-consumer-groups.sh --describe --group create_voucher_order` 能看到成员。

### 7.10.7 改造步骤 3：搬 MQ 基类

你的文件：新增 `com.hmdp.mq.MessageExtend`、`AbstractProducerHandler`、`AbstractConsumerHandler`

现在：没有。

改成：参考 plus 的三个类，包名改成 `com.hmdp.mq`：

- `MessageExtend<T>`：`messageBody/key/headers/uuid/producerTime`；
- `AbstractProducerHandler<M extends MessageExtend<?>>`：`sendMqMessage/sendRecord/sendPayload/sendAndWait/sendToDlq`；
- `AbstractConsumerHandler<T>`：`consumeRaw/consume/beforeConsume/doConsume/afterConsumeSuccess/afterConsumeFailure/convert`。

为什么：把“消息信封、发送、反序列化、钩子”抽出来，业务消费者只写 `doConsume`。

参考 plus：

```text
D:\java-project\xaingmu\hmdp-plus\hmdp-mq-framework\hmdp-mq-common-framework\src\main\java\org\javaup\message\MessageExtend.java
D:\java-project\xaingmu\hmdp-plus\hmdp-mq-framework\hmdp-mq-producer-framework\src\main\java\org\javaup\AbstractProducerHandler.java
D:\java-project\xaingmu\hmdp-plus\hmdp-mq-framework\hmdp-mq-consumer-framework\src\main\java\org\javaup\consumer\AbstractConsumerHandler.java
```

验证：编译通过；写一个单元测试，`MessageExtend.of(body)` 的 `uuid`/`producerTime` 非空。

### 7.10.8 改造步骤 4：定义业务消息

你的文件：新增 `com.hmdp.mq.seckill.SeckillVoucherMessage`

现在：`VoucherOrder` 实体直接当消息。

改成：

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class SeckillVoucherMessage {
    private Long userId;
    private Long voucherId;
    private Long orderId;
    private Long traceId;
    private Integer beforeQty;
    private Integer changeQty;
    private Integer afterQty;
    private Boolean autoIssue;
    private Integer schemaVersion = 1;
}
```

为什么：

- 消息体只放消费端需要的字段；
- 带 `before/change/after` 用于回滚；
- 带 `traceId` 串链路；
- 带 `schemaVersion` 做兼容。

> 加了 `schemaVersion` 后，`@AllArgsConstructor` 的参数会变；
> 如果你从 plus 直接复制 `new SeckillVoucherMessage(8个参数)` 会编译失败。
> 建议用 setter/Builder 构造，或者把 `schemaVersion` 放到 `MessageExtend.headers` 里。

参考 plus：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\java\org\javaup\kafka\message\SeckillVoucherMessage.java`。

验证：JSON 序列化/反序列化 round-trip 测试。

### 7.10.9 改造步骤 5：改 Lua，去掉 XADD

你的文件：`D:\java-project\xaingmu\hm-dianping\src\main\resources\seckill.lua`

现在：

```lua
-- 扣库存、SADD、XADD、return 0
redis.call('xadd', 'stream.orders', '*', 'userId', userId, 'voucherId', voucherId, 'id', orderId)
return 0
```

改成：

```lua
local stockKey = KEYS[1]
local orderKey = KEYS[2]
local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]
local traceId = ARGV[4]

local stock = redis.call('get', stockKey)
if not stock then
    return cjson.encode({ code = 1 })
end

local beforeQty = tonumber(stock)
if beforeQty <= 0 then
    return cjson.encode({ code = 1 })
end

if redis.call('sismember', orderKey, userId) == 1 then
    return cjson.encode({ code = 2 })
end

local afterQty = beforeQty - 1
redis.call('decr', stockKey)
redis.call('sadd', orderKey, userId)

-- 可选：写 trace log，便于对账
-- redis.call('hset', traceKey, traceId, cjson.encode({...}))

return cjson.encode({
    code = 0,
    beforeQty = beforeQty,
    changeQty = 1,
    afterQty = afterQty
})
```

Java 侧：

```java
private static final DefaultRedisScript<String> SECKILL_SCRIPT;

static {
    SECKILL_SCRIPT = new DefaultRedisScript<>();
    SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
    SECKILL_SCRIPT.setResultType(String.class);
}
```

为什么：

- `XADD` 在 Lua 里意味着“发消息”和“扣库存”原子；
- 改成 Kafka 后，发送在 Java 里，Lua 不能再写 Stream；
- 返回 JSON 是为了拿到 `before/change/after`，回滚时不用再查。

> **迁移必看**：plus 的回滚 Lua 是“删除 stock key”，靠 `doSeckillVoucherV2` 开头的
> `loadVoucherStock(voucherId)` 在 key 不存在时从 MySQL 重新加载。
> 你的 `seckillVoucher()` 现在没有这个加载逻辑；如果直接照抄“删除 key”的回滚，
> 下一次 Lua 会看到 stock key 不存在，直接返回“库存不足”，库存再也回不来。
> 迁移时二选一：
> 1）补一个 `loadVoucherStock`（缓存未命中就从 DB 读库存并 `SET`）；
> 2）把回滚改成带条件的 `INCRBY`，不要 `DEL`。
> 这是从 plus 抄代码最容易踩的坑之一。

参考 plus：`D:\java-project\xaingmu\hmdp-plus\hmdp-core-service\src\main\resources\lua\seckillVoucher.lua`
（它没有 `XADD`，返回 JSON 字符串 `{"code":0,"beforeQty":...}`）。

验证：

```bash
redis-cli --eval seckill.lua seckill:stock:10 seckill:order:10 , 10 1001 123 456
```

返回 `{"code":0,"beforeQty":...}`；再执行一次返回 `{"code":2}`。

### 7.10.10 改造步骤 6：改生产端 Service

你的文件：`D:\java-project\xaingmu\hm-dianping\src\main\java\com\hmdp\service\impl\VoucherOrderServiceImpl.java`

现在：

```java
@PostConstruct
private void init() {
    seckill_order_executorservice.submit(new VoucherOrderHandler());
}
// ...
Long result = redis.execute(SECKILL_SCRIP, Collections.emptyList(),
        voucherId.toString(), userId.toString(), String.valueOf(orderId));
if (value != 0) return Result.fail(...);
return Result.ok();
```

改成（核心片段）：

```java
@Resource
private SeckillVoucherProducer seckillVoucherProducer;

@Override
public Result seckillVoucher(Long voucherId) {
    Long userId = UserHolder.getUser().getId();
    long orderId = redisIdWorker.nextId("order");
    long traceId = redisIdWorker.nextId("trace");

    String resultJson = redis.execute(
            SECKILL_SCRIPT,
            List.of("seckill:stock:" + voucherId, "seckill:order:" + voucherId),
            voucherId.toString(),
            userId.toString(),
            String.valueOf(orderId),
            String.valueOf(traceId)
    );

    SeckillLuaResult lua = JSON.parseObject(resultJson, SeckillLuaResult.class);
    if (lua.getCode() != 0) {
        return Result.fail(lua.getCode() == 1 ? "库存不足" : "不能重复下单");
    }

    SeckillVoucherMessage body = new SeckillVoucherMessage();
    body.setUserId(userId);
    body.setVoucherId(voucherId);
    body.setOrderId(orderId);
    body.setTraceId(traceId);
    body.setBeforeQty(lua.getBeforeQty());
    body.setChangeQty(lua.getChangeQty());
    body.setAfterQty(lua.getAfterQty());
    body.setAutoIssue(false);

    // 如果改了 prefix.distinction.name，这里要同步；
    // 建议用 @Value("${prefix.distinction.name:hmdp}") 注入前缀
    String topic = "hmdp-seckill_voucher_topic";
    seckillVoucherProducer.sendPayload(
            topic,
            String.valueOf(userId),
            body,
            Map.of("eventType", "SECKILL_ORDER_CREATE", "schemaVersion", "1"));

    return Result.ok(orderId);
}
```

`SeckillLuaResult` 是一个简单 DTO：

```java
@Data
public class SeckillLuaResult {
    private Integer code;
    private Integer beforeQty;
    private Integer changeQty;
    private Integer afterQty;
}
```

> 代码里的 `JSON` 是 fastjson（plus 的依赖）；如果你用 Jackson，
> 换成 `ObjectMapper.readValue(resultJson, SeckillLuaResult.class)`，逻辑一样。

同时删除：

- `@PostConstruct init()`；
- `seckill_order_executorservice`；
- `VoucherOrderHandler`；
- `handlerPendingList()`；
- `proxy` 字段；
- `handleVoucherOrder()`（如果不再使用）。

为什么：

- 旧消费者线程会和 Kafka 消费者重复消费；
- `XREADGROUP`/`XACK` 不再需要；
- `proxy` 是为了旧的事务自调用；新消费者通过 Spring 注入的 Service 代理调用，不需要。

参考 plus：`VoucherOrderServiceImpl.doSeckillVoucherV2` 第 340-386 行。

验证：

- 启动后没有 `VoucherOrderHandler` 线程；
- 调秒杀接口，Kafka topic 有消息；
- `kafka-console-consumer.sh` 能看到 JSON。

### 7.10.11 改造步骤 7：改订单落库方法

你的文件：`VoucherOrderServiceImpl.java`

现在：

```java
@Transactional
public void createVoucherOrder(VoucherOrder voucherOrder) {
    int count = query().eq("user_id", userId)
            .eq("voucher_id", voucherOrder.getVoucherId()).count();
    if (count > 0) return;
    boolean success = seckillVoucherService.update()
            .setSql("stock = stock - 1")
            .eq("voucher_id", voucherOrder.getVoucherId())
            .gt("stock", 0).update();
    if (!success) return;
    save(voucherOrder);
}
```

改成：

```java
@Transactional(rollbackFor = Exception.class)
public boolean createVoucherOrderV2(MessageExtend<SeckillVoucherMessage> message) {
    SeckillVoucherMessage body = message.getMessageBody();

    // 1. 幂等：订单已存在，视为成功（不要抛异常，除非你要走 DLQ）
    VoucherOrder existing = lambdaQuery()
            .eq(VoucherOrder::getId, body.getOrderId())
            .one();
    if (existing != null) {
        return true;
    }

    // 2. 业务查重：一人一单
    // 注意：status=1 的含义按你项目的订单状态定义调整
    Long count = lambdaQuery()
            .eq(VoucherOrder::getUserId, body.getUserId())
            .eq(VoucherOrder::getVoucherId, body.getVoucherId())
            .eq(VoucherOrder::getStatus, 1)
            .count();
    if (count > 0) {
        return true; // 已下过单，幂等返回
    }

    // 3. DB 扣库存（条件更新，防超卖）
    boolean success = seckillVoucherService.update()
            .setSql("stock = stock - 1")
            .eq("voucher_id", body.getVoucherId())
            .gt("stock", 0)
            .update();
    if (!success) {
        throw new HmdpFrameException("库存不足");
    }

    // 4. 建单
    VoucherOrder order = new VoucherOrder();
    order.setId(body.getOrderId());
    order.setUserId(body.getUserId());
    order.setVoucherId(body.getVoucherId());
    order.setStatus(1);
    order.setCreateTime(LocalDateTime.now());
    save(order);

    // 5. 对账日志（建议）
    // reconcileLogService.save(...);

    return true;
}
```

接口：

```java
public interface IVoucherOrderService extends IService<VoucherOrder> {
    Result seckillVoucher(Long voucherId);
    boolean createVoucherOrderV2(MessageExtend<SeckillVoucherMessage> message);
}
```

为什么：

- 用 `orderId` 做第一层幂等；
- 用 `(userId, voucherId, status)` 做业务查重；
- DB 条件扣减防超卖；
- 返回 `true` 表示“已处理”，消费者可以 ACK；
- 抛异常表示“需要重试/进 DLQ”。

参考 plus：`VoucherOrderServiceImpl.createVoucherOrderV2` 第 470-520 行。

验证：

- 同一条消息重复投递两次，DB 只有一条订单；
- 不同 `orderId`、同一用户同一券，第二次被查重拦住；
- 库存为 0 时抛异常，消息进重试/DLQ。

### 7.10.12 改造步骤 8：写消费者

你的文件：新增 `com.hmdp.mq.seckill.SeckillVoucherConsumer`

现在：没有。

改成：

```java
@Slf4j
@Component
public class SeckillVoucherConsumer extends AbstractConsumerHandler<SeckillVoucherMessage> {

    @Resource
    private IVoucherOrderService voucherOrderService;

    public SeckillVoucherConsumer() {
        super(SeckillVoucherMessage.class);
    }

    @KafkaListener(
            topics = "${prefix.distinction.name:hmdp}-seckill_voucher_topic",
            groupId = "create_voucher_order"
    )
    public void onMessage(String value,
                          @Headers Map<String, Object> headers,
                          @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                          Acknowledgment ack) {
        consumeRaw(value, key, headers);
        if (ack != null) {
            ack.acknowledge();
        }
    }

    @Override
    protected Boolean beforeConsume(MessageExtend<SeckillVoucherMessage> message) {
        if (message.getMessageBody() == null
                || message.getMessageBody().getOrderId() == null) {
            throw new IllegalArgumentException("invalid seckill message");
        }
        long delay = message.getProducerTime() == null
                ? 0L
                : System.currentTimeMillis() - message.getProducerTime().getTime();
        if (delay > 10_000L) {
            log.warn("drop delayed message, orderId={}, delay={}ms",
                    message.getMessageBody().getOrderId(), delay);
            return false; // 外层仍会 ACK
        }
        return true;
    }

    @Override
    protected void doConsume(MessageExtend<SeckillVoucherMessage> message) {
        voucherOrderService.createVoucherOrderV2(message);
    }
}
```

为什么：

- 手动 ACK：`createVoucherOrderV2` 成功返回后才提交；
- `beforeConsume` 做基础校验和延迟丢弃；
- `doConsume` 只做业务，不处理 Kafka 细节。

参考 plus：`SeckillVoucherConsumer` 第 121-171 行。

验证：

- 发一条消息，日志有 `kafka message consume success`；
- DB 有订单；
- `kafka-consumer-groups.sh --describe` 的 `CURRENT-OFFSET` 前进。

### 7.10.13 改造步骤 9：错误处理与 DLQ

你的文件：新增 `com.hmdp.config.KafkaErrorHandlerConfig`

现在：没有。

改成：使用 7.7.3 的 `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` 配置。

为什么：

- 消费失败不能无限重试；
- 毒消息要隔离；
- 人工要能重放。

参考 plus：

- 生产端 DLQ：`SeckillVoucherInvalidationProducer`；
- DLQ 消费者：`SeckillVoucherInvalidationDlqConsumer`；
- plus 没有消费端 `DefaultErrorHandler`，需要你补。

验证：

- 故意抛异常，观察重试；
- 重试耗尽后，`.DLQ` topic 有消息；
- `tb_mq_dead_letter` 有记录。

### 7.10.14 改造步骤 10：建 topic

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=1209600000 \
  --config min.insync.replicas=1

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic.DLQ \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=2592000000
```

生产环境把 `replication-factor` 改成 3，`min.insync.replicas` 改成 2。

验证：

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic hmdp-seckill_voucher_topic
```

### 7.10.15 改造步骤 11：清理旧 Stream

切换完成后：

```bash
# 看旧 stream 还有多少消息
redis-cli XLEN stream.orders
redis-cli XPENDING stream.orders g1

# 确认没有积压后，删除 group（保留 stream 以便回滚）
redis-cli XGROUP DESTROY stream.orders g1

# 确认不再需要后，删除 stream
redis-cli DEL stream.orders
```

不要一上线就删：

- 先停旧消费者；
- 确认 PEL 为空；
- 保留至少一个发布周期，便于回滚；
- 删除前备份/记录。

### 7.10.16 切换方案

#### 方案 A：停机切换（推荐）

```text
1. 停旧应用（不再 XREADGROUP）
2. 确认 stream.orders PEL 为空
3. 部署新应用（生产发 Kafka，消费 Kafka）
4. 验证下单
5. 保留旧 stream 7 天
```

优点：不会双消费/双写。
缺点：有停机窗口。

#### 方案 B：灰度双写（复杂）

```text
新代码同时：
  - 发 Kafka
  - 或继续 XADD（旧消费者处理）
```

风险：

- 两条链路都建单 → 重复；
- 需要幂等；
- 需要开关控制；
- 不建议没有强幂等时使用。

#### 方案 C：桥接消费者

```text
旧 Stream → 桥接消费者 → Kafka
```

适合“旧生产者还在写 Stream，但消费者先迁到 Kafka”的过渡。
需要保证桥接消费者和旧消费者不重复。

### 7.10.17 回滚方案

如果 Kafka 链路出问题：

1. 停新应用；
2. 恢复旧应用（旧代码 + `stream.orders`）；
3. 处理切换期间 Kafka 里的消息：
   - 要么用一次性工具把它们转回 Stream；
   - 要么人工补单；
4. 对账 Redis/DB，修正库存和订单。

回滚前必须确认：

- 旧 stream 没被删；
- 旧 group 没被 destroy；
- Kafka 消息有 `orderId/traceId`，能补；
- 有对账脚本。

### 7.10.18 迁移检查清单

- [ ] `pom.xml` 有 `spring-kafka`。
- [ ] `application.yaml` 有 Kafka 配置。
- [ ] `MessageExtend`/生产者/消费者基类已就位。
- [ ] `SeckillVoucherMessage` 字段完整。
- [ ] `seckill.lua` 已去掉 `XADD`，返回数量。
- [ ] `VoucherOrderServiceImpl` 已删除旧消费线程。
- [ ] 生产端发送带 key/headers。
- [ ] 消费者手动 ACK。
- [ ] `createVoucherOrderV2` 幂等 + 条件扣减。
- [ ] `DefaultErrorHandler` + DLQ 配置。
- [ ] topic/DLQ 已创建。
- [ ] 旧 Stream 已清理/保留策略明确。
- [ ] 对账任务/告警已就位。
- [ ] 回滚方案演练过。

### 7.10.19 迁移最容易漏的七件事

1. **只删了 `XREADGROUP`，没删 `@PostConstruct`** → 旧线程还在跑，双消费。
2. **Lua 里还留着 `XADD`** → Stream 还在写，但没人消费，Redis 内存涨。
3. **生产端没设 key** → 顺序假设不成立，重复消息并发处理。
4. **消费者忘了 ACK** → 消息反复重投，日志刷屏。
5. **`createVoucherOrderV2` 还是“先查再插”且没唯一键** → 并发重复单。
6. **DLQ topic 没建** → recoverer 发送失败，消息可能丢。
7. **`auto-offset-reset=latest` + 新 group** → 上线前积压的消息被跳过。

---

## 7.11 运维命令与观测

> 以下命令以单节点 Docker Kafka 为例，容器名假设为 `kafka`。
> 生产环境把 `localhost:9092` 换成实际 broker，把 `docker compose exec kafka` 去掉。

### 7.11.1 topic

```bash
# 列出 topic
kafka-topics.sh --bootstrap-server localhost:9092 --list

# 查看 topic 详情（分区、副本、ISR、配置）
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic hmdp-seckill_voucher_topic

# 创建 topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=1209600000 \
  --config min.insync.replicas=1

# 增加分区（不能减少；会改变 key 映射）
kafka-topics.sh --bootstrap-server localhost:9092 \
  --alter --topic hmdp-seckill_voucher_topic --partitions 6

# 改配置
kafka-topics.sh --bootstrap-server localhost:9092 \
  --alter --topic hmdp-seckill_voucher_topic \
  --add-config retention.ms=2592000000

# 删除 topic（危险）
kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic hmdp-seckill_voucher_topic
```

查看 topic 配置：

```bash
kafka-configs.sh --bootstrap-server localhost:9092 \
  --describe --entity-type topics --entity-name hmdp-seckill_voucher_topic
```

### 7.11.2 生产/消费

```bash
# 控制台生产（无 key）
kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic

# 控制台生产（带 key）
kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic \
  --property parse.key=true \
  --property key.separator=:

# 控制台消费（从头、显示 key/header/时间）
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic \
  --from-beginning \
  --property print.key=true \
  --property print.headers=true \
  --property print.timestamp=true

# 消费指定分区
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic \
  --partition 0 --offset 0
```

### 7.11.3 消费组

```bash
# 列出消费组
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# 查看组详情：CURRENT-OFFSET / LOG-END-OFFSET / LAG / CONSUMER-ID
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group create_voucher_order

# 查看所有组的 lag（新版本支持 --all-groups）
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --all-groups

# 删除组（组必须无活跃成员）
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --delete --group create_voucher_order
```

输出重点看：

```text
GROUP                TOPIC                       PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
create_voucher_order hmdp-seckill_voucher_topic  0          100             120             20   consumer-1  /x    consumer-1
```

- `CONSUMER-ID` 为空：该分区没有消费者；
- `LAG` 持续增长：消费跟不上；
- `CURRENT-OFFSET` 不前进：消费卡住/一直失败。

### 7.11.4 重置 offset

```bash
# 先停掉所有消费者！否则会失败
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group create_voucher_order \
  --topic hmdp-seckill_voucher_topic \
  --reset-offsets --to-earliest --execute

# 重置到指定时间
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group create_voucher_order \
  --topic hmdp-seckill_voucher_topic \
  --reset-offsets --to-datetime 2026-12-01T00:00:00.000 \
  --execute

# 重置到指定 offset
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group create_voucher_order \
  --topic hmdp-seckill_voucher_topic \
  --reset-offsets --to-offset 100 \
  --execute
```

重置后必然重复消费，消费端必须幂等。

### 7.11.5 查看 offset / 日志段 / 磁盘

```bash
# 查看每个分区的最早/最新 offset
kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic \
  --time -1

# 查看日志目录占用
kafka-log-dirs.sh --bootstrap-server localhost:9092 \
  --describe --topic-list hmdp-seckill_voucher_topic

# 查看 segment 文件
kafka-dump-log.sh --files /var/lib/kafka/data/hmdp-seckill_voucher_topic-0/00000000000000000000.log \
  --print-data-log
```

### 7.11.6 Docker 环境

```bash
# 启动/停止
docker compose up -d kafka
docker compose stop kafka
docker compose start kafka

# 进容器执行命令
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# 看日志
docker compose logs -f kafka
```

### 7.11.7 指标

#### Producer

| 指标 | 含义 |
|---|---|
| `record-send-rate` | 每秒发送消息数 |
| `record-error-rate` | 每秒发送失败数 |
| `request-latency-avg` | 请求 broker 平均延迟 |
| `record-queue-time-avg` | 消息在缓冲区等待时间 |
| `batch-size-avg` | 平均批量大小 |
| `buffer-available-bytes` | 剩余缓冲区 |
| `record-retry-rate` | 重试率 |

#### Consumer

| 指标 | 含义 |
|---|---|
| `records-lag-max` | 分区最大 lag |
| `records-consumed-rate` | 每秒消费数 |
| `fetch-latency-avg` | 拉取延迟 |
| `commit-latency-avg` | 提交 offset 延迟 |
| `rebalance-latency-avg` | rebalance 耗时 |
| `last-poll-seconds-ago` | 距上次 poll 时间 |
| `poll-idle-ratio` | poll 空闲比例 |

#### 业务指标

```text
seckill_order_send_success_total
seckill_order_send_failure_total
seckill_order_consume_success_total
seckill_order_consume_failure_total
seckill_order_dlq_total
seckill_order_replay_total
seckill_order_duplicate_total
seckill_order_rollback_total
seckill_order_rollback_failure_total
seckill_order_end_to_end_latency_ms
```

### 7.11.8 日志与链路

建议每条消息的日志都带：

```text
topic
partition
offset
uuid
key
orderId
userId
voucherId
traceId
```

消费端可以在 `beforeConsume` 里设置 MDC：

```java
MDC.put("uuid", message.getUuid());
MDC.put("orderId", String.valueOf(message.getMessageBody().getOrderId()));
MDC.put("traceId", String.valueOf(message.getMessageBody().getTraceId()));
try {
    doConsume(message);
} finally {
    MDC.clear();
}
```

这样日志平台可以直接按 `traceId` 串起：

```text
HTTP 请求 → Lua → Kafka 发送 → Kafka 消费 → DB 事务 → 对账
```

### 7.11.9 告警规则

| 告警 | 条件 | 级别 |
|---|---|---|
| 消费 lag 高 | `lag > 1000` 持续 5 分钟 | P1 |
| lag 持续增长 | 10 分钟增长率 > 0 | P1 |
| 消费者掉线 | `CONSUMER-ID` 为空/实例数 0 | P1 |
| 发送失败率 | `record-error-rate > 0` 持续 1 分钟 | P1 |
| DLQ 增长 | 5 分钟新增 > 0 | P2 |
| 回滚失败 | `rollback_failure_total > 0` | P1 |
| 端到端延迟 | P99 > 10 秒 | P2 |
| 磁盘 | broker 磁盘 > 80% | P1 |
| Rebalance | 5 分钟 > 3 次 | P2 |

### 7.11.10 常见故障 Runbook

#### lag 高

```text
1. describe group，确认是哪个 partition
2. 看应用日志：是否有 rebalance/重复/超时
3. 看 DB：慢查询、连接池、锁等待
4. 看消费者实例数：是否小于 partition 数
5. 临时扩容消费者（≤ partition 数）
6. 如果是毒消息：定位 offset，修代码/进 DLQ
7. 如果是流量突增：限流/扩容/批处理
```

#### DLQ 增长

```text
1. 看 tb_mq_dead_letter 的 exception_class 分布
2. 看是否集中在某个 topic/partition/时间段
3. 修复根因（代码/数据/下游）
4. 小批量重放，验证
5. 观察主 topic lag/错误率
6. 记录处理结果
```

#### Broker 挂

```text
1. 看 broker 日志/磁盘/网络
2. 确认 ISR 是否只剩 leader
3. 如果 acks=all + min.insync=2，写入会失败（保护数据）
4. 恢复 broker，等 ISR 追上
5. 检查生产端回调失败/回滚
6. 对账 Redis/DB
```

#### Rebalance 风暴

```text
1. 看 max.poll.interval 是否超时
2. 看单条处理时间/重试退避
3. 看实例是否频繁重启/OOM
4. 调小 max.poll.records
5. 用 cooperative sticky / group.instance.id
6. 避免在 listener 里做长阻塞
```

---

## 7.12 六个实验

> 实验只在本地/测试环境做。生产环境不要随便 stop broker、reset offset、删 topic。
> 每个实验都记录：topic、partition、offset、group、lag、DB 行数、Redis 库存、对账日志。

### 7.12.1 实验 0：环境准备

```bash
# 确认 Kafka 容器
docker compose ps

# 建 topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic \
  --partitions 3 --replication-factor 1

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic.DLQ \
  --partitions 3 --replication-factor 1

# 确认
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

准备一条“当前时间”的消息。Linux/macOS：

```bash
NOW=$(date +%s%3N)
echo $NOW
```

Windows PowerShell：

```powershell
[DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
```

### 7.12.2 实验 1：生产/消费跑通

**目标**：确认 Kafka 能收、应用能消费、DB 能落单。

步骤：

1. 启动应用；
2. 用控制台生产一条 `MessageExtend` JSON；
3. 看应用日志；
4. 查 DB 订单；
5. 查 consumer group offset。

消息示例（`producerTime` 必须是当前毫秒，否则会被 `beforeConsume` 当延迟消息丢掉）：

```bash
NOW=$(date +%s%3N)
cat <<EOF
{"messageBody":{"userId":1,"voucherId":10,"orderId":1001,"traceId":2001,"beforeQty":100,"changeQty":1,"afterQty":99,"autoIssue":false,"schemaVersion":1},"key":"1","headers":{},"uuid":"lab-1","producerTime":$NOW}
EOF
```

生产：

```bash
NOW=$(date +%s%3N)
cat <<EOF | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic
{"messageBody":{"userId":1,"voucherId":10,"orderId":1001,"traceId":2001,"beforeQty":100,"changeQty":1,"afterQty":99,"autoIssue":false,"schemaVersion":1},"key":"1","headers":{},"uuid":"lab-1","producerTime":$NOW}
EOF
```

Windows PowerShell 可用：

```powershell
$now = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$json = '{"messageBody":{"userId":1,"voucherId":10,"orderId":1001,"traceId":2001,"beforeQty":100,"changeQty":1,"afterQty":99,"autoIssue":false,"schemaVersion":1},"key":"1","headers":{},"uuid":"lab-1","producerTime":' + $now + '}'
$json | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic hmdp-seckill_voucher_topic
```

预期：

- 应用日志出现 `kafka message before consume success, uuid=lab-1`；
- `doConsume` 执行，DB `tb_voucher_order` 多一条 `id=1001`；
- `kafka-consumer-groups.sh --describe --group create_voucher_order` 的 `CURRENT-OFFSET` 前进；
- 如果没有订单，先看 `beforeConsume` 是否因延迟丢弃。

记录：

```text
topic=hmdp-seckill_voucher_topic
partition=?
offset=?
group=create_voucher_order
lag=?
DB rows=1
Redis stock=?
```

清理：

```sql
DELETE FROM tb_voucher_order WHERE id = 1001;
```

### 7.12.3 实验 2：手动 ACK

**目标**：验证“业务成功才提交 offset；失败不提交”。

步骤：

1. 在 `SeckillVoucherConsumer.doConsume` 临时加一个失败开关：

```java
private static final AtomicBoolean FAIL_ONCE = new AtomicBoolean(true);

@Override
protected void doConsume(MessageExtend<SeckillVoucherMessage> message) {
    if (FAIL_ONCE.compareAndSet(true, false)) {
        throw new RuntimeException("lab: fail once");
    }
    voucherOrderService.createVoucherOrderV2(message);
}
```

2. 发一条新消息（新 `uuid/orderId`）；
3. 观察日志：第一次失败，`DefaultErrorHandler` 重试；
4. 在重试期间执行 `--describe`，看 `CURRENT-OFFSET` 是否不动；
5. 重试成功后，再看 offset 是否前进；
6. 查 DB 是否只有一条订单。

预期：

```text
第 1 次：抛异常 → 不 ACK → offset 不前进
第 2 次：成功 → ACK → offset 前进
DB：1 条订单
```

如果 offset 在失败时就前进了：

- 检查 `ack-mode` 是否是 `manual_immediate`；
- 检查是否在 `finally` 里 ACK；
- 检查是否开了 `enable-auto-commit`。

清理：删掉失败开关，重启应用。

### 7.12.4 实验 3：幂等

**目标**：同一条消息重复投递，只产生一条订单。

步骤：

1. 发一条 `uuid=lab-3, orderId=3001` 的消息；
2. 再发一条完全相同的消息（同 uuid/orderId）；
3. 再发一条 `uuid=lab-3-b, orderId=3002`，但 `userId/voucherId` 相同；
4. 查 DB。

预期：

- 第 1 条：建单；
- 第 2 条：`orderId` 已存在 / 去重表拦住 / 业务查重拦住，DB 仍 1 条；
- 第 3 条：同用户同券，业务查重/唯一索引拦住，DB 仍 1 条（或被拒绝）。

如果第 3 条建了第二单：

- 没有 `(user_id, voucher_id)` 唯一索引；
- 查重是“先查再插”，并发下有窗口；
- `@RepeatExecuteLimit` 默认 `durationTime=0`，不拦顺序重复。

记录：

```text
第 1 条 offset=?
第 2 条 offset=?
第 3 条 offset=?
DB count=1
```

### 7.12.5 实验 4：DLQ

**目标**：验证重试耗尽后进 DLQ，并能人工重放。

步骤：

1. 配好 `DefaultErrorHandler`（7.7.3）；
2. 让消费者对某个 `orderId` 抛不可重试异常：

```java
if (message.getMessageBody().getOrderId() == 4001L) {
    throw new IllegalArgumentException("lab: bad order");
}
```

3. 发一条 `orderId=4001` 的消息；
4. 观察重试日志；
5. 查 `.DLQ` topic；
6. 查 `tb_mq_dead_letter`；
7. 修复代码/数据；
8. 调用重放接口/脚本；
9. 确认订单创建、DLQ 状态变 `REPLAYED`。

消费 DLQ：

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic.DLQ \
  --from-beginning \
  --property print.headers=true \
  --property print.key=true
```

预期：

- 主 topic 的 offset 在重试耗尽后前进（`commitRecovered=true`）；
- DLQ 有消息，headers 含 `kafka_dlt-original-topic` 等；
- `tb_mq_dead_letter` 有一条 `status=0`；
- 重放后 `status=2`，订单存在。

常见问题：

- DLQ 消息是带引号的字符串 → 序列化器不匹配（7.7.4）；
- DLQ 没有消息，主 topic offset 也不前进 → recoverer 发送失败/权限问题；
- DLQ 消费者一直重投 → `ack` 没调/落库失败。

### 7.12.6 实验 5：Broker 挂

**目标**：观察 broker 不可用时生产端的行为，理解 `max.block.ms` 和回滚。

步骤：

1. 确认 `max.block.ms=3000`；
2. 停 Kafka：

```bash
docker compose stop kafka
```

3. 调秒杀接口，记录响应时间；
4. 看应用日志：发送失败、回滚；
5. 查 DB：没有订单；
6. 查 Redis：库存/已购集合是否回滚；
7. 恢复 Kafka：

```bash
docker compose start kafka
```

8. 再调一次秒杀，确认恢复。

预期：

- **metadata 不可用**时，接口在约 3 秒内失败（`max.block.ms`）；
- **metadata 还在缓存**时，`send()` 可能立即返回，失败通过 `CompletableFuture` 回调体现；
- 日志有 `kafka message send failed` / `TimeoutException`；
- `afterSendFailure` 回滚 Redis；
- DB 没有订单；
- 恢复后发送正常。

两种路径都要观察：`send()` 同步阻塞和回调异步失败不是一回事。

对比实验：

```yaml
# 临时改成 60000
max.block.ms: 60000
```

再停 Kafka 调接口，观察接口卡 60 秒。这就是为什么生产要调小。

注意：

- plus 的接口在发送失败时仍可能返回 `Result.ok(orderId)`（因为异步 future 没被检查）；
- 如果你要“发送失败就返回错误”，需要 `sendAndWait` 或检查 future；
- 但同步等待会拉高延迟，建议用“回滚 + 对账 + 前端查询订单状态”兜底。

清理：

- 恢复 `max.block.ms=3000`；
- 确认 Redis/DB 一致；
- 删除测试订单。

### 7.12.7 实验 6：延迟消息

#### 6A：Kafka 延迟丢弃

**目标**：验证 `beforeConsume` 的 10 秒延迟检查。

步骤：

1. 发一条 `producerTime` 为 20 秒前的消息；
2. 观察日志：`drop delayed message`；
3. 查 DB：没有订单；
4. 查 Redis：库存/已购回滚；
5. 查对账日志：`BusinessType.TIMEOUT`。

预期：

- `beforeConsume` 返回 false；
- `onMessage` 仍然 ACK；
- 消息不会重投；
- 对账日志多一条。

#### 6B：Redisson 延迟队列

**目标**：验证 `RDelayedQueue` 的到期投递。

步骤：

1. 调用：

```java
delayQueueContext.sendMessage(
        "hmdp-h_delay_voucher_reminder",
        JSON.toJSONString(new DelayedVoucherReminderMessage(10L, LocalDateTime.now().plusSeconds(30))),
        5, TimeUnit.SECONDS);
```

2. 观察 5 秒后 `ConsumerDelayedVoucherReminder.execute` 被调用；
3. 在 5 秒内重启应用，确认消息仍然会到期（Redis 持久化）；
4. 观察 `setIfAbsent` 去重：同一券/用户重复调度只提醒一次。

预期：

- 5 秒后消费；
- 重启后仍能消费（前提：Redis 数据在）；
- 重复调度被去重。

注意：

- `DelayConsumerQueue` 没有 ACK；`take()` 后进程崩溃会丢；
- 这个实验证明的是“能延迟”，不是“可靠延迟”。

#### 6C：DB 定时扫描

**目标**：验证订单超时关闭。

步骤：

1. 建一条 `tb_order_timeout_task`，`execute_time = NOW() - 1 MINUTE`；
2. 启动扫描任务；
3. 观察订单状态从 `NORMAL` 变 `CANCEL`；
4. 重复执行，确认幂等（不会重复关闭/重复回滚）。

预期：

- 扫描到任务；
- `UPDATE ... WHERE status=NORMAL` 影响 1 行；
- 第二次执行影响 0 行；
- Redis 库存按取消逻辑恢复（如果实现了）。

### 7.12.8 实验记录模板

```text
实验：
时间：
环境：
topic：
partition：
offset：
group：
lag：
DB 订单数：
Redis 库存：
对账日志：
观察到的现象：
是否符合预期：
问题/下一步：
```

---

## 7.13 上线检查清单

### 7.13.1 配置

- [ ] `bootstrap-servers` 在生产网络可达。
- [ ] `acks=all`。
- [ ] `enable.idempotence=true`。
- [ ] `max.in.flight.requests.per.connection ≤ 5`。
- [ ] `max.block.ms` 不是默认 60 秒。
- [ ] `delivery.timeout.ms` 合理。
- [ ] `enable-auto-commit=false`。
- [ ] `ack-mode=manual_immediate`。
- [ ] `auto-offset-reset` 经过确认。
- [ ] 序列化器/反序列化器配套。
- [ ] `concurrency ≤ partition 数`。
- [ ] `max.poll.interval.ms` > 处理时间 + 重试总时间。
- [ ] `missing-topics-fatal=true`。

### 7.13.2 topic

- [ ] 主 topic 已创建。
- [ ] DLQ topic 已创建。
- [ ] partition 数 ≥ 消费并发。
- [ ] `replication.factor=3`（生产）。
- [ ] `min.insync.replicas=2`（生产）。
- [ ] `retention.ms` ≥ 最大停机窗口。
- [ ] `unclean.leader.election.enable=false`。
- [ ] 自动创建 topic 已关闭（生产）。

### 7.13.3 生产端

- [ ] 发送带 key。
- [ ] 发送带 `uuid/orderId/traceId`。
- [ ] 失败回调有回滚。
- [ ] 回滚幂等。
- [ ] 有对账/Outbox。
- [ ] 回调不阻塞 Sender 线程。
- [ ] 有发送成功率/失败率监控。

### 7.13.4 消费端

- [ ] 业务成功后才 ACK。
- [ ] 有消息去重。
- [ ] 有业务唯一键。
- [ ] 有状态机/版本号。
- [ ] `createVoucherOrderV2` 事务边界正确。
- [ ] 失败补偿只在终态执行。
- [ ] 有 lag 监控/告警。
- [ ] 有毒消息隔离。

### 7.13.5 DLQ

- [ ] DLQ topic 有消费者。
- [ ] DLQ 落库（停车场）。
- [ ] 有告警。
- [ ] 有人工重放工具。
- [ ] 重放幂等/限流/审计。
- [ ] DLQ retention 足够长。
- [ ] DLQ 序列化器正确。

### 7.13.6 延迟消息

- [ ] 提醒类用 Redisson，接受偶发丢失。
- [ ] 订单超时用 DB 扫描/延迟 topic。
- [ ] 到点重新校验状态。
- [ ] 延迟消费幂等。
- [ ] 有对账。

### 7.13.7 观测

- [ ] 生产/消费/失败/重试/DLQ 指标。
- [ ] lag 告警。
- [ ] 端到端延迟。
- [ ] 日志带 `uuid/orderId/traceId`。
- [ ] 有 runbook。
- [ ] 有演练记录。

### 7.13.8 回滚

- [ ] 旧 Stream 未删。
- [ ] 旧 group 未 destroy。
- [ ] 新 Kafka 消息可转回/补单。
- [ ] 对账脚本可用。
- [ ] 回滚演练过。

---

## 7.14 常见问题与自测

### 7.14.1 高频问题

**Q1：既然 Redis Stream 能用，为什么还要 Kafka？**

A：当需要多实例水平扩展、分区顺序、长期保留、成熟 lag/DLQ 监控、与外部系统共用事件流时，Kafka 更合适。
单机小流量下 Stream 足够，不要为了“技术栈好看”上 Kafka。

**Q2：Kafka 一定不丢消息吗？**

A：不是。生产、Broker、消费、ACK 每一段都可能丢。
`acks=all` + RF=3 + `min.insync.replicas=2` + 手动 ACK + 对账，才是完整方案。

**Q3：Kafka 一定不重复吗？**

A：默认 at-least-once，重复是常态。
`enable.idempotence` 只解决生产端单会话单分区重复，不解决消费端重复。
消费端必须幂等。

**Q4：为什么消费者收不到消息？**

A：按顺序查：

1. topic 是否存在；
2. `bootstrap-servers` 是否可达；
3. `group-id` 是否变了；
4. `auto-offset-reset` 是否 `latest` 且没有 committed offset；
5. `CONSUMER-ID` 是否为空；
6. 是否被别的消费者组消费了（组不同互不影响）。

**Q5：为什么 offset 不前进？**

A：常见原因：

- 业务一直失败，没 ACK；
- `ack-mode` 不是 manual；
- 消费者被踢出组/一直 rebalance；
- `max.poll.interval.ms` 超时；
- 毒消息反复重试。

**Q6：为什么 lag 一直涨？**

A：消费速度 < 生产速度。看：

- 消费者实例数/并发；
- DB/Redis 延迟；
- 单条处理时间；
- 是否有毒消息；
- 分区数是否够。

**Q7：为什么 rebalance 很频繁？**

A：常见原因：

- 单条处理超过 `max.poll.interval.ms`；
- 实例频繁重启/OOM；
- 心跳超时；
- 消费者加入/离开；
- 订阅变化。

**Q8：`auto-offset-reset=latest` 会丢消息吗？**

A：对新 group 会跳过启动前的消息；对已有 committed offset 的 group 不会。
上线/改 group-id 时要特别注意。

**Q9：`acks=all` 为什么还会丢？**

A：如果 `replication.factor=1`，ISR 只有 leader，leader 挂了就丢。
还要看 `min.insync.replicas` 和 `unclean.leader.election.enable`。

**Q10：`enable.idempotence=true` 就是 exactly-once 吗？**

A：不是。它只保证生产端单会话单分区不重复。
端到端 exactly-once 需要事务 + 消费端幂等/DB 唯一键，跨系统几乎做不到严格 exactly-once。

**Q11：Kafka 支持延迟消息吗？**

A：不支持。用 Redisson 延迟队列、延迟 topic + 调度服务、DB 扫描，或换 RocketMQ/Pulsar。

**Q12：为什么不能 `Thread.sleep` 等延迟？**

A：会阻塞分区，导致 `max.poll.interval.ms` 超时、rebalance、lag 飙升；重启后内存状态丢失。

**Q13：DLQ 应该自动重放吗？**

A：不应该。自动重放容易无限循环。应该落库、告警、人工确认后限流重放。

**Q14：DLQ 消息为什么变成带引号的字符串？**

A：序列化器不匹配。消费端是 `StringDeserializer`，DLQ 用 `JsonSerializer` 会把字符串再序列化。
给 DLQ 单独配 `StringSerializer` 的 `KafkaTemplate`。

**Q15：为什么 `afterConsumeFailure` 回滚后重试会出问题？**

A：重试期间 Redis 已经回滚，第二次成功建单会造成 Redis/DB 不一致。
补偿应该只在终态失败执行，且先查 DB 是否有订单。

**Q16：为什么生产端 `send()` 会卡 60 秒？**

A：等 metadata，受 `max.block.ms` 控制。broker 挂了就会卡到超时。
调小 `max.block.ms`，或把发送放到有界线程池。

**Q17：key 为 null 会怎样？**

A：sticky partitioner 会把消息粘到一个分区，可能导致倾斜，且没有业务顺序保证。
至少要选一个业务 key。

**Q18：分区越多越好吗？**

A：不是。分区多会增加 broker 文件句柄、leader 选举、rebalance 成本；而且增加分区会改变 key 映射。
按吞吐和并发需求定，通常 3-12 个起步。

**Q19：消费者数量越多越好吗？**

A：不是。超过 partition 数的消费者会空闲；还会增加 rebalance 成本。
消费者数 ≤ partition 数。

**Q20：Kafka 事务能保证 DB 和 Kafka 一致吗？**

A：不能。Kafka 事务只覆盖 Kafka。DB + Kafka 用 Outbox/Saga/对账；Redis + Kafka 用 Redis Outbox/对账。

### 7.14.2 自测题

1. 画出 `acks=0/1/all` 三种情况下，leader 挂掉时消息是否丢失。
2. 解释 `offset` 和 `lag` 的关系，给定 LEO=1000、committed=900，lag 是多少？
3. 一个 topic 3 个 partition，3 个消费者，每个消费者分几个 partition？6 个消费者呢？
4. 为什么 `max.poll.interval.ms` 超时会导致重复消费？
5. 写出消费者“业务成功才 ACK”的代码顺序。
6. 列出三种重复消费来源和对应的幂等手段。
7. `DefaultErrorHandler` 默认重试几次？怎么改成指数退避？
8. `DeadLetterPublishingRecoverer` 默认 DLQ 后缀是什么？怎么改成 `.DLQ`？
9. 为什么 DLQ 消费者不能自动重放回主 topic？
10. Kafka 没有延迟消息，列出三种替代方案及取舍。
11. `MessageExtend` 的 `uuid/key/headers/producerTime` 各有什么用？
12. 为什么 `sendPayload(topic, payload)` 不保证顺序？
13. 生产端 `afterSendFailure` 回滚 Redis 的参数为什么要反过来传？
14. `afterConsumeFailure` 在重试场景下有什么问题？怎么修？
15. 什么是 Outbox？为什么秒杀生产端不能直接套 DB Outbox？
16. `at-least-once`、`at-most-once`、`exactly-once` 的区别？
17. 为什么 `auto-offset-reset=latest` 对新 group 可能丢消息？
18. 怎么查看某个消费组的 lag？怎么定位是哪个 partition 卡住？
19. broker 挂了，生产端会发生什么？接口会怎样？
20. 设计一个“订单 15 分钟未支付关闭”的方案，要求不丢、可查、可重试。

### 7.14.3 术语表

| 术语 | 解释 |
|---|---|
| broker | Kafka 服务节点 |
| controller | 负责元数据/leader 选举的节点 |
| topic | 消息分类 |
| partition | topic 的分片，有序日志 |
| offset | 消息在 partition 内的位置 |
| consumer group | 一组共同消费的消费者 |
| rebalance | 分区重新分配 |
| replica | 分区副本 |
| leader/follower | 副本角色 |
| ISR | 与 leader 同步的副本集合 |
| HW | High Watermark，消费者可见位置 |
| LEO | Log End Offset，日志末尾 |
| retention | 消息保留策略 |
| lag | 未消费消息数 |
| DLQ | 死信队列 |
| Outbox | 本地消息表 |
| at-least-once | 至少一次，可能重复 |
| at-most-once | 至多一次，可能丢 |
| exactly-once | 精确一次，跨系统很难 |
| idempotence | 幂等 |
| claim check | 大消息转存，消息里放引用 |

### 7.14.4 本章结论

1. **Kafka 不是 Redis Stream 的“更高级版本”**，它是另一套权衡：分区、副本、消费组、运维复杂度。
2. **可靠性不是配置出来的，是设计出来的**：生产回滚/Outbox、消费幂等、DLQ、对账，缺一不可。
3. **plus 的代码是“能跑的参考”，不是“生产的终点”**：
   - 生产端没 key；
   - 消费端幂等只有半套；
   - `afterConsumeFailure` 和重试冲突；
   - DLQ 只审计不重放；
   - 延迟队列没有 ACK。
4. **迁移的关键不是“把 XADD 换成 send”**，而是：
   - Lua 去掉 XADD 后的原子性缺口；
   - 旧 Stream 的 PEL 清理；
   - 消费端幂等；
   - 对账/回滚；
   - 回滚方案。
5. **先跑通，再补可靠**：
   - 第一阶段：生产/消费/手动 ACK；
   - 第二阶段：幂等 + DLQ；
   - 第三阶段：Outbox/对账/延迟；
   - 不要一次性全上。

---

## 附：本章涉及的关键文件索引

### 你的项目

```text
D:\java-project\xaingmu\hm-dianping\
  pom.xml
  src\main\resources\application.yaml
  src\main\resources\seckill.lua
  src\main\java\com\hmdp\service\impl\VoucherOrderServiceImpl.java
  src\main\java\com\hmdp\service\IVoucherOrderService.java
  src\main\java\com\hmdp\controller\VoucherOrderController.java
  src\main\java\com\hmdp\utils\RedisIdWorker.java
  src\main\java\com\hmdp\config\RedissonConfig.java
```

### 参考 plus

```text
D:\java-project\xaingmu\hmdp-plus\
  hmdp-mq-framework\hmdp-mq-common-framework\src\main\java\org\javaup\message\MessageExtend.java
  hmdp-mq-framework\hmdp-mq-producer-framework\src\main\java\org\javaup\AbstractProducerHandler.java
  hmdp-mq-framework\hmdp-mq-consumer-framework\src\main\java\org\javaup\consumer\AbstractConsumerHandler.java
  hmdp-core-service\src\main\java\org\javaup\kafka\producer\SeckillVoucherProducer.java
  hmdp-core-service\src\main\java\org\javaup\kafka\producer\SeckillVoucherInvalidationProducer.java
  hmdp-core-service\src\main\java\org\javaup\kafka\consumer\SeckillVoucherConsumer.java
  hmdp-core-service\src\main\java\org\javaup\kafka\consumer\SeckillVoucherInvalidationConsumer.java
  hmdp-core-service\src\main\java\org\javaup\kafka\consumer\SeckillVoucherInvalidationDlqConsumer.java
  hmdp-core-service\src\main\java\org\javaup\kafka\message\SeckillVoucherMessage.java
  hmdp-core-service\src\main\java\org\javaup\kafka\redis\RedisVoucherData.java
  hmdp-core-service\src\main\java\org\javaup\service\impl\VoucherOrderServiceImpl.java
  hmdp-core-service\src\main\java\org\javaup\service\impl\SeckillVoucherServiceImpl.java
  hmdp-core-service\src\main\java\org\javaup\cache\SeckillVoucherCacheInvalidationPublisher.java
  hmdp-core-service\src\main\java\org\javaup\delay\consumer\ConsumerDelayedVoucherReminder.java
  hmdp-core-service\src\main\resources\application.yml
  hmdp-core-service\src\main\resources\lua\seckillVoucher.lua
  hmdp-core-service\src\main\resources\lua\seckillVoucherRollBack.lua
  hmdp-redisson-framework\hmdp-service-delay-queue-framework\src\main\java\org\javaup\...
```




