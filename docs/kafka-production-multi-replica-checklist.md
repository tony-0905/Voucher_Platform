# Kafka 生产多副本改造清单（hm-dianping）

> 更新时间：2026-12-19
> 现状是实验机单 broker / 单副本；本文是生产上线前的目标配置、操作步骤和验证清单。
> 实验机内存只有 4G，跑不动 3 broker，不在虚机上实际部署多副本。

## 0. 现状 vs 目标

| 项 | 实验机现状（实测） | 生产目标 |
|---|---|---|
| Broker 数 | 1（容器 `kafka`，apache/kafka:3.9.1） | ≥ 3，分布在不同机架/可用区（`broker.rack`） |
| topic | `hmdp-seckill-voucher`，3 分区 | 保持 3 分区（见 §6 别随意扩分区） |
| 副本因子 RF | **1** | **3** |
| ISR | 1 | 3（稳态），最少 2 可写 |
| `min.insync.replicas` | 默认 1 | **2** |
| `unclean.leader.election.enable` | 默认 true | **false**（宁可短暂不可写，也不要丢数据） |
| `acks` | all | all（已满足） |
| `enable.idempotence` | true | true（已满足） |
| `max.in.flight.requests.per.connection` | 5 | ≤ 5（已满足） |
| `retention.ms` | 1209600000（14 天） | 1209600000 或按业务；至少 ≥ 最长消费中断时间 |
| `auto.create.topics.enable` | true | false（topic 由运维预建） |
| 生产端可靠性 | 直发 Kafka + 失败回调回滚 Redis + 对账/DB 兜底 | 不变；多副本下仍可能重复，消费端幂等/唯一索引是最后防线 |

**为什么 `acks=all` + RF=1 仍会丢**：leader 只写自己本地盘就回 ack，生产者 future 成功即认为发送完成；此时这份消息全集群只有这一份，机器/磁盘坏就丢。
**目标语义**：RF=3 + `min.insync.replicas=2` + `acks=all`，任意 1 台 broker（含 leader）故障，已 ack 的消息至少在另外 2 台/新 ISR 中存活，不丢已确认消息。

## 1. 服务端前置

- [ ] 3 台独立宿主/VM，同一 Kafka 版本（建议与实验一致的 3.9.x），时钟 NTP 同步，磁盘用 XFS/ext4、独立数据盘，关 swap。
- [ ] 每台 broker 配好 `broker.id`、`listeners`、`advertised.listeners`（生产机真实可达地址，不能填 localhost）、`broker.rack`（如 `az-a/az-b/az-c`）。
- [ ] KRaft/ZooKeeper 元数据节点 ≥ 3 或 ZK 集群 ≥ 3；不要单点 controller。若沿用单个 KRaft 节点扩成 3 个 combined，需要按 `kafka-storage.sh` 官方步骤改集群配置并滚动重启。
- [ ] `server.properties` 关键项：
  ```properties
  broker.rack=az-a
  min.insync.replicas=2
  default.replication.factor=3
  offsets.topic.replication.factor=3
  offsets.topic.min.insync.replicas=2
  transaction.state.log.replication.factor=3
  transaction.state.log.min.isr=2
  unclean.leader.election.enable=false
  auto.create.topics.enable=false
  replica.lag.time.max.ms=10000        # ISR 判定，按网络情况调
  num.replica.fetchers=2
  replica.fetch.max.bytes=10485760
  ```
- [ ] 磁盘容量按 RF=3 估算（日志占 3 倍）；单条消息大小受 `message.max.bytes` 限制，本项目消息很小没问题。
- [ ] 防火墙放通：客户端 bootstrap 端口（9092/9094 按实际）、broker 间 `PLAINTEXT`/`SSL` 端口、controller 端口。

## 2. Topic 创建 / 现有单副本 topic 改造

### 新建集群
```bash
/opt/kafka/bin/kafka-topics.sh --bootstrap-server b1:9092,b2:9092,b3:9092 \
  --create --topic hmdp-seckill-voucher \
  --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=1209600000 \
  --config cleanup.policy=delete
```

### 单副本 cluster 原地扩副本（若复用旧集群）
顺序很重要：**先加副本到 ISR=3，再提高 min.insync，再关 unclean**，不要在 RF=1 时先把 `min.insync.replicas` 改成 2（会立刻不可写）。

- [ ] 将 2 台新 broker 加入同一 cluster（同 `cluster.id`/controller quorum；具体按部署方式 KRaft/ZK）。
- [ ] 生成 reassignment 计划，把 `hmdp-seckill-voucher` 每个分区的 replicas 从 `[1]` 扩成 `[1,2,3]`：
  ```bash
  /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server b1:9092 \
    --generate --topics-to-move-json-file topics.json --broker-list "1,2,3"
  # 检查计划后用 --execute 执行，然后用 --verify 等到 UnderReplicatedPartitions=0 / Isr=3
  ```
- [ ] 扩副本完成后设置主题配置：
  ```bash
  kafka-configs.sh --bootstrap-server b1:9092 --alter \
    --entity-type topics --entity-name hmdp-seckill-voucher \
    --add-config min.insync.replicas=2,retention.ms=1209600000
  ```
- [ ] broker 全局 `unclean.leader.election.enable=false` 并滚动生效。
- [ ] 同步确认消费组 `seckill-order` 的 `__consumer_offsets` 主题 RF=3（新集群自动创建时按 §1 配置；旧集群升副本或重建）。
- [ ] 若要把 `auto.create.topics.enable` 关掉，需确认 Kafka 所需 topic 都已手动建好。

## 3. 应用配置（`hm-dianping-web/src/main/resources/application.yaml`）

- [ ] `spring.kafka.bootstrap-servers` 写全 3 台：`b1:9092,b2:9092,b3:9092`（客户端自动故障转移）。
- [ ] producer 保持并复核：
  ```yaml
  acks: all
  retries: 5                     # 可调大（配合 delivery.timeout.ms 总预算）
  properties:
    enable.idempotence: true
    max.in.flight.requests.per.connection: 5
    delivery.timeout.ms: 5000    # 生产建议按 P99 放宽到 10000~30000
    request.timeout.ms: 3000     # 生产建议 5000~10000
    max.block.ms: 1000           # 请求线程快速失败，别卡 60s
  ```
- [ ] consumer 保持：`enable-auto-commit: false`、`ack-mode: manual_immediate`、`concurrency: 3`；生产建议 `session.timeout.ms: 10000`、`heartbeat.interval.ms: 3000` 并使用优雅停机（见 §7）。
- [ ] 应用代码不需要改：`SeckillVoucherProducer` 的 `KafkaTemplate` 自动走新集群；`SeckillVoucherConsumer` 的 `@KafkaListener` 不变。

## 4. 上线验证（逐项打勾）

- [ ] `kafka-topics.sh --describe --topic hmdp-seckill-voucher`：3 个分区，每个 `Replicas: 1,2,3`、`Isr: 1,2,3`；`Configs` 显示 `retention.ms=1209600000,min.insync.replicas=2`。
- [ ] `kafka-topics.sh --describe --under-replicated-partitions`：空；`--unavailable-partitions`：空。
- [ ] `kafka-broker-api-versions.sh --bootstrap-server ...` 能看到 3 个 broker；`ActiveControllerCount = 1`。
- [ ] 选一个非 leader 副本停掉（模拟 1 台故障）：producer 仍 `SEND_OK`，ISR 变为 2，`min.insync=2` 仍满足，消费正常；恢复后 ISR 回到 3。
- [ ] 连续停 2 台（只剩 1 个 ISR）：producer 发送失败（`NOT_ENOUGH_REPLICAS` / 超时拒绝写，而不是假成功）；`SeckillVoucherProducer` 的同步 catch / `whenComplete` 触发 `rollbackAfterDeduct` 回滚 Redis；不会自动补发，恢复后需用户重新秒杀。
- [ ] 杀死当前 leader（`kafka-leader-election` 或停进程）：Controller 从 ISR 选出新 leader，已 ack 消息不丢；消费端短暂 rebalance 后继续；重复消息由幂等兜住。
- [ ] 应用切到多副本 bootstrap 后：秒杀正常建单；消费端幂等/超时回滚正常；Redisson 延迟取消队列与 `OrderCancelCompensateTask` DB 兜底扫描不受影响。
- [ ] 回归失败回滚：停所有 Kafka → 秒杀返回后 `whenComplete`/同步 catch 记发送失败并回滚 Redis（库存 key 被 DEL、用户 srem、trace 写恢复流水），DB 无订单；起 Kafka 后用户可重新抢（与 plus 失败回调回滚语义一致）。

## 5. 监控告警

- [ ] Kafka JMX → Prometheus（kafka-exporter / JMX exporter）：
  - `UnderReplicatedPartitions > 0`（持续 1 分钟告警）
  - `OfflinePartitionsCount > 0`、`ActiveControllerCount != 1`、`UnderMinIsrPartitionCount > 0`
  - `LeaderElectionRate / UncleanLeaderElectionsPerSec > 0`（立即 P0）
  - ISR shrink/expand 事件、磁盘使用率 > 75%、网络/请求队列
- [ ] 应用层：
  - `SeckillVoucherProducer` 发送失败/同步异常日志、`RollbackFailureLog` 或回滚失败日志数量
  - Kafka consumer group `seckill-order` lag > 阈值、消费失败/超时回滚日志
  - `OrderCancelCompensateTask` 每轮处理量/失败日志；大量订单靠兜底取消说明 Redisson 延迟队列链路异常
  - Redisson 延迟取消消费异常日志（`延迟取消订单失败` 等）
- [ ] 日志：保留 `orderId/msgId` 可检索；发送失败/超时/回滚告警。

## 6. 注意：不要随手加分区

本 topic 分区 key 是 `userId`（`SeckillVoucherProducer` 用 `String.valueOf(msg.getUserId())` 当 key），同一用户进同一分区保证同用户串行。
Kafka 按 `hash(key) % partitionCount` 路由；**把分区数从 3 往上加会改变已有用户的映射**，过渡期同一用户的消息可能落到不同分区并发消费（消费端幂等/唯一索引仍兜底，但顺序保证失效，消费组也要 rebalance）。要扩分区请选低峰、停机/暂停写入评估，别在线随意 `--alter --partitions`。

## 7. 应用侧与多副本配合的待办（不属于 Kafka 集群改造）

- [ ] 优雅停机：`server.shutdown: graceful` + `spring.lifecycle.timeout-per-shutdown-phase: 30s`，用 SIGTERM/`actuator/shutdown` 而非 `taskkill /F`。
- [ ] Kafka consumer：`session.timeout.ms: 10000`、`heartbeat.interval.ms: 3000`，并评估 10 秒超时丢弃阈值是否放宽到 30 秒（业务 SLA 取舍）。
- [ ] Redisson 延迟队列无 ACK：`RBlockingQueue.take()` 后即出队，执行异常只记日志；订单超时取消已由 `OrderCancelCompensateTask`（DB 扫描）+ `cancelIfUnpaid` 幂等兜底；后续 8.x 的到券提醒等新业务使用前要评估丢失风险。

## 8. 回滚

- 应用侧只有一个 `bootstrap-servers` 列表，回滚到旧集群只需改配置重启；但**切回 RF=1 旧集群就重新接受单副本丢失风险**，只用于故障应急。
- Topic 配置回滚：`--alter --delete-config min.insync.replicas` 会回到默认；不建议把 `unclean.leader.election.enable` 改回 true。

---

**结论**：实验机保持 RF=1 只能作为功能验证环境；生产必须按上面 §1~§4 至少 3 broker / RF=3 / min.insync=2 才能保住“确认即不丢”。本清单在 2026-12-19 记录，实验机未实际部署 3 broker。
