# 9. 测试 / 上线 / 回滚

> 目标：每一次改造都能拿出证据证明“编译过、起得来、接口通、链路对、故障能恢复”。
>
> 原则：单元测试不依赖中间件；集成测试用真实 MySQL/Redis/Kafka；E2E 跑真实 HTTP/STOMP。本章不写前端，聊天只验证后端协议。
>
> 前置：第 3 章模块拆分、第 4~8 章功能改造已经完成。下面命令默认在项目根目录执行，Windows PowerShell 和 bash 都能用；路径按你的实际模块名调整。

## 9.1 测试矩阵：分层与覆盖范围

**你的文件**

- 现有：`src/test/java/com/hmdp/HmDianPingApplicationTests.java`、`src/test/java/com/hmdp/service/impl/ShopServiceImplTest.java`、`src/test/java/com/hmdp/utils/RedisIdWorkerTest.java`、`src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`
- 新增：`src/test/java/com/hmdp/**` 下的单元测试、`*IT.java` 集成测试
- 新增：`scripts/smoke.ps1`、`scripts/stomp-smoke.mjs`、`scripts/seckill-load.ps1`
- 新增：`src/test/resources/application-test.yml`、`docker-compose.test.yml`

**现在**

- 只有 3 个 `@SpringBootTest` 和 1 个纯单元测试（`OnlineUserRegistryTest`）。
- `ShopServiceImplTest`、`HmDianPingApplicationTests` 直接连 `192.168.100.101` 的 MySQL/Redis，换环境就失败，不能进 CI。
- 没有订阅、延迟、对账、聊天、秒杀的自动化测试；没有故障注入脚本。

**改成**

三层测试，职责不要混：

| 层 | 工具 | 依赖 | 覆盖 | 何时跑 | 通过标准 |
|---|---|---|---|---|---|
| 单元 | JUnit 5、Mockito、AssertJ | 无 Spring、无中间件 | 纯计算、状态机、参数校验、解析 | 每次提交 | 全部通过，单模块 < 10 秒 |
| 集成 | `@SpringBootTest`、Testcontainers 或 Docker | 真实 MySQL/Redis/Kafka | Mapper、Lua、Service 事务、消费者 | 合并前/每晚 | 不污染环境，可重复跑 |
| E2E | PowerShell/curl、Node `ws` | 启动的应用 + 中间件 | 登录、券、秒杀、订阅、聊天 STOMP | 发布前 | 关键路径全绿 |
| 故障注入 | 手工 + 脚本 | 预发/测试环境 | Kafka/Redis/DB 挂、重复、延迟 | 发布前 | 失败矩阵逐条有证据 |

模块覆盖矩阵：

| 模块 | 单元测试 | 集成测试 | E2E |
|---|---|---|---|
| foundation | key 构造、JSON 序列化、ID 唯一性、锁参数 | `RedisCache` 读写、Lua 执行 | 无 |
| user/shop | 手机号/验证码、level 0~9 校验 | 登录 token、等级更新、缓存穿透 | 登录 → `/user/me` |
| voucher/seckill | 库存边界、状态机、消息体校验 | Lua 原子扣减、订单落库、取消、router | 建券 → 领 token → 抢 → 查单 → 取消 |
| subscribe | 状态不降级、TTL 计算 | 订阅/取消/批量状态、自动发券 | 订阅 → 取消订单 → 自动发券 |
| delay | 延迟时间计算、人群解析 | `DelayQueueContext` 到点消费、去重 | 创建券 → 等提醒 |
| reconcile | 日志数量判定、孤儿判定 | 对账任务、补偿任务 | 注入差异 → 跑任务 → 状态收敛 |
| chat | 好友校验、长度、分页参数 | 消息落库、未读/已读、历史 | STOMP 双客户端收发 |

测试数据基线：

- 用户：`1001`（A）、`1002`（B），互相为好友；`1003`（C）不是好友。
- 店铺：`1`；秒杀券：`1`，`stock=10`，`begin_time=now-1min`，`end_time=now+1h`。
- 聊天：A、B 各准备 3 条历史消息，其中 2 条未读。
- 隔离：测试库 `hmdp_test`、Redis DB 15、Kafka topic 加 `_test` 后缀；每个测试前清空自己用的 key/topic。

**为什么**

- 单元测试负责“逻辑对不对”，集成测试负责“SQL/Lua/MQ 真的能跑”，E2E 负责“用户路径通不通”；三层混在一起会导致又慢又难定位。
- 现有测试依赖固定 IP，无法在 CI 和同事机器上复现，必须先改造成可配置/容器化。
- 故障注入不是“可选项”，秒杀链路的 bug 大多只在失败路径出现。

**参考 plus**

- plus 的测试很少：`hmdp-core-service/src/test/java/org/javaup/HmDianPingApplicationTests.java`、`NormalTest.java`、`RedissonTest.java`，主要是手工验证，不能直接照搬。
- 教程第 15 章给了编译、启动、冒烟、秒杀、聊天的命令，本章把它扩展成矩阵。

**验证**

```bash
# 列出当前测试
mvn -q test-compile
find src/test -name "*Test.java" -o -name "*IT.java"   # bash
# PowerShell: Get-ChildItem -Recurse src/test -Include *Test.java,*IT.java
```

检查点：

- 测试类名能区分 `*Test`（单元）和 `*IT`（集成）；
- 没有测试再硬编码 `192.168.100.101`；
- `mvn test` 不启动 Kafka/MySQL 也能跑完单元测试。

## 9.2 单元测试：先测纯逻辑

**你的文件**

- 新增 `src/test/java/com/hmdp/common/SubscribeStatusTest.java`
- 新增 `src/test/java/com/hmdp/service/delay/ReminderDelayCalculatorTest.java`
- 新增 `src/test/java/com/hmdp/service/seckill/LevelRuleTest.java`
- 新增 `src/test/java/com/hmdp/service/reconcile/ReconcileDecisionTest.java`
- 新增 `src/test/java/com/hmdp/service/chat/ChatValidationTest.java`
- 保留并扩展 `src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`

**现在**

- 只有 `OnlineUserRegistryTest` 覆盖了多 session 在线/离线，其他新能力没有单元测试。
- 订阅状态、延迟时间、等级解析、对账判定这些逻辑都散在 Service 里，不能单独测。

**改成**

先把纯逻辑抽成可测方法，再写测试。不要为了测试启动 Spring。

1. 订阅状态机：

```java
@Test
void successCannotBeDowngraded() {
    assertEquals(SubscribeStatus.SUCCESS,
        SubscribeStateMachine.afterUnsubscribe(SubscribeStatus.SUCCESS, true));
}

@Test
void purchasedUserIsAlwaysSuccess() {
    assertEquals(SubscribeStatus.SUCCESS,
        SubscribeStateMachine.afterSubscribe(SubscribeStatus.UNSUBSCRIBED, true));
}
```

2. 延迟时间：

```java
@Test
void delayIsBeginMinusAhead() {
    LocalDateTime now = LocalDateTime.of(2026, 12, 5, 10, 0);
    LocalDateTime begin = now.plusMinutes(5);
    assertEquals(180, ReminderDelayCalculator.delaySeconds(now, begin, 120));
}

@Test
void skipWhenBeginIsTooClose() {
    assertTrue(ReminderDelayCalculator.delaySeconds(now, now.plusSeconds(30), 120) <= 0);
}
```

3. 等级解析：

```java
@Test
void allowedLevelsParsesCsvAndIgnoresBlank() {
    assertEquals(Set.of(1, 3), LevelRule.parseAllowedLevels(" 1, 3, ,"));
}

@Test
void nullLevelIsTreatedAsZero() {
    assertFalse(LevelRule.allowed(ruleWithMinLevel(1), null));
}
```

4. 对账判定：

```java
@Test
void zeroLogsIsAbnormal() {
    assertEquals(ABNORMAL, ReconcileDecision.of(List.of(), false));
}
@Test
void deductOrDeductPlusRestoreIsConsistent() {
    assertEquals(CONSISTENT, ReconcileDecision.of(List.of(DEDUCT), false));
    assertEquals(CONSISTENT, ReconcileDecision.of(List.of(DEDUCT, RESTORE), true));
}
@Test
void duplicateDeductIsAbnormal() {
    assertEquals(ABNORMAL, ReconcileDecision.of(List.of(DEDUCT, DEDUCT), false));
}
```

5. 聊天校验：

```java
@Test
void rejectsSelf() { assertThrows(ChatException.class, () -> validator.checkSend(1L, 1L, "hi")); }
@Test
void rejectsTooLong() { assertThrows(ChatException.class, () -> validator.checkSend(1L, 2L, "x".repeat(501))); }
@Test
void clampsHistorySize() { assertEquals(100, validator.normalizeSize(1000)); }
```

6. 在线状态：保留现有测试，再补“同一用户多 session”“未知 session 移除安全”。

**为什么**

- 这些逻辑是秒杀/订阅/对账的核心分支，用单元测试可以在毫秒级覆盖边界，不依赖 Redis。
- 把状态机抽出来，Service 只负责编排，测试和维护都简单。
- 现有 `OnlineUserRegistryTest` 是一个好例子：不启动 Spring，直接 new 对象测行为。

**参考 plus**

- plus 没有这些单元测试；`OnlineUserRegistryTest` 是你自己的资产，继续保留。
- 教程第 15 章只讲了冒烟，没有单元测试；这里补上。

**验证**

```bash
mvn -q -Dtest=SubscribeStatusTest,ReminderDelayCalculatorTest,LevelRuleTest,ReconcileDecisionTest,ChatValidationTest test
```

期望：全部通过；失败时输出具体断言，不要只打印日志。

## 9.3 集成测试：真实 Redis/MySQL/Kafka

**你的文件**

- 新增 `src/test/java/com/hmdp/it/*IT.java`
- 新增 `src/test/resources/application-test.yml`
- 新增 `docker-compose.test.yml`
- `pom.xml` 增加 Testcontainers（可选）或依赖本地 Docker

**现在**

- `@SpringBootTest` 直接连固定 IP 的 MySQL/Redis；测试数据不清，跑两次可能重复。
- 没有 Kafka 集成测试；消费者逻辑只能手工点页面。

**改成**

推荐 Testcontainers；如果 Docker 不可用，用 `docker-compose.test.yml` 起本地中间件，测试配置指向 `localhost`。

```xml
<!-- pom.xml，scope=test -->
<dependency>
  <groupId>org.testcontainers</groupId>
  <artifactId>junit-jupiter</artifactId>
  <scope>test</scope>
</dependency>
<dependency>
  <groupId>org.testcontainers</groupId>
  <artifactId>mysql</artifactId>
  <scope>test</scope>
</dependency>
<dependency>
  <groupId>org.testcontainers</groupId>
  <artifactId>kafka</artifactId>
  <scope>test</scope>
</dependency>
```

`application-test.yml`：

```yaml
server:
  port: 18081
spring:
  datasource:
    url: jdbc:mysql://localhost:3307/hmdp_test?useUnicode=true&characterEncoding=UTF-8&serverTimezone=Asia/Shanghai
    username: root
    password: root
  data:
    redis:
      host: localhost
      port: 6380
      database: 15
  kafka:
    bootstrap-servers: localhost:9093
    consumer:
      group-id: create_voucher_order_test
      auto-offset-reset: earliest
```

测试类：

```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Tag("integration")
class SeckillLuaIT { ... }
```

必须覆盖的集成测试：

| 测试类 | 场景 | 断言 |
|---|---|---|
| `RedisSeckillLuaIT` | 100 个并发请求抢 10 库存 | 库存不为负；成功数=10；已购集合=10；trace=10 |
| `VoucherOrderIT` | 消费消息创建订单 | 订单、router、reconcile log 同一事务存在 |
| `SubscribeServiceIT` | 订阅/取消/批量状态 | 幂等、TTL、SUCCESS 不降级 |
| `AutoIssueIT` | 取消订单/加库存触发自动发券 | 最早订阅者拿到券；消息 `autoIssue=true` |
| `ReconcileTaskIT` | 孤儿 trace、缺日志、重复日志 | 分别标记/清理正确，重复跑幂等 |
| `DelayQueueIT` | 延迟 2 秒消费 | 到点执行；应用重启后仍执行 |
| `ChatServiceIT` | 好友校验、历史分页、未读/已读 | 非好友拒绝；`lastId` 正确；未读清零 |
| `KafkaConsumerIT` | 重复消息、超时消息 | 订单不重复；超时回滚且不误删已存在订单 |

测试隔离：

- 每个测试前 `FLUSHDB` Redis DB 15（只能测测试库）；
- MySQL 用 `@Sql` 建表/清表，或每个测试类独立 schema；
- Kafka 每个测试用独立 topic，测试后删除；
- 外部通知（短信/推送）用 `@MockBean`，不要真发。

**为什么**

- Lua 的原子性、事务边界、Kafka 消费语义，只有真实中间件能验证；Mock 会掩盖问题。
- 固定 IP 的测试不可重复；容器化后 CI 和本地一致。
- 自动发券、对账这类跨 Redis/DB/MQ 的流程，必须有集成测试。

**参考 plus**

- plus 的 `RedissonTest`、`NormalTest` 是手工集成验证，不是自动化；可以参考它怎么连 Redisson，但不要照搬硬编码地址。
- 教程第 12.13 节有 6 个 MQ 实验，可以改造成 `KafkaConsumerIT`。

**验证**

```bash
docker compose -f docker-compose.test.yml up -d
mvn -q -Dtest='*IT' test
docker compose -f docker-compose.test.yml down -v
```

期望：测试可重复跑 3 次，结果一致；不依赖 192.168.100.101。

## 9.4 编译与静态检查

**你的文件**

- 根 `pom.xml`、各模块 `pom.xml`
- `hm-dianping-framework/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`（如果框架模块有自动装配）
- 所有 `src/main/java`

**现在**

- Boot 2.6.2 / JDK8；`javax.*` 遍布 controller、config、ws。
- 依赖里还有 `mysql-connector-java 5.1.47`、MyBatis-Plus 3.4.3、Redisson 3.13.6。
- 没有统一的编译门禁。

**改成**

按第 2 章升级到 JDK17 / Boot3 后，每次改动至少跑：

```bash
java -version
mvn -v
mvn -DskipTests clean compile
mvn -DskipTests test-compile
mvn test
mvn -DskipTests package
```

多模块先安装父工程和公共模块：

```bash
mvn -DskipTests clean install
```

静态检查清单：

```bash
# 1. javax 残留（应为空；第三方库的 javax 不算）
rg "javax\.(servlet|annotation|websocket|validation|persistence)" src/main/java

# 2. Jakarta 关键依赖
mvn dependency:tree -Dincludes=jakarta.annotation:jakarta.annotation-api
mvn dependency:tree -Dincludes=jakarta.servlet:jakarta.servlet-api

# 3. Boot3 自动装配文件
# 旧: META-INF/spring.factories
# 新: META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
jar tf hm-dianping-framework/target/*.jar | grep AutoConfiguration.imports

# 4. 检查打包产物
ls -lh hm-dianping-web/target/*.jar
```

`pom.xml` 关键点：

- `java.version=17`；
- `spring-boot-starter-parent` 3.5.x；
- `mybatis-plus-spring-boot3-starter`；
- `com.mysql:mysql-connector-j`；
- Redisson 3.52.x；
- `spring-boot-starter-test`（JUnit5、Mockito、AssertJ）；
- 可选：`spring-boot-starter-actuator`、`micrometer-registry-prometheus`。

**为什么**

- Boot3 的 `javax` 残留不会在编译时报错（有些依赖还在），但运行到对应类才炸；静态扫描能提前发现。
- 自动装配文件路径变了，漏了会导致“Bean 找不到”，启动才暴露。
- 编译通过只是最低门槛，还要保证打包产物能启动。

**参考 plus**

- plus 根 `pom.xml` 的版本管理；
- `hmdp-common`、`hmdp-redis-tool-framework` 等模块的自动装配文件；
- 教程第 2.8、10.4 节的常见错误。

**验证**

| 命令 | 期望 |
|---|---|
| `mvn -DskipTests clean compile` | `BUILD SUCCESS` |
| `mvn -DskipTests test-compile` | `BUILD SUCCESS` |
| `rg "javax\." src/main/java` | 0 行（或只剩注释） |
| `mvn test` | 单元测试全绿 |
| `mvn -DskipTests package` | 生成可执行 jar |

## 9.5 启动检查

**你的文件**

- `src/main/resources/application.yaml` 或 `application.yml`
- `hm-dianping-web/src/main/java/com/hmdp/HmDianPingApplication.java`
- `docker-compose.yml` / `docker-compose.test.yml`
- SQL 迁移脚本

**现在**

- `application.yaml` 用 `spring.redis`（Boot3 改为 `spring.data.redis`）、MySQL 5 驱动、固定 IP `192.168.100.101`。
- 没有健康检查、没有 Kafka topic 初始化、没有延迟队列启动日志。

**改成**

启动前检查中间件：

```bash
docker compose up -d
docker ps

mysql -h 127.0.0.1 -P 3306 -uroot -p -e "select 1"
redis-cli -h 127.0.0.1 -p 6379 ping

# Kafka（容器内执行）
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

预建 topic（名字按你第 6/7 章实际配置；下面以 plus 默认的 `hmdp-seckill_voucher_topic` 为例）：

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic \
  --partitions 3 --replication-factor 1
```

启动：

```bash
# 单模块
mvn spring-boot:run

# 多模块
mvn -pl hm-dianping-web -am spring-boot:run

# 或 jar
java -jar hm-dianping-web/target/hm-dianping-web-0.0.1-SNAPSHOT.jar
```

启动后必须检查：

| 检查项 | 证据 |
|---|---|
| Web 端口 | 日志 `Tomcat started on port 8081` |
| 数据源 | Hikari 启动，无连接超时 |
| Redis | 能读写测试 key |
| Kafka | 消费者分配到分区，group 存在 |
| 延迟队列 | 每个 `ConsumerTask` 的消费者已启动（建议加日志） |
| 聊天 | `/ws` 可握手（见 9.7） |
| 健康检查 | `/actuator/health` 返回 `UP`（如果引入 actuator） |

启动失败常见原因：

| 现象 | 原因 | 处理 |
|---|---|---|
| `Unable to start ServletWebServerApplicationContext` | 端口占用/Bean 冲突 | 换端口，查 `APPLICATION FAILED TO START` 上方日志 |
| `ClassNotFoundException: javax.servlet...` | Jakarta 没换干净 | 9.4 的 `rg` 扫描 |
| `Invalid bound statement` | Mapper XML 路径/namespace | 检查 `mybatis-plus.mapper-locations` |
| `Topic not found` | topic 没建 | 预建 topic |
| `Connection refused` | MySQL/Redis/Kafka 没起 | `docker ps` |
| 聊天握手 401 | token 过期/Redis 没数据 | 重新登录 |

**为什么**

- “编译通过”不代表“启动成功”；Boot3 升级、模块拆分、自动装配的问题都在启动时暴露。
- 启动检查要留下证据（日志行、health 响应），不能只看“没报错”。
- Kafka topic 不预建，消费者启动会反复报错。

**参考 plus**

- `hmdp-core-service/src/main/resources/application.yml`
- `hmdp-core-service/src/main/java/org/javaup/HmDianPingApplication.java`
- 教程第 10.1~10.4 节。

**验证**

```bash
curl -s http://localhost:8081/actuator/health
curl -s http://localhost:8081/shop-type/list
```

期望：`{"status":"UP"}`；店铺类型接口返回 `success=true`。

## 9.6 接口冒烟：登录、券、订阅、等级、聊天 REST

**你的文件**

- `scripts/smoke.ps1`（新增）
- `UserController`、`ShopController`、`ShopTypeController`、`VoucherController`、`VoucherOrderController`、`ChatController`

**现在**

- 没有冒烟脚本；每次手工点前端，失败点不固定。
- 登录验证码固定 `898989`，适合测试环境，但生产必须关掉。

**改成**

`scripts/smoke.ps1` 的核心流程：

```powershell
$base = "http://localhost:8081"

# 1. 验证码 + 登录
Invoke-RestMethod -Method Post -Uri "$base/user/code?phone=13900000001"
$login = Invoke-RestMethod -Method Post -Uri "$base/user/login" `
  -ContentType "application/json" `
  -Body '{"phone":"13900000001","code":"898989"}'
$token = $login.data
if (-not $token) { throw "login failed" }
$h = @{ authorization = $token }

# 2. 当前用户
$me = Invoke-RestMethod -Uri "$base/user/me" -Headers $h
if ("$($me.data.id)" -ne "1001") { throw "unexpected user" }

# 3. 商铺/券
Invoke-RestMethod -Uri "$base/shop-type/list"
Invoke-RestMethod -Uri "$base/shop/1"
Invoke-RestMethod -Uri "$base/voucher/list/1"

# 4. 订阅
Invoke-RestMethod -Method Post -Uri "$base/voucher/subscribe" -Headers $h `
  -ContentType "application/json" -Body '{"voucherId":1}'
$st = Invoke-RestMethod -Method Post -Uri "$base/voucher/get/subscribe/status" -Headers $h `
  -ContentType "application/json" -Body '{"voucherId":1}'
if ($st.data -ne 1) { throw "subscribe status=$($st.data)" }

# 5. 等级
Invoke-RestMethod -Method Post -Uri "$base/user/level/update?newLevel=2" -Headers $h

# 6. 聊天 REST
Invoke-RestMethod -Uri "$base/chat/friends" -Headers $h
Invoke-RestMethod -Uri "$base/chat/history?friendId=1002&size=20" -Headers $h
Invoke-RestMethod -Uri "$base/chat/unread" -Headers $h
Invoke-RestMethod -Method Put -Uri "$base/chat/read/1002" -Headers $h
```

冒烟表：

| 接口 | 方法 | 前置 | 期望 |
|---|---|---|---|
| `/user/code?phone=...` | POST | 无 | `success=true`，Redis 有验证码 |
| `/user/login` | POST | 验证码 | 返回 token |
| `/user/me` | GET | token | 当前用户 |
| `/user/me` | GET | 无 token | HTTP 401 |
| `/shop-type/list` | GET | 无 | 列表非空 |
| `/shop/1` | GET | 无 | 商铺详情 |
| `/voucher/list/1` | GET | 无 | 券列表 |
| `/voucher/subscribe` | POST | token | 订阅成功，重复调用幂等 |
| `/voucher/get/subscribe/status` | POST | token | 1 或 2 |
| `/user/level/update` | POST | token | 0~9 成功，越界失败 |
| `/chat/friends` | GET | token | 好友列表，含 online/unread |
| `/chat/history` | GET | token + 好友 | 倒序消息 |
| `/chat/read/{friendId}` | PUT | token + 好友 | 未读清零 |
| `/chat/unread` | GET | token | 数字 |

**为什么**

- 冒烟脚本把“登录 → 业务 → 聊天”固定成一条可重复的链路，发布前 1 分钟就能判断“服务是不是活的”。
- 先测读接口，再测写接口，最后测聊天；失败时容易定位是基础设施还是业务。
- 401 也要测，避免登录拦截器被改坏。

**参考 plus**

- 教程第 15.3 节。
- plus 的 `UserController`、`VoucherController`、`VoucherOrderController` 接口形状。

**验证**

```bash
pwsh -File scripts/smoke.ps1
```

期望：脚本无异常退出；控制台打印每个接口的关键字段；失败时抛出行号。

## 9.7 聊天 STOMP 验证：双客户端、好友、未读、离线

**你的文件**

- `src/main/java/com/hmdp/ws/*`、`config/WebsocketConfig.java`
- `src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`
- 新增 `scripts/stomp-smoke.mjs`

**现在**

- 只有 `OnlineUserRegistryTest` 测了内存在线状态；STOMP 协议、握手鉴权、好友校验、未读同步都没有自动化验证。
- 手工测试依赖前端页面，失败时不知道是握手、订阅还是消息体的问题。

**改成**

用 Node `ws` 写一个**后端联调脚本**（不是前端页面）：

```javascript
// scripts/stomp-smoke.mjs
// npm i ws
import WebSocket from "ws";

const token = process.env.TOKEN;
const ws = new WebSocket(`ws://localhost:8081/ws?token=${token}`);
const frame = (s) => s + "\0";

ws.on("open", () => {
  ws.send(frame("CONNECT\naccept-version:1.2\nheart-beat:0,0\nhost:localhost\n\n"));
});

ws.on("message", (buf) => {
  const text = buf.toString();
  if (text.startsWith("CONNECTED")) {
    ws.send(frame("SUBSCRIBE\nid:sub-1\ndestination:/user/queue/messages\n\n"));
    ws.send(frame("SUBSCRIBE\nid:sub-2\ndestination:/user/queue/ack\n\n"));
    ws.send(frame("SUBSCRIBE\nid:sub-3\ndestination:/user/queue/errors\n\n"));
    ws.send(frame(
      'SEND\ndestination:/app/chat.send\ncontent-type:application/json\n\n' +
      JSON.stringify({ toId: 1002, content: "hello", tempId: "t1" })
    ));
  }
  console.log(text);
});
```

运行：

```bash
# A 的 token
$env:TOKEN="<token-A>"; node scripts/stomp-smoke.mjs
# 另一个终端用 B 的 token，验证 B 收到 /user/queue/messages
```

测试用例：

| # | 场景 | 操作 | 期望 |
|---|---|---|---|
| 1 | 无 token | 连接 `/ws` | 401/握手失败 |
| 2 | 有效 token | 连接 | `CONNECTED` |
| 3 | 订阅 | `/user/queue/messages` | 订阅成功 |
| 4 | 好友发送 | A `SEND /app/chat.send` | B 收到消息；A 收到 ack |
| 5 | 非好友 | C 发给 A | `/user/queue/errors` 返回“你们还不是好友” |
| 6 | 空内容 | content 为空 | 错误 |
| 7 | 超长 | 501 字 | 错误 |
| 8 | 未读 | B 不打开会话 | `/chat/unread` 增加 |
| 9 | 已读 | `PUT /chat/read/{A}` | 未读清零 |
| 10 | 离线同步 | B 断开，A 发 2 条，B 重连 `SEND /app/chat.sync` | B 收到 2 条未读 |
| 11 | 多标签页 | 同一用户两个连接 | 两个连接都能收到 |
| 12 | 重复 sync | 连续两次 sync | 允许重复，客户端按 id 去重 |

> 注意：`/app/chat.sync` 在现有实现里是 `@MessageMapping`，发送时不需要 body；如果加了 body，保持空对象或空串。

**为什么**

- STOMP 的问题大多在帧格式、destination、Principal，不在业务代码；用脚本能直接看到原始帧。
- 好友校验、未读/已读是聊天最容易越权的地方，必须用双用户验证。
- 离线同步是“消息不丢”的关键，必须断线重连测。

**参考 plus**

- 无聊天实现；参考教程第 14 章和你的 STOMP 计划文档。

**验证**

```bash
# 先通过 REST 让 A、B 互相关注
curl -X PUT "http://localhost:8081/follow/1002/true" -H "authorization: $TOKEN_A"
curl -X PUT "http://localhost:8081/follow/1001/true" -H "authorization: $TOKEN_B"

# 再分别运行两个 STOMP 客户端
```

期望：用例 1~12 全部通过；失败时能定位是握手、订阅、发送还是数据库状态。

## 9.8 秒杀链路验证：从 Lua 到 DB 到 Kafka

**你的文件**

- `VoucherOrderController`、`VoucherOrderServiceImpl`
- `seckill.lua`、`seckillVoucher.lua`
- `SeckillVoucherConsumer`
- `scripts/seckill-load.ps1`

**现在**

- 秒杀只验证过“接口返回成功”，没有验证 Redis 库存、DB 订单、Kafka 消息、router、对账日志是否一致。
- 当前 `seckill.lua` 不校验开始/结束时间，测试会“看起来能抢”，但业务上不应该。

**改成**

准备数据：

```sql
UPDATE tb_seckill_voucher
SET stock = 10, init_stock = 10,
    begin_time = DATE_SUB(NOW(), INTERVAL 1 MINUTE),
    end_time = DATE_ADD(NOW(), INTERVAL 1 HOUR)
WHERE voucher_id = 1;

UPDATE tb_voucher SET status = 1 WHERE id = 1;
```

```bash
redis-cli SET "seckill:stock:{1}" 10
redis-cli DEL "seckill:user:{1}" "seckill:trace:log:{1}"
```

> 如果你的 `RedisKeyBuild` 配了 `hmdp-` 前缀，实际 key 是 `hmdp-seckill:stock:{1}` 这类形式；命令按最终 key 改，不要直接照抄。

步骤：

1. 登录用户 A，拿 token。
2. 领访问令牌（如果第 6 章已实现）：

```bash
curl "http://localhost:8081/voucher-order/seckill/token/1" -H "authorization: $TOKEN"
```

3. 下单：

```bash
curl -X POST "http://localhost:8081/voucher-order/seckill/1?accessToken=$ACCESS_TOKEN" \
  -H "authorization: $TOKEN"
```

4. 轮询订单：

```bash
curl -X POST "http://localhost:8081/voucher-order/get/seckill/voucher/order-id" \
  -H "authorization: $TOKEN" -H "Content-Type: application/json" \
  -d '{"orderId":123456789}'
```

5. 查三侧状态：

```bash
# Redis
redis-cli GET "seckill:stock:{1}"
redis-cli SCARD "seckill:user:{1}"
redis-cli HLEN "seckill:trace:log:{1}"

# Kafka
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group create_voucher_order
```

```sql
-- DB
SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = 1 AND status = 1;
SELECT stock FROM tb_seckill_voucher WHERE voucher_id = 1;
SELECT COUNT(*) FROM tb_voucher_order_router WHERE voucher_id = 1;
SELECT log_type, business_type, reconciliation_status, COUNT(*)
FROM tb_voucher_reconcile_log WHERE voucher_id = 1
GROUP BY log_type, business_type, reconciliation_status;
```

并发测试：

```powershell
# 同一用户并发 20 次：只允许 1 次成功（验证一人一单）
1..20 | ForEach-Object -Parallel {
  curl.exe -s -X POST "http://localhost:8081/voucher-order/seckill/1?accessToken=$using:ACCESS_TOKEN" `
    -H "authorization: $using:TOKEN"
} -ThrottleLimit 20
```

不同用户验证库存：准备 20 个用户/20 个 token，循环请求；成功数应等于库存数。

必须断言的不变量：

| 不变量 | 查询/命令 |
|---|---|
| DB 库存 = 初始库存 - 正常订单数 | `stock = init_stock - count(status=1)` |
| Redis 库存不为负 | `GET seckill:stock:{1}` >= 0 |
| 已购集合大小 = 正常订单数 | `SCARD` vs `COUNT(*)` |
| trace 扣减数 = 成功下单数 | `HLEN` vs `COUNT(*)` |
| 一单一 router | `COUNT(router) = COUNT(order)` |
| 每个成功订单有 DEDUCT 日志 | `GROUP BY` 检查 |
| Kafka lag 最终为 0 | `kafka-consumer-groups --describe` |

取消验证：

1. 取消一个正常订单；
2. 断言：订单 `status=2`、DB 库存 +1、Redis 库存 key 被删/重建后 +1、新增 `RESTORE` 日志、Top 买家分数 -1；
3. 如果有订阅队列，最早订阅者收到自动发券消息。

**为什么**

- 秒杀是整套系统最容易出现“三侧不一致”的地方；只看接口 200 没有意义。
- 并发测试能验证 Lua 的原子性；串行点一次永远测不出超卖。
- 取消是回流入口，必须和正常下单一样验证。

**参考 plus**

- `VoucherOrderController` 第 46~80 行。
- `VoucherOrderServiceImpl.seckillVoucher` 第 340~386 行。
- 教程第 15.4 节。

**验证**

期望结果：

- 10 库存、20 个不同用户并发：成功 10，失败 10，无负库存；
- 同一用户并发 100 次：成功 1，其余“不能重复下单”；
- Kafka lag 在 30 秒内回到 0；
- 对账任务跑完后，所有订单 `reconciliation_status=4`（一致）。

## 9.9 失败注入：Kafka 挂、重复消息、延迟消息、Redis 挂

**你的文件**

- `scripts/fault/*.ps1`（新增）
- `SeckillVoucherConsumer`、`RedisVoucherData`、`ReconciliationTaskService`
- `docker-compose.test.yml`

**现在**

- 没有故障注入脚本；失败路径靠偶发。
- 失败后的补偿逻辑（回滚、DLQ、对账）没有被验证过。

**改成**

按下面 5 组逐条注入，每组都记录 Redis/DB/Kafka 三侧证据。

**为什么**

- 正常路径只能证明“代码能跑”，失败路径才能证明“系统能恢复”。
- 秒杀链路的 bug 大多藏在“扣了没发、发了没落、落了没 ACK”这些窗口里。

**参考 plus**

- `SeckillVoucherConsumer`、`RedisVoucherData`、`ReconciliationTaskServiceImpl`
- 教程第 12.13、13.4 节。

**验证**

每组按 9.9.1~9.9.5 执行，最后汇总一张失败矩阵证据表。

### 9.9.1 Kafka 挂 / 消费者停

**你的文件**

- `SeckillVoucherConsumer`、`SeckillVoucherProducer`
- Kafka 容器/服务

**现在**

- 没有验证“Kafka 挂了，Redis 已扣库存怎么办”。
- plus 的生产者发送是异步的，接口可能先返回成功，发送失败后才回滚；这个窗口必须测。

**改成**

场景 A：Kafka 完全不可用。

1. 停 Kafka：`docker stop kafka`；
2. 调用一次秒杀；
3. 观察 HTTP 返回：可能是 200 + orderId（异步发送），也可能是 500；两种都要记录；
4. 等 5 秒，查 Redis：库存是否恢复/库存 key 是否被删；查 DB：有没有订单；
5. 查日志：`kafka message send failed`、`Redis回滚`；
6. 启动 Kafka，跑对账任务，确认不出现幽灵订单。

场景 B：消费者停，Kafka 正常。

1. 设 `spring.kafka.listener.auto-startup=false` 启动应用，或用测试 profile 只生产不消费；
2. 发 10 条秒杀请求；
3. 断言 Kafka lag > 0，DB 订单 0；
4. 恢复消费者；
5. 断言 10 条订单最终落库，lag 回 0，库存一致。

**为什么**

- 生产失败和消费失败是两条完全不同的路径：一个要回滚 Redis，一个要重试落库。
- 异步发送意味着“接口成功”不等于“消息一定发出去”，必须验证补偿。

**参考 plus**

- `SeckillVoucherProducer.afterSendFailure` 第 34~47 行。
- `SeckillVoucherConsumer.beforeConsume/afterConsumeFailure` 第 134~255 行。

**验证**

| 场景 | 断言 |
|---|---|
| Kafka 挂 | 无 DB 订单；Redis 库存恢复或 key 被删；日志有发送失败；无负库存 |
| 消费者停 | DB 无订单；Kafka lag 增长；恢复后订单补齐；无重复 |
| 重启后 | 对账任务不产生 `ABNORMAL` 幽灵记录 |

### 9.9.2 重复消息

**你的文件**

- `VoucherOrderServiceImpl.createVoucherOrderV2`
- `SeckillVoucherConsumer`
- `VoucherOrderRouterMapper` 唯一键

**现在**

- plus 发现订单已存在时抛 `VOUCHER_ORDER_EXIST`，消费者失败回调仍会回滚 Redis，可能删库存 key、多写 RESTORE 日志。
- `RepeatExecuteLimit` 默认 `durationTime=0`，不写持久去重标记，重复消息主要靠 DB 查重。

**改成**

测试步骤：

1. 正常抢一张券，确认订单、router、库存、trace；
2. 从 Kafka topic 或日志里抓一条完整消息 JSON；
3. 用 `kafka-console-producer` 原样再发一次（同 `uuid`、同 `orderId`）；
4. 再发一次“不同 uuid、同 orderId”的消息；
5. 断言：
   - 订单只有 1 条；
   - 库存只扣 1 次；
   - trace 只有 1 条 DEDUCT；
   - 第二条消息被 ACK，不进入无限重试；
   - 不产生多余的 RESTORE 日志。

正确实现的关键：

```java
// 消费入口先按 orderId 查订单
VoucherOrder existing = getById(message.getOrderId());
if (existing != null) {
    return true; // 幂等成功，直接 ACK，不回滚
}
```

不要用“捕获 VOUCHER_ORDER_EXIST 然后回滚”这种写法。

**为什么**

- Kafka 至少一次投递，重复消息是常态，不是异常。
- 重复消息误回滚会破坏已经成功的订单，比对账发现得晚更危险。

**参考 plus**

- `VoucherOrderServiceImpl.createVoucherOrderV2` 第 470~520 行。
- `SeckillVoucherConsumer.afterConsumeFailure` 第 222~255 行。
- `RepeatExecuteLimitAspect` 第 47~91 行。

**验证**

重复消息发送 10 次，订单数仍为 1；`tb_voucher_reconcile_log` 的 DEDUCT 仍为 1；Kafka lag 回 0。

### 9.9.3 延迟消息与延迟提醒

**你的文件**

- `SeckillVoucherConsumer.beforeConsume`
- `ConsumerDelayedVoucherReminder`、`DelayQueueContext`

**现在**

- 没有验证“消息超过 10 秒才消费”的回滚逻辑。
- 没有验证延迟提醒在应用重启后是否还生效。

**改成**

场景 A：Kafka 消息超时。

1. 抓一条正常消息 JSON；
2. 把 `producerTime` 改成 11 秒前；
3. 重新投递；
4. 断言：`beforeConsume` 返回 false；Redis 回滚；DB 无订单；写 `RESTORE/TIMEOUT` 日志；
5. 如果该 orderId 已经有订单（模拟 ACK 失败后重投），则**不能**回滚，直接 ACK。

场景 B：Redisson 延迟提醒。

1. 创建 `begin_time=now+3min` 的券，`ahead-seconds=120`；
2. 约 60 秒后查日志 `[REMINDER]`；
3. 发送后立刻重启应用，到点仍应消费；
4. 用测试接口 `delaySeconds=10` 快速验证；
5. 同一用户重复触发，去重 key 生效。

**为什么**

- 超时回滚是保护库存，但不能误伤已落库订单；先查 DB 是必须的。
- 延迟队列没有 ACK，重启后能否恢复取决于 Redis 持久化；测试要覆盖这个边界。

**参考 plus**

- `SeckillVoucherConsumer` 第 134~166 行。
- `ConsumerDelayedVoucherReminder.execute` 第 99~123 行。
- `DelayQueueContext.sendMessage`。

**验证**

| 场景 | 断言 |
|---|---|
| 超时消息、无订单 | 回滚 Redis，写 TIMEOUT 日志，无订单 |
| 超时消息、已有订单 | 不回滚，直接 ACK |
| 延迟提醒 | 到点触发一次，重复被去重 |
| 重启 | 未到点的消息仍触发 |

### 9.9.4 Redis 挂

**你的文件**

- `RedisCache`、`seckill.lua`、`AuthHandshakeInterceptor`
- Redis 容器/服务

**现在**

- 没有验证 Redis 挂掉时秒杀、登录、聊天分别是什么行为。
- 当前 `RedissonConfig` 地址写死，Redis 挂掉时启动可能直接失败。

**改成**

场景 A：启动前 Redis 挂。

- 应用启动应失败并给出明确错误；不要“假装启动成功”。
- 聊天握手 401/500；REST 登录失败。

场景 B：运行中 Redis 挂。

1. 先正常登录、进入秒杀页；
2. `docker stop redis`；
3. 调秒杀：应在合理时间（例如 2 秒）内失败，不能挂死；
4. 查 DB：无订单；
5. 启动 Redis；
6. 重新加载库存；
7. 再抢一次，确认恢复。

场景 C：Lua 执行后、Kafka 发送前 Redis 挂。

- 这是最危险窗口；如果 Redis 没有持久化，trace 和扣减都丢了；
- 如果开了 AOF everysec，重启后 trace 可能还在；
- 两种情况都要记录：不能出现 DB 有订单但 Redis 无扣减，也不能出现负库存；
- 用 `SHUTDOWN NOSAVE` 和正常重启各测一次，观察差异。

聊天：

- Redis 挂时新连接无法握手；
- 已建立的 STOMP 连接是否继续，取决于是否还要查 Redis；当前只在握手查，已连接会话可能继续收发（消息落 MySQL），但重连会失败；
- 记录这个行为，不要假设“聊天完全不可用”。

**为什么**

- Redis 是秒杀的核心，挂掉时最重要的是“快速失败、不产生脏数据”，不是“尽量可用”。
- 持久化策略决定故障后的数据恢复能力；测试要暴露这个差异，不能只看正常重启。

**参考 plus**

- `RedisVoucherData.rollbackRedisVoucherData`
- `AuthHandshakeInterceptor.beforeHandshake`

**验证**

| 场景 | 断言 |
|---|---|
| 启动前挂 | 启动失败，日志明确 |
| 运行中挂 | 秒杀快速失败，DB 无订单 |
| 恢复后 | 库存能从 DB 重建 |
| 聊天 | 新连接失败；已有连接行为记录在案 |

### 9.9.5 MySQL 挂 / 进程崩溃

**你的文件**

- `VoucherOrderServiceImpl`、`SeckillVoucherConsumer`
- `ReconciliationTaskService`

**现在**

- 没有验证 DB 挂时 Kafka 重试、DLQ、对账的行为。
- 没有验证进程在“Lua 后/DB 提交后”崩溃的恢复。

**改成**

DB 挂：

1. `docker stop mysql`；
2. 发秒杀消息；
3. 消费者应重试，Kafka lag 增长，不 ACK；
4. 启动 MySQL；
5. 消费者恢复，订单落库，lag 回 0；
6. 如果重试超限，消息进 DLQ，同时回滚 Redis、写失败日志。

进程崩溃：

- 在 Lua 执行后、发 Kafka 前 `kill -9`：重启后对账任务应在 12 秒后清理孤儿扣减；
- 在 DB 提交后、写对账日志前 `kill -9`：重启后对账应能用 Redis trace 补 DB 日志，不能直接标异常；
- 在 ACK 前 `kill -9`：Kafka 重投，消费者按 orderId 幂等。

**为什么**

- DB 挂和进程崩溃是“消息不丢”的最终考验；只测正常关闭会漏掉一半问题。
- 对账任务的价值就在这里：把崩溃窗口产生的差异收敛掉。

**参考 plus**

- `ReconciliationTaskServiceImpl.redisDeductTraceWithoutDbOrder` 第 149~186 行。
- `VoucherOrderServiceImpl.createVoucherOrderV2` 第 470~520 行。

**验证**

| 场景 | 断言 |
|---|---|
| DB 挂 | 消息不丢，lag 增长；恢复后订单补齐 |
| Lua 后崩溃 | 12 秒后孤儿 trace 被清理，库存恢复 |
| DB 提交后崩溃 | 订单最终标记 CONSISTENT，不误判异常 |
| ACK 前崩溃 | 重投后订单仍 1 条 |

## 9.10 上线检查清单

**你的文件**

- 发布脚本/流水线
- `application-prod.yml`、SQL 迁移脚本、Kafka topic 配置
- 监控面板/告警规则

**现在**

- 没有上线检查表；升级涉及 Boot3、模块拆分、Kafka、Redis key 变更，靠记忆容易漏。
- 当前 Redis key 从 `seckill:order:` 改 `seckill:user:`，旧 key 不处理会两套并存；上线窗口先保留旧 key 以支持回滚，新版本稳定后再定向清理，禁止 `FLUSHDB`。

**改成**

上线前（T-1 天）：

| # | 检查项 | 证据 |
|---|---|---|
| 1 | 代码打 tag，记录 commit | `git tag` / `git rev-parse HEAD` |
| 2 | 生产库备份 | 备份文件 + 恢复演练记录 |
| 3 | 迁移脚本在副本库跑过 | 执行日志，耗时 |
| 4 | Redis 快照/AOF 开启 | `CONFIG GET appendonly`、最近 RDB 时间 |
| 5 | Kafka topic 已建、分区 >= 消费者数 | `--describe` |
| 6 | 配置项/密钥齐全 | 配置中心 diff |
| 7 | 新功能开关默认关闭 | 配置截图 |
| 8 | 连接池/线程池容量评估 | Hikari max、消费者并发 |
| 9 | 监控面板和告警 | 错误率、P99、Kafka lag、Redis 内存、回滚失败数 |
| 10 | 回滚 jar 已准备 | 上一版本产物路径 |

上线顺序：

1. 中间件（MySQL/Redis/Kafka）健康检查；
2. 执行**只增不删**的 DB 迁移（加列/加表/加索引，不 drop）；
3. 部署 1 个实例（canary），跑只读冒烟 + 聊天握手；
4. 打开秒杀/订阅/延迟/对账开关；
5. 跑一笔真实秒杀 + 取消；
6. 观察 10 分钟，再全量滚动；
7. 全量后跑冒烟脚本。

上线后 30 分钟重点看：

| 指标 | 健康值 | 异常处理 |
|---|---|---|
| HTTP 5xx | < 1% | 回滚或关开关 |
| 秒杀 P99 | 在预算内 | 查 Redis/Kafka |
| Kafka lag | 持续下降，最终 0 | 查消费者/DB |
| DB 连接池 | 无持续等待 | 查慢 SQL/连接泄漏 |
| Redis 内存/CPU | 平稳 | 查大 key/热 key |
| 订单数 vs 库存 | 一致 | 立即对账 |
| `tb_rollback_failure_log` | 0 新增 | 人工补偿 |
| 对账 `ABNORMAL` | 0 新增 | 查 trace/日志 |

**为什么**

- 这次升级同时动框架、模块、Redis key、Kafka，任何一项漏检都可能导致“能启动但下单错”。
- 只增不删的迁移让回滚可行；先 canary 再全量，把爆炸半径控制在一个实例。
- 监控是上线的一部分，不是上线后再说。

**参考 plus**

- 教程第 10.4、15 章。
- plus 的 topic 常量、application.yml、SQL。

**验证**

上线前在预发完整走一遍本清单；上线后把每项证据贴到发布记录里。

## 9.11 回滚检查清单

**你的文件**

- 发布流水线、上一版本 jar
- DB 迁移脚本（回滚部分）
- Kafka/Redis 运维脚本

**现在**

- 没有回滚预案；一旦新版本出问题，容易直接 `git reset` 或 `FLUSHALL`，把可恢复问题变成不可恢复。

**改成**

回滚触发条件（满足任一即回滚）：

- 5xx 连续 5 分钟 > 5%；
- 订单数与库存不一致，且对账无法在 10 分钟内收敛；
- 重复订单/超卖；
- Kafka lag 持续增长超过 10 分钟；
- 聊天大面积不可用，影响核心用户；
- 回滚失败日志持续新增。

回滚顺序（不要跳）：

1. **停流量/关开关**：先关秒杀、订阅、自动发券、延迟提醒、对账开关；聊天可保留。
2. **停新消费者**：停止新版本消费者，避免新旧代码同时处理同一 topic；记录当前 offset。
3. **回滚应用**：部署上一版本 jar，不改数据库。
4. **保留新表/新列**：旧代码不认新列没关系；不要 drop。
5. **Redis 不清空**：新 key 旧代码不认识，留着无害；`FLUSHALL/FLUSHDB` 会丢库存、登录态和排障证据。回滚时也**不要**删旧版 `seckill:order:*`，它是旧代码的一人一单集合；要清理旧 key，等新版本稳定、确认不再回滚后再做。
6. **Kafka 不删 topic**：消息保留，等修复后用新消费者补消费；不要 `--delete` topic。
7. **数据修复**：查回滚窗口内创建的订单，逐笔对账；必要时取消/退款。
8. **冒烟**：登录、商铺、券、秒杀、聊天各跑一遍。

绝对不要做：

- `DROP TABLE` / `DROP COLUMN` 作为“回滚”；
- `FLUSHALL` / `FLUSHDB` 生产 Redis；
- 删除 Kafka topic 或重置 offset 来“清干净”；
- 强推覆盖远程分支。

回滚后验证：

| 检查 | 期望 |
|---|---|
| 应用启动 | 上一版本正常启动 |
| 登录/商铺 | 正常 |
| 秒杀 | 能下单，库存不为负 |
| 聊天 | 握手/收发正常 |
| 订单/库存 | 对账一致 |
| Kafka lag | 不再增长 |

**为什么**

- 回滚的目标是“恢复服务”，不是“恢复代码仓库”；数据库和消息里的数据必须保留。
- 新旧消费者同时跑同一 topic 会重复处理；必须先停新消费者。
- Redis/Kafka 的数据是故障恢复的证据，清掉就查不清了。

**参考 plus**

- 教程第 15 章；plus 没有专门回滚脚本，本章按通用发布规范补齐。

**验证**

在预发做一次“假回滚”演练：部署新版本 → 触发一个可控错误 → 按清单回滚 → 跑冒烟；记录耗时和失败点。

## 9.12 最终验收标准

**你的文件**

- 本章 9.1~9.11 的测试代码、脚本、配置、发布/回滚记录。

**现在**

- 各节测试和检查表已经列出，但没有一个“能不能发布”的最终判定。

**改成**

发布前逐项确认，全部满足才允许上线：

- [ ] `mvn clean compile`、`test-compile`、`test`、`package` 全部成功。
- [ ] 单元测试覆盖订阅状态、延迟计算、等级规则、对账判定、聊天校验。
- [ ] 集成测试覆盖 Lua 原子扣减、订单/router/日志事务、自动发券、对账、延迟队列、聊天。
- [ ] E2E 冒烟覆盖登录、商铺、券、订阅、等级、秒杀、取消、聊天 REST。
- [ ] STOMP 双客户端 12 个用例通过。
- [ ] 秒杀并发测试无超卖、无重复、无负库存，Kafka lag 归零。
- [ ] 失败注入至少覆盖 Kafka 挂、重复消息、超时消息、Redis 挂、DB 挂、进程崩溃。
- [ ] 上线检查表逐项有证据。
- [ ] 回滚演练完成，且没有执行任何不可逆操作。

**为什么**

- 这份清单是发布门禁，不是学习清单；缺一项就说明对应风险没有被覆盖。
- 所有条目都能用命令/SQL/日志复现，避免“我觉得没问题”。

**参考 plus**

- 教程第 15 章；plus 没有正式门禁，本章按生产发布标准补齐。

**验证**

把清单作为 PR/发布单的检查项；由非作者本人复核一遍证据，确认没有“只打勾、没证据”的项。
