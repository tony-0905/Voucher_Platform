# 从 hm-dianping 到 hmdp-plus：后端升级实战教程

> 适用对象：当前 `D:\java-project\xaingmu\hm-dianping`（Spring Boot 2.6.2 / JDK8 / 单模块）升级到 `D:\java-project\xaingmu\hmdp-plus`（Spring Boot 3.5.4 / JDK17 / 多模块 + Kafka + ShardingSphere）。
>
> 说明：本教程只讲后端，不包含前端。教程中的代码是“对照参考”，不是要求你原样粘贴；每一段都标了源文件路径，方便你回到项目里核对。
>
> 核心原则：先让 plus 基座跑起来，再把你的业务/聊天反移植进去；不要在原单模块上逐项硬塞 plus。

---

## 目录

- [0. 先看结论](#0-先看结论)
- [1. 升级总览](#1-升级总览)
- [2. 工程骨架：单模块变多模块](#2-工程骨架单模块变多模块)
- [3. hmdp-common：公共基础](#3-hmdp-common公共基础)
- [4. hmdp-parameter：DTO/VO 与参数校验](#4-hmdp-parameterdtovo-与参数校验)
- [5. hmdp-redis-tool-framework：Redis 封装](#5-hmdp-redis-tool-frameworkredis-封装)
- [6. hmdp-redisson-framework：锁、布隆、幂等、延迟队列](#6-hmdp-redisson-framework锁布隆幂等延迟队列)
- [7. hmdp-id-generator-framework：雪花 ID](#7-hmdp-id-generator-framework雪花-id)
- [8. hmdp-sharding：分库分表](#8-hmdp-sharding分库分表)
- [9. hmdp-mq-framework：消息基础抽象](#9-hmdp-mq-framework消息基础抽象)
- [10. hmdp-core-service：配置、启动、SQL](#10-hmdp-core-service配置启动sql)
- [11. 业务迁移：从你的 Service 到 plus 的 Service](#11-业务迁移从你的-service-到-plus-的-service)
- [12. Kafka/MQ 深潜：把你缺的这块补齐](#12-kafkamq-深潜把你缺的这块补齐)
- [13. 一致性与对账](#13-一致性与对账)
- [14. 聊天后端迁移](#14-聊天后端迁移)
- [15. 测试、上线与学习顺序](#15-测试上线与学习顺序)
- [16. 附录：文件/接口/表/配置/错误码](#16-附录文件接口表配置错误码)

---

## 0. 先看结论

### 0.1 两条路线

| 路线 | 做法 | 优点 | 缺点 | 建议 |
|---|---|---|---|---|
| A | 以 `hmdp-plus` 为基座，把聊天/好友/你的业务改动反移植进去 | plus 全套能力直接可用；Kafka/分片/对账不用重写 | 原 `com.hmdp` 包会被替换；旧代码进 git 历史 | **推荐** |
| B | 在 `hm-dianping` 单模块上逐项移植 plus | 保留原包名/结构 | 等于把 plus 再抄一遍；Kafka/分片/延迟队列/对账都要自己排雷 | 只适合学习，不适合快速落地 |

本教程主线按 A 写；附录给 B 的对照表。

### 0.2 升级完成标准

1. `mvn -q -DskipTests compile` 通过。
2. 应用能连上 MySQL（`hmdp_0`/`hmdp_1`）、Redis、Kafka 并启动。
3. 原前端接口仍可用：登录、商铺、博客、关注、上传、聊天。
4. plus 新链路可用：秒杀令牌、限流、Lua 扣减、Kafka 落单、订单查询/取消、订阅、延迟提醒。
5. 聊天 STOMP 双端收发、未读、历史、好友校验可用。
6. 你能解释每条消息从“用户点击”到“订单落库”的完整路径。

### 0.3 版本矩阵

| 组件 | 你的项目 | plus | 备注 |
|---|---|---|---|
| JDK | 1.8 | 17 | Boot3 最低 17 |
| Spring Boot | 2.6.2 | 3.5.4 | `javax.*` → `jakarta.*` |
| MyBatis-Plus | 3.4.3 | 3.5.7（boot3 starter） | 包名/坐标变化 |
| Redisson | 3.13.6 | 3.52.0 | API 基本兼容 |
| MySQL 驱动 | 5.1.47 | `com.mysql:mysql-connector-j` | 8.x |
| Kafka | 无 | Spring Kafka + Kafka 3.9 | 本教程新增重点 |
| ShardingSphere | 无 | 5.3.2 | 需要 SnakeYAML 兼容补丁 |
| Redis | 已有 | 7.x | 端口/密码可配置 |

### 0.4 迁移顺序（不要跳）

1. 备份原仓库 → 2. 导入 plus 骨架 → 3. 起中间件 → 4. 跑通 plus 空业务 → 5. 迁数据库 → 6. 迁登录/商铺/券 → 7. 迁秒杀 + Kafka → 8. 迁聊天 → 9. 对账/测试。

---

## 1. 升级总览

### 1.1 目标架构

```mermaid
flowchart LR
  C[Controller] --> S[Service]
  S --> R[(Redis)]
  S --> D[(MySQL via ShardingSphere)]
  S --> K[Kafka]
  K --> KC[Consumer]
  KC --> D
  S --> L[Redisson Lock/Bloom/DelayQueue]
```

模块依赖：

```mermaid
flowchart TD
  core[hmdp-core-service] --> sharding[hmdp-sharding]
  core --> redis[hmdp-redis-framework]
  core --> rate[hmdp-redis-rate-limit-framework]
  core --> lock[hmdp-service-lock-framework]
  core --> bloom[hmdp-bloom-filter-framework]
  core --> repeat[hmdp-repeat-execute-limit-framework]
  core --> id[hmdp-id-generator-framework]
  core --> param[hmdp-parameter]
  core --> mqp[hmdp-mq-producer-framework]
  core --> mqc[hmdp-mq-consumer-framework]
  core --> delay[hmdp-service-delay-queue-framework]
  redis --> common[hmdp-common]
  rate --> redis
  lock --> common
  bloom --> common
  id --> common
  mqp --> common
  mqc --> common
```

### 1.2 你的代码 → plus 代码映射

| 你的文件 | plus 对应 | 动作 |
|---|---|---|
| `com.hmdp.HmDianPingApplication` | `org.javaup.HmDianPingApplication` | 替换启动类，保留 `@EnableAspectJAutoProxy(exposeProxy=true)` |
| `config/*` | `org.javaup.config.*` | 替换；补 Jackson/异常/分页 |
| `controller/*` | `org.javaup.controller.*` | 保留路径，补 plus 新接口 |
| `service/impl/UserServiceImpl` | `org.javaup.service.impl.UserServiceImpl` | 重写登录/用户拆分 |
| `service/impl/ShopServiceImpl` | `org.javaup.service.impl.ShopServiceImpl` | 重写缓存链路 |
| `service/impl/VoucherOrderServiceImpl` | `org.javaup.service.impl.VoucherOrderServiceImpl` | **重点：Redis Stream → Kafka** |
| `service/impl/VoucherServiceImpl` | `org.javaup.service.impl.VoucherServiceImpl` | 补订阅/库存/延迟提醒 |
| `service/impl/BlogServiceImpl` | `org.javaup.service.impl.BlogServiceImpl` | 修 feed、补评论 |
| `service/impl/FollowServiceImpl` | `org.javaup.service.impl.FollowServiceImpl` | 补好友方法 |
| `ws/*` + `ChatController` | 需新建 `org.javaup.chat.*` | 反移植 |
| `utils/CacheClient` | `org.javaup.utils.CacheClient` | 保留演示，主路径用 RedisCache |
| `utils/RedisIdWorker` | `SnowflakeIdGenerator` | 替换 |
| `utils/SimpleRedisLock` | `ServiceLockTool` / `@ServiceLock` | 删除 |

### 1.2.1 模块改造总清单（先看这张表再动手）

| 模块 | 你要动的文件 | 具体改动 | 为什么 |
|---|---|---|---|
| 根 `pom.xml` | `pom.xml` | 改成聚合 pom，加 8 个 module、Boot 3.5.4 BOM、JDK17、`flatten` | 单模块无法承载 plus 的框架拆分 |
| `hmdp-common` | `exception/*`、`enums/*`、`constant/*`、`core/SpringUtil`、`META-INF/spring.factories` | 从 plus 复制，补你的错误码 | 统一异常/枚举，跨模块复用 |
| `hmdp-parameter` | `dto/*`、`vo/*` | 把秒杀/订单/订阅 DTO 迁入，加 `@NotNull` | 入参校验前置，Controller 不写判空 |
| `hmdp-redis-tool-framework` | `RedisFrameWorkAutoConfig`、`RedisCacheAutoConfig`、`RedisCacheImpl`、`RedisKeyBuild`、`RedisKeyManage` | 复制；把 `StringRedisTemplate` 调用换成 `RedisCache` | 统一 key 前缀/序列化/TTL |
| `hmdp-redisson-framework` | `RedissonCommonAutoConfiguration`、`ServiceLock`、`BloomFilter`、`RepeatExecuteLimit`、`DelayQueue` | 复制；删你的 `RedissonConfig`、`SimpleRedisLock` | 锁类型/看门狗/布隆/延迟队列开箱即用 |
| `hmdp-id-generator-framework` | `SnowflakeIdGenerator`、`WorkAndDataCenterIdHandler`、`workAndDataCenterId.lua` | 复制；替换 `RedisIdWorker` | 分库分表后需要全局唯一 ID |
| `hmdp-sharding` | `shardingsphere.yaml`、`org/yaml/.../Representer.java` | 复制；改数据源；保留 SnakeYAML 补丁 | 分片 + Boot3 兼容 |
| `hmdp-mq-framework` | `MessageExtend`、`AbstractProducerHandler`、`AbstractConsumerHandler` | 复制；业务继承 | 统一消息信封/发送/消费钩子 |
| `hmdp-core-service` | `config/*`、`controller/*`、`service/impl/*`、`kafka/*`、`lua/*`、`resources/*` | 按第 10/11 章替换 | 业务主战场 |
| `sql/` + Docker | `hmdp_0.sql`、`hmdp_1.sql`、`docker-compose.yml` | 建双库、Redis、Kafka、topic | plus 运行前置 |
| 聊天 | `chat/*`、`ws/*`、`tb_chat_message` | 反移植 | 你独有的功能，plus 没有 |

### 1.3 一条请求的完整链路（升级后）

```text
POST /voucher-order/seckill/{id}
  → 登录拦截器（token → Redis）
  → 限流（IP/用户令牌桶）
  → 校验并消费访问令牌
  → 查券缓存（本地 Caffeine → Redis → 布隆 → 空值）
  → 校验时间/等级
  → Lua 原子扣库存 + 记录 trace + 一人一单
  → 发送 Kafka 消息（uuid/key/body）
  → 立即返回 orderId
  → Consumer 消费
      → 延迟检查（>10s 回滚）
      → DB 事务：查重、扣库存、写订单、写路由表、写对账日志
      → 清理订阅、Top 买家 +1
  → 前端轮询订单是否存在
```

---

## 2. 工程骨架：单模块变多模块

### 2.1 备份（先做）

```powershell
cd D:\java-project\xaingmu\hm-dianping
git switch -c backup/pre-plus
git add -A
git commit -m "chore: snapshot before plus upgrade"
git switch -c feature/plus-upgrade
```

> 旧代码不要直接删；先保留 `src/` 和 `pom.xml`，等 plus 基座编译通过再移除。

### 2.2 复制 plus 模块

从 `D:\java-project\xaingmu\hmdp-plus` 复制：

```text
pom.xml
hmdp-common/
hmdp-parameter/
hmdp-sharding/
hmdp-redis-tool-framework/
hmdp-redisson-framework/
hmdp-id-generator-framework/
hmdp-mq-framework/
hmdp-core-service/
sql/
LICENSE
```

排除：`target/`、`.idea/`、`logs/`、`hmdp-vue3/node_modules/`、`.git/`。

### 2.3 根 pom 怎么改

你的 `pom.xml` 是单模块 + `spring-boot-starter-parent 2.6.2`。plus 根 pom 是聚合 pom + `dependencyManagement` 导入 Boot BOM + `${revision}`。

关键变化：

```xml
<groupId>org.javaup</groupId>
<artifactId>hmdp-plus</artifactId>
<version>${revision}</version>
<packaging>pom</packaging>

<modules>
  <module>hmdp-common</module>
  <module>hmdp-parameter</module>
  <module>hmdp-sharding</module>
  <module>hmdp-redis-tool-framework</module>
  <module>hmdp-redisson-framework</module>
  <module>hmdp-id-generator-framework</module>
  <module>hmdp-mq-framework</module>
  <module>hmdp-core-service</module>
</modules>

<properties>
  <revision>0.0.1-SNAPSHOT</revision>
  <java.version>17</java.version>
  <spring-boot.version>3.5.4</spring-boot.version>
  <mybatis-plus.version>3.5.7</mybatis-plus.version>
  <redisson.version>3.52.0</redisson.version>
  <shardingsphere.version>5.3.2</shardingsphere.version>
  <snakeyaml.version>1.33</snakeyaml.version>
</properties>
```

为什么：

- `packaging=pom` 才能聚合子模块。
- Boot BOM 统一管理版本，子模块不写版本。
- `${revision}` + `flatten-maven-plugin` 让子模块继承同一版本。
- `snakeyaml 1.33` 是 ShardingSphere 5.3.2 的兼容补丁，不能用 Boot 默认的 2.x。

### 2.4 JDK17 / Boot3 / Jakarta

| 旧 | 新 | 原因 |
|---|---|---|
| `javax.annotation.Resource` | `jakarta.annotation.Resource` | Boot3 迁移到 Jakarta EE 9+ |
| `javax.servlet.*` | `jakarta.servlet.*` | 同上 |
| `javax.validation.*` | `jakarta.validation.*` | 同上 |
| `javax.websocket.*` | `jakarta.websocket.*` | 聊天原生 WS 如保留 |
| `com.mysql.jdbc.Driver` | `com.mysql.cj.jdbc.Driver` | MySQL 8 驱动 |
| `mybatis-plus-boot-starter` | `mybatis-plus-spring-boot3-starter` | Boot3 专用 starter |

全局替换后一定要 `mvn compile`，不要靠 IDE 自动导入。

### 2.5 自动装配：`spring.factories` 与 `AutoConfiguration.imports`

plus 的框架模块用两种机制：

- `META-INF/spring.factories`：注册 `ApplicationContextInitializer`（`SpringUtil`、`SpringEnvironment`）。
- `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`：注册自动配置类。

你的项目没有这些文件。复制模块时**不要漏掉 `src/main/resources/META-INF`**，否则 `RedisCache`、`ServiceLock`、`BloomFilter` 等 Bean 不会生效。

排查方法：

```bash
jar tf hmdp-redis-framework-*.jar | findstr META-INF
```

### 2.6 SnakeYAML `Representer` 补丁

`hmdp-sharding/src/main/java/org/yaml/snakeyaml/representer/Representer.java` 是 plus 作者为 ShardingSphere 5.3.2 + Boot3 写的同包名覆盖类。

- 不能删；
- 不能升级 SnakeYAML 到 2.x；
- 不要把它当成业务代码改。

### 2.7 包名策略

两种：

1. **保留 `org.javaup`**：复制即用，风险最低；聊天代码放 `org.javaup.chat`。
2. **全局改 `com.hmdp`**：用脚本替换 `org.javaup` → `com.hmdp`，同时改 `@MapperScan`、`@SpringBootApplication`、`type-aliases-package`、`AutoConfiguration.imports`、`log4j2.xml`。适合作为简历项目，但要在 plus 基座跑通后再做，单独一个 commit，编译不过就回滚。

### 2.8 验证

```bash
mvn -q -DskipTests compile
```

无输出即成功。注意：`compile` 不编译测试，测试代码要单独 `mvn test-compile`。

---

## 3. hmdp-common：公共基础

### 3.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `exception/BaseException.java` | 复制 | 统一异常基类，带 code/message |
| `exception/HmdpFrameException.java` | 复制 | 业务异常，Service 直接抛 |
| `exception/ArgumentException.java` | 复制 | 参数异常 |
| `enums/BaseCode.java` | 复制 + 补你的错误码 | 秒杀/订单/用户错误码 |
| `enums/OrderStatus.java` | 复制 | 订单状态：正常/取消 |
| `enums/LogType.java` | 复制 | 扣减/恢复 |
| `enums/BusinessType.java` | 复制 | 成功/失败/超时/取消 |
| `enums/ReconciliationStatus.java` | 复制 | 待处理/异常/不一致/一致 |
| `constant/Constant.java` | 复制 | topic 名、布隆名、延迟队列名 |
| `constant/DistributedLockConstants.java` | 复制 | 锁名常量 |
| `core/SpringUtil.java` | 复制 | 取 `prefix.distinction.name` |
| `environment/SpringEnvironment.java` | 复制 | 允许 Bean 覆盖 |
| `src/main/resources/META-INF/spring.factories` | 复制 | 注册 Initializer |

### 3.1 职责

`hmdp-common` 放：

- 统一异常：`BaseException`、`HmdpFrameException`、`ArgumentException`；
- 错误码：`BaseCode`；
- 枚举：`OrderStatus`、`LogType`、`BusinessType`、`ReconciliationStatus`、`VoucherStatus`、`SubscribeStatus`、`StockUpdateType`；
- 常量：`Constant`、`DistributedLockConstants`、`RepeatExecuteLimitConstants`；
- 工具：`SpringUtil`、`SpringEnvironment`、`DateUtils`。

### 3.2 你要迁什么

你的 `Result` 在 `com.hmdp.dto.Result`，plus 的 `Result` 在 `hmdp-core-service/org.javaup.dto.Result`，**不在 common**。common 只放“跨模块”的东西。

建议：

- 把 `Result`、`UserDTO`、`LoginFormDTO` 等放 `hmdp-parameter` 或 core-service 的 `dto`；
- 把业务异常/错误码放 common；
- 把 `RedisConstants` 留在 core-service（它依赖具体业务）。

### 3.3 为什么

- 多模块下，`common` 不能依赖业务模块；
- 统一异常让 `WebExceptionAdvice` 只处理一种类型；
- 统一错误码让前端/日志/监控有稳定契约。

### 3.4 关键代码

`HmdpFrameException`：

```java
public class HmdpFrameException extends BaseException {
    public HmdpFrameException(BaseCode baseCode) {
        super(baseCode.getCode(), baseCode.getMsg());
    }
    public HmdpFrameException(String message) {
        super(message);
    }
}
```

`BaseCode` 至少保留：

```java
SUCCESS(0, "成功"),
SECKILL_VOUCHER_NOT_EXIST(10001, "秒杀券不存在"),
SECKILL_VOUCHER_NOT_START(10002, "秒杀未开始"),
SECKILL_VOUCHER_END(10003, "秒杀已结束"),
SECKILL_VOUCHER_STOCK_NOT_ENOUGH(10004, "库存不足"),
SECKILL_VOUCHER_ORDER_EXIST(10005, "不能重复下单"),
VOUCHER_ORDER_EXIST(10006, "订单已存在"),
USER_NOT_EXIST(10007, "用户不存在")
```

### 3.5 验证

```bash
mvn -q -DskipTests compile -pl hmdp-common
```

---

## 4. hmdp-parameter：DTO/VO 与参数校验

### 4.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `pom.xml` | 新建模块 | 依赖 validation/hutool/fastjson |
| `dto/VoucherDto.java` | 从 core 迁入 | 建普通券入参 |
| `dto/SeckillVoucherDto.java` | 迁入 | 建秒杀券 |
| `dto/UpdateSeckillVoucherDto.java` | 迁入 | 改券信息 |
| `dto/UpdateSeckillVoucherStockDto.java` | 迁入 | 改库存 |
| `dto/GetSeckillVoucherDto.java` | 迁入 | 查券 |
| `dto/GetVoucherOrderDto.java` | 迁入 | 按 orderId 查 |
| `dto/GetVoucherOrderByVoucherIdDto.java` | 迁入 | 按券查订单 |
| `dto/CancelVoucherOrderDto.java` | 迁入 | 取消订单 |
| `dto/VoucherSubscribeDto.java` | 迁入 | 订阅/退订 |
| `dto/VoucherSubscribeBatchDto.java` | 迁入 | 批量查订阅状态 |
| `dto/DelayVoucherReminderDto.java` | 迁入 | 延迟提醒 |
| `vo/GetSubscribeStatusVo.java` | 迁入 | 订阅状态响应 |

### 4.1 职责

plus 把“接口入参/出参”单独放 `hmdp-parameter`：

```text
org.javaup.dto.*    请求 DTO
org.javaup.vo.*     响应 VO
```

你的项目 DTO 在 `com.hmdp.dto`，和 Controller 放一起。

### 4.2 怎么改

1. 新建 `hmdp-parameter` 模块，依赖 `spring-boot-starter-validation`、`hutool`、`fastjson`。
2. 把秒杀相关 DTO 迁过去：
   - `VoucherDto`
   - `SeckillVoucherDto`
   - `UpdateSeckillVoucherDto`
   - `UpdateSeckillVoucherStockDto`
   - `GetSeckillVoucherDto`
   - `VoucherOrderDto`
   - `GetVoucherOrderDto`
   - `CancelVoucherOrderDto`
   - `VoucherSubscribeDto`
   - `VoucherSubscribeBatchDto`
   - `DelayVoucherReminderDto`
3. 加 Jakarta 校验注解：

```java
public class CancelVoucherOrderDto {
    @NotNull(message = "voucherId不能为空")
    private Long voucherId;
}
```

4. Controller 加 `@Valid`：

```java
@PostMapping("/cancel")
public Result<Boolean> cancel(@Valid @RequestBody CancelVoucherOrderDto dto) { ... }
```

### 4.3 为什么

- DTO 与业务实现解耦，多个模块可复用；
- 校验前置，Service 不用重复判空；
- 统一错误消息，前端好处理。

---

## 5. hmdp-redis-tool-framework：Redis 封装

### 5.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `RedisFrameWorkAutoConfig.java` | 复制 | 提供两个 RedisTemplate |
| `RedisCacheAutoConfig.java` | 复制 | 注册 `redisCache` |
| `RedisCache.java` | 复制 | 统一 Redis 操作接口 |
| `RedisCacheImpl.java` | 复制 | 实现，带序列化/TTL |
| `RedisKeyBuild.java` | 复制 | 统一 `hmdp-` 前缀 |
| `RedisKeyManage.java` | 复制 + 补你的 key | 所有业务 key 枚举 |
| `RateLimitAutoConfiguration.java` | 复制 | 限流 Bean |
| `RedisRateLimitHandler.java` | 复制 | 令牌桶/滑动窗口 |
| `SeckillAccessTokenServiceImpl.java` | 复制 | 秒杀访问令牌 |
| `lua/tokenBucket.lua`、`rateLimitSliding.lua`、`seckill_access_token.lua` | 复制 | 原子限流/令牌 |

### 5.1 模块结构

```text
hmdp-redis-common-framework   公共 RedisTemplate 配置
hmdp-redis-framework          RedisCache / RedisKeyBuild / RedisKeyManage
hmdp-redis-rate-limit-framework  令牌桶/滑动窗口/访问令牌
```

### 5.2 核心 Bean

`RedisFrameWorkAutoConfig` 提供：

- `redisToolRedisTemplate`
- `redisToolStringRedisTemplate`（`@Primary`）

`RedisCacheAutoConfig` 提供：

- `redisCache`（`RedisCacheImpl`）

### 5.3 `RedisKeyBuild` 的前缀坑

```java
public static RedisKeyBuild createRedisKey(RedisKeyManage key, Object... args) {
    String relKey = String.format(key.getKey(), args);
    return new RedisKeyBuild(SpringUtil.getPrefixDistinctionName() + "-" + relKey);
}
```

`prefix.distinction.name` 默认 `hmdp`，所以：

```text
RedisKeyManage.CACHE_SHOP_KEY + id  → hmdp-cache:shop:{id}
```

你的 `ShopServiceImpl.update` 如果直接 `redis.delete("cache:shop:" + id)`，删不到真实 key。plus 里也有这个 bug，迁移时必须改成：

```java
stringRedisTemplate.delete(RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_KEY, id).getRelKey());
```

或者直接用 `redisCache.del(...)`。

### 5.4 从 `StringRedisTemplate` 迁移

| 你的写法 | plus 写法 | 原因 |
|---|---|---|
| `redis.opsForValue().set(k, v, ttl, unit)` | `redisCache.set(RedisKeyBuild..., v, ttl, unit)` | 统一序列化/前缀 |
| `redis.opsForHash().putAll` | `redisCache.putHash` / `putAllForHash` | 统一 API |
| `redis.opsForZSet().add` | `redisCache.addForSortedSet` | 统一 TTL/序列化 |
| `redis.opsForSet().add` | `redisCache.addForSet` | 同上 |
| `redis.delete(k)` | `redisCache.del(RedisKeyBuild...)` | 前缀正确 |

### 5.5 Key 规范

| 业务 | 枚举 | 实际 key |
|---|---|---|
| 商铺缓存 | `CACHE_SHOP_KEY` | `hmdp-cache:shop:{id}` |
| 商铺空值 | `CACHE_SHOP_KEY_NULL` | `hmdp-cache:shop_null:{id}` |
| 秒杀库存 | `SECKILL_STOCK_TAG_KEY` | `hmdp-seckill:stock:{voucherId}` |
| 秒杀用户 | `SECKILL_USER_TAG_KEY` | `hmdp-seckill:user:{voucherId}` |
| 秒杀券缓存 | `SECKILL_VOUCHER_TAG_KEY` | `hmdp-seckill:voucher:{voucherId}` |
| 访问令牌 | `SECKILL_ACCESS_TOKEN_TAG_KEY` | `hmdp-seckill:access:token:{voucherId}:{userId}` |
| 订阅 ZSet | `SECKILL_SUBSCRIBE_ZSET_TAG_KEY` | `hmdp-seckill:subscribe:zset:{voucherId}` |
| 登录 token | `LOGIN_USER_KEY` | `login:token:{token}`（注意：不走 RedisKeyBuild） |

> 登录 token 是历史遗留，不走前缀；聊天握手/拦截器要和它保持一致，否则读不到用户。

### 5.6 验证

```java
@SpringBootTest
class RedisCacheTest {
    @Resource RedisCache redisCache;
    @Test void setGet() {
        RedisKeyBuild key = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_KEY, 1L);
        redisCache.set(key, "x", 1, TimeUnit.MINUTES);
        assert "x".equals(redisCache.get(key, String.class));
    }
}
```

---

## 6. hmdp-redisson-framework：锁、布隆、幂等、延迟队列

### 6.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `RedissonCommonAutoConfiguration.java` | 复制 | RedissonClient + 锁信息 |
| `ServiceLock.java` | 复制 | 锁注解 |
| `ServiceLockAspect.java` | 复制 | AOP 拦截 |
| `ServiceLockTool.java` | 复制 | 命令式取锁 |
| `LockType.java` | 复制 | 重入/公平/读/写 |
| `BloomFilterAutoConfiguration.java` | 复制 | 布隆 Bean |
| `BloomFilterHandlerFactory.java` | 复制 | `get("shop")` |
| `BloomFilterHandler.java` | 复制 | add/contains |
| `RepeatExecuteLimit.java` | 复制 | 幂等注解 |
| `RepeatExecuteLimitAspect.java` | 复制 | 本地锁 + Redisson |
| `DelayQueueAutoConfig.java` | 复制 | 延迟队列 Bean |
| `DelayQueueContext.java` | 复制 | `sendMessage(topic, body, delay, unit)` |
| `ConsumerTask.java` | 复制 | 消费者接口 |

### 6.1 Redisson 配置

你的 `RedissonConfig` 硬编码 `redis://192.168.100.101:6379`。plus 用 `RedissonCommonAutoConfiguration` + `spring.data.redis.*`，并支持 `spring.redis.redisson.*` 线程池参数。

迁移时删掉硬编码，统一走 `application.yml`：

```yaml
spring:
  data:
    redis:
      host: localhost
      port: 6380
      database: 0
```

### 6.2 分布式锁

plus 把锁抽象成四种：

- `Reentrant`：可重入锁；
- `Fair`：公平锁；
- `Read`：读锁；
- `Write`：写锁。

注解：

```java
@ServiceLock(
    lockType = LockType.Write,
    name = "update_seckill_voucher_stock",
    keys = {"#voucherId"},
    waitTime = 10,
    timeUnit = TimeUnit.SECONDS
)
public void updateStock(Long voucherId) { ... }
```

命令式：

```java
RLock lock = serviceLockTool.getLock(LockType.Reentrant, "lock:shop:", new String[]{id});
lock.lock();
try { ... } finally { lock.unlock(); }
```

为什么替换你的 `SimpleRedisLock`：

- 你的 `SimpleRedisLock` 读 `unlock.lua`，实际文件名 `unLock.lua`，Linux 大小写敏感会挂；
- 没有看门狗自动续期；
- 没有公平/读写锁；
- 锁超时没有统一策略。

### 6.3 重复执行限制

```java
@RepeatExecuteLimit(name = "seckill_voucher_order", keys = {"#message.uuid"})
public boolean createVoucherOrder(MessageExtend<SeckillVoucherMessage> message) { ... }
```

注意：plus 的 `durationTime` 默认 0，成功标记不写，真正的幂等仍要靠 DB 唯一键/查重。教程第 12 章会讲怎么补。

### 6.4 布隆过滤器

```java
@Resource BloomFilterHandlerFactory factory;

factory.get("shop").add(String.valueOf(shopId));
boolean mightExist = factory.get("shop").contains(String.valueOf(shopId));
```

配置：

```yaml
bloom-filter:
  filters:
    shop:
      name: shop-id-bloom
      expected-insertions: 50000
      false-probability: 0.01
    voucher:
      name: voucher-id-bloom
      expected-insertions: 100000
      false-probability: 0.01
```

启动时 `BloomFilterDataInit` 会把 `tb_shop`/`tb_seckill_voucher` 全量灌入。新增数据时记得 `add`。

### 6.5 延迟队列

```java
@Resource DelayQueueContext delayQueueContext;

delayQueueContext.sendMessage(
    "h_delay_voucher_reminder",
    JSON.toJSONString(dto),
    2, TimeUnit.MINUTES
);
```

消费者实现 `ConsumerTask`：

```java
@Component
public class VoucherReminderTask implements ConsumerTask {
    @Override public String topic() { return "h_delay_voucher_reminder"; }
    @Override public void execute(String content) { ... }
}
```

底层是 Redisson `RDelayedQueue` + 5 个分片，不依赖 Kafka。

### 6.6 验证

- 两个线程同时 `tryLock`，只有一个成功；
- 布隆过滤器 `contains` 未添加的 ID 返回 false；
- 延迟队列 5 秒后收到消息。

---

## 7. hmdp-id-generator-framework：雪花 ID

### 7.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `IdGeneratorAutoConfig.java` | 复制 | 注册 `snowflakeIdGenerator` |
| `SnowflakeIdGenerator.java` | 复制 | `nextId()` |
| `WorkAndDataCenterIdHandler.java` | 复制 | 启动时分配 workerId |
| `WorkDataCenterId.java` | 复制 | 存放 workerId/datacenterId |
| `lua/workAndDataCenterId.lua` | 复制 | 原子分配 |
| `RedisIdWorker.java` | 删除/保留演示 | 用雪花替换 |

### 7.1 为什么换

你的 `RedisIdWorker` 用 Redis `INCR` 生成 `order:yyyyMMdd:seq`，适合单库；plus 分库分表后需要全局唯一、趋势递增的 64 位 ID，用雪花。

### 7.2 结构

- `SnowflakeIdGenerator`：生成 ID；
- `WorkAndDataCenterIdHandler`：用 Redis Lua 分配 workerId/datacenterId；
- `workAndDataCenterId.lua`：原子分配。

### 7.3 替换点

| 你的代码 | 替换为 |
|---|---|
| `RedisIdWorker.nextId("order")` | `snowflakeIdGenerator.nextId()` |
| `RedisIdWorker.nextId("chat")` | 同上 |
| 用户/券/订单 ID | 同上 |

### 7.4 Long 序列化（后端必须处理）

雪花 ID 是 19 位，JS `Number` 最大安全整数是 2^53-1。后端必须把 `Long` 序列化成字符串：

```java
builder.serializerByType(Long.class, ToStringSerializer.instance);
builder.serializerByType(Long.TYPE, ToStringSerializer.instance);
```

不要用 plus 默认的 `WRITE_NUMBERS_AS_STRINGS`，它会把库存/价格/点赞数也变字符串，前端做加法会变成字符串拼接。

---

## 8. hmdp-sharding：分库分表

### 8.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `pom.xml` | 复制 | `shardingsphere-jdbc-core:5.3.2` |
| `org/yaml/snakeyaml/representer/Representer.java` | 复制 | Boot3 兼容补丁，不能删 |
| `application.yml` | 改数据源 | 用 `ShardingSphereDriver` |
| `shardingsphere.yaml` | 改 IP/库名 | 本地 Docker 用 `localhost:3307` |
| `sql/hmdp_0.sql`、`hmdp_1.sql` | 导入 | 双库建表 |
| `entity/*` | 基本不改 | 继续用逻辑表名 |
| `mapper/*` | 基本不改 | 避免跨分片 join |

### 8.1 目标

plus 把以下表分片：

```text
tb_user
tb_user_info
tb_user_phone
tb_voucher
tb_seckill_voucher
tb_voucher_order
tb_voucher_order_router
tb_voucher_reconcile_log
```

其余表（shop/blog/follow/sign/chat）建议单表放 `ds_0`，避免广播表读写放大。

### 8.2 配置

`application.yml`：

```yaml
spring:
  datasource:
    driver-class-name: org.apache.shardingsphere.driver.ShardingSphereDriver
    url: jdbc:shardingsphere:classpath:shardingsphere.yaml
```

`shardingsphere.yaml` 关键段：

```yaml
dataSources:
  ds_0:
    dataSourceClassName: com.zaxxer.hikari.HikariDataSource
    driverClassName: com.mysql.cj.jdbc.Driver
    jdbcUrl: jdbc:mysql://localhost:3307/hmdp_0?...
    username: root
    password: root
  ds_1:
    dataSourceClassName: com.zaxxer.hikari.HikariDataSource
    driverClassName: com.mysql.cj.jdbc.Driver
    jdbcUrl: jdbc:mysql://localhost:3307/hmdp_1?...
    username: root
    password: root

rules:
  - !SHARDING
    tables:
      tb_user:
        actualDataNodes: ds_${0..1}.tb_user_${0..1}
        databaseStrategy:
          standard:
            shardingColumn: id
            shardingAlgorithmName: databaseUserMod
        tableStrategy:
          standard:
            shardingColumn: id
            shardingAlgorithmName: tableUserMod
    shardingAlgorithms:
      databaseUserMod:
        type: MOD
        props:
          sharding-count: 2
      tableUserMod:
        type: INLINE
        props:
          algorithm-expression: tb_user_${id.intdiv(2) % 2}
```

### 8.3 路由公式

以 `tb_user` 为例：

```text
库：id % 2
表：floor(id / 2) % 2
```

所以：

| id % 4 | 物理表 |
|---|---|
| 0 | `hmdp_0.tb_user_0` |
| 1 | `hmdp_1.tb_user_0` |
| 2 | `hmdp_0.tb_user_1` |
| 3 | `hmdp_1.tb_user_1` |

`tb_voucher_order`：

```text
库：user_id % 2
表：voucher_id % 2
```

`tb_user_info`：按 `user_id`；`tb_seckill_voucher`：按 `voucher_id`。

### 8.4 广播表 vs SINGLE

plus 用 `broadcastTables` 放 shop/blog/follow。广播表在 DML 时会写所有库，DQL 可能放大/重复。对内容表更稳的是 `!SINGLE`：

```yaml
rules:
  - !SINGLE
    tables:
      - ds_0.tb_shop
      - ds_0.tb_shop_type
      - ds_0.tb_blog
      - ds_0.tb_blog_comments
      - ds_0.tb_follow
      - ds_0.tb_sign
      - ds_0.tb_chat_message
```

> 先按 plus 原配置跑；如果商铺/博客查询重复或报错，再切 `!SINGLE`。

### 8.5 跨分片 join

plus 的 `VoucherMapper.xml` 有：

```sql
select v.*, sv.stock, sv.begin_time, sv.end_time
from tb_voucher v
left join tb_seckill_voucher sv on v.id = sv.voucher_id
where v.shop_id = #{shopId}
```

两张表都分片，`shop_id` 不是分片键，ShardingSphere 可能全路由。运行时若报错/慢，改成两次单表查询：

```java
List<Voucher> vouchers = voucherMapper.selectByShopId(shopId);
List<Long> ids = vouchers.stream().map(Voucher::getId).toList();
Map<Long, SeckillVoucher> map = seckillMapper.selectByVoucherIds(ids)
    .stream().collect(Collectors.toMap(SeckillVoucher::getVoucherId, v -> v));
```

### 8.6 数据迁移

旧库 `hmdp` → 新库 `hmdp_0/1`：

1. 用户/用户信息/手机号/券/秒杀券/订单按路由公式插入；
2. 商铺/博客/关注/签到复制到 `hmdp_0`；
3. 手机号表建议单表 `ds_0.tb_user_phone`，否则要复刻 Java `String.hashCode` 才能按 phone 分片；
4. 迁移后校验：

```sql
select count(*) from hmdp_0.tb_user_0;
select count(*) from hmdp_1.tb_user_0;
select count(*) from hmdp_0.tb_user_1;
select count(*) from hmdp_1.tb_user_1;
```

总数应等于旧库 `tb_user` 行数。

---

## 9. hmdp-mq-framework：消息基础抽象

### 9.0 文件级改动

| 文件 | 动作 | 说明 |
|---|---|---|
| `MessageExtend.java` | 复制 | 统一消息信封 |
| `AbstractProducerHandler.java` | 复制 | 发送/成功/失败钩子 |
| `AbstractConsumerHandler.java` | 复制 | 消费前/后/失败钩子 |
| `ConsumerAutoConfig.java` | 复制 | 消费端自动配置占位 |
| `pom.xml`（producer/consumer/common） | 复制 | spring-kafka 依赖在 core |

### 9.1 模块拆分

```text
hmdp-mq-common-framework     MessageExtend
hmdp-mq-producer-framework   AbstractProducerHandler
hmdp-mq-consumer-framework   AbstractConsumerHandler
```

### 9.2 `MessageExtend`

```java
public final class MessageExtend<T> {
    private T messageBody;
    private String key;
    private Map<String, String> headers;
    private String uuid = UUID.randomUUID().toString();
    private Date producerTime = new Date();
}
```

四个字段的用途：

- `messageBody`：业务载荷；
- `key`：Kafka 分区键，保证同一业务键进同一分区；
- `headers`：重试次数、DLQ 原因、traceId；
- `uuid`：消费端幂等键；
- `producerTime`：判断消息是否延迟。

### 9.3 生产端

```java
public abstract class AbstractProducerHandler<M extends MessageExtend<?>> {
    private final KafkaTemplate<String, M> kafkaTemplate;

    public CompletableFuture<SendResult<String, M>> sendMqMessage(String topic, M message) {
        return kafkaTemplate.send(topic, message).whenComplete((result, ex) -> {
            if (ex == null) afterSendSuccess(result);
            else afterSendFailure(topic, message, ex);
        });
    }
}
```

### 9.4 消费端

```java
public abstract class AbstractConsumerHandler<T> {
    public final void consume(MessageExtend<T> message) {
        if (!beforeConsume(message)) return;
        try {
            doConsume(message);
        } catch (Throwable t) {
            afterConsumeFailure(message, t);
            throw t;
        }
        afterConsumeSuccess(message);
    }
}
```

### 9.5 为什么

- 统一消息信封，业务只关心 `messageBody`；
- 发送成功/失败、消费前后都有钩子，方便埋点/回滚；
- 消费失败抛异常，交给 Spring Kafka 重试/DLQ。

---

## 10. hmdp-core-service：配置、启动、SQL

### 10.1 `application.yml`

关键段：

```yaml
server:
  port: 8081

spring:
  application:
    name: hmdp-plus
  datasource:
    driver-class-name: org.apache.shardingsphere.driver.ShardingSphereDriver
    url: jdbc:shardingsphere:classpath:shardingsphere.yaml
  data:
    redis:
      host: localhost
      port: 6380
      database: 0
  kafka:
    bootstrap-servers: localhost:9092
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

### 10.2 Kafka topic 预建

plus 代码没有 `KafkaAdmin/NewTopic`，topic 要提前建：

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_topic \
  --partitions 3 --replication-factor 1

kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_cache_invalidation_topic \
  --partitions 3 --replication-factor 1

kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic hmdp-seckill_voucher_cache_invalidation_topic.DLQ \
  --partitions 1 --replication-factor 1
```

### 10.3 Docker compose

```yaml
services:
  mysql:
    image: mysql:8.0
    ports: ["3307:3306"]
    environment:
      MYSQL_ROOT_PASSWORD: root
      TZ: Asia/Shanghai
    command: --sql-mode="NO_ENGINE_SUBSTITUTION"
    volumes:
      - ./docker/mysql-init:/docker-entrypoint-initdb.d

  redis:
    image: redis:7
    ports: ["6380:6379"]

  kafka:
    image: apache/kafka:3.9.0
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

### 10.4 启动检查

1. `docker compose ps` 三个服务 healthy；
2. `mysql -h127.0.0.1 -P3307 -uroot -proot -e "show databases"` 能看到 `hmdp_0/1`；
3. `redis-cli -p 6380 ping` 返回 PONG；
4. `kafka-topics.sh --list` 能看到 3 个 topic；
5. `mvn spring-boot:run` 启动无 `NoSuchBeanDefinition`/`YAMLException`。

---

## 11. 业务迁移：从你的 Service 到 plus 的 Service

### 11.1 用户/登录

你的 `UserServiceImpl`：

- `tb_user.phone` 直接查用户；
- 验证码写死 `898989`；
- `logout` 用单例 `login_key`，多用户会互相顶掉；
- `UserInfo` 主键是 `user_id`。

plus：

- `tb_user_phone` 存手机号 → userId；
- `tb_user_info` 独立 `id` + `user_id`；
- 雪花 ID；
- 登录 token Hash；
- `UserInfoServiceImpl.getByUserId`。

改法：

1. 建 `tb_user_phone`，登录先查手机号表，再 `getById(userPhone.getUserId())`。
2. 注册时同时写 `tb_user`、`tb_user_info`、`tb_user_phone`。
3. `logout(HttpServletRequest request)` 从 `authorization` 头取 token，删 `login:token:{token}`。
4. `GET /user/info/{id}` 改成按 `user_id` 查，不要用 `getById`。
5. 前端传的是用户 ID，不是 `user_info.id`。

关键代码：

```java
UserPhone userPhone = userPhoneService.lambdaQuery()
        .eq(UserPhone::getPhone, phone).one();
User user = userPhone == null
        ? createUserWithPhone(phone)
        : getById(userPhone.getUserId());
```

```java
@PostMapping("/logout")
public Result<Void> logout(HttpServletRequest request) {
    String token = request.getHeader("authorization");
    if (StrUtil.isNotBlank(token)) {
        stringRedisTemplate.delete(LOGIN_USER_KEY + token);
    }
    return Result.ok();
}
```

为什么：手机号表和用户表拆开后，登录不再按非分片键扫全部分片；`logout` 不再依赖单例字段。

### 11.2 商铺缓存

你的 `ShopServiceImpl` 只用 `CacheClient.queryWithPassThrough`。

plus 的主路径 `queryByIdV4`：

```text
Redis 缓存 → 布隆过滤器 → 空值缓存 → Redisson 锁 → 双重检查 → DB → 回填
```

改法：

1. 注入 `RedisCache`、`BloomFilterHandlerFactory`、`ServiceLockTool`。
2. 读缓存 `RedisKeyBuild.createRedisKey(CACHE_SHOP_KEY, id)`。
3. 布隆 `factory.get("shop").contains(id)`。
4. 空值 `CACHE_SHOP_KEY_NULL`。
5. 重建锁 `LOCK_SHOP_KEY`。
6. 更新时删正确的 key（带 `hmdp-` 前缀）。

为什么：解决穿透（布隆+空值）、击穿（锁+双重检查）、雪崩（TTL 打散可后续加）。

### 11.3 优惠券

plus 的 `VoucherServiceImpl`：

- `addVoucher`/`addSeckillVoucher`；
- `updateSeckillVoucher` / `updateSeckillVoucherStock` 加写锁；
- 库存变更同步 Redis；
- 库存增加时触发自动发券；
- 订阅/取消订阅/状态查询；
- 延迟提醒。

你的 `VoucherServiceImpl` 只有建券/列表。迁移时按接口补齐。

### 11.4 秒杀下单（核心）

你的链路：

```text
seckill.lua 扣库存 + 记录用户 + XADD stream.orders
后台线程 XREADGROUP
handleVoucherOrder → Redisson 锁 → 事务落库
XACK
```

问题：

- 没有 `XGROUP CREATE`，首次启动 `NOGROUP`；
- pending 分支 `XACK("s1", ...)` 流名错；
- 锁失败仍 ACK，丢单；
- pending 分支无锁、无事务；
- `proxy` 是单例可变字段；
- 消费者单线程，吞吐有限。

plus 链路：

```text
令牌 → 限流 → Lua 扣减 + trace log
→ Kafka send
→ Consumer 手动 ACK
→ DB 事务：查重、扣库存、写订单、写路由、写对账
→ 清理订阅/Top 买家
```

迁移步骤：

1. 删除 `VoucherOrderServiceImpl` 里的 `ExecutorService`、`VoucherOrderHandler`、`XREADGROUP`、`XACK`、`proxy`。
2. 保留/替换 Lua 为 `seckillVoucher.lua`，返回 JSON（code/beforeQty/changeQty/afterQty）。
3. 注入 `SeckillVoucherOperate`、`SeckillVoucherProducer`、`SnowflakeIdGenerator`。
4. `seckillVoucher` 方法：查券缓存 → 校验等级 → 生成 orderId/traceId → Lua → 发 Kafka → 返回 orderId。
5. 新建 `SeckillVoucherConsumer`，`@KafkaListener`，手动 ACK，调用 `createVoucherOrderV2`。
6. `createVoucherOrderV2` 里：查重、扣 DB 库存、写订单、写路由、写 Redis 订单缓存、写对账日志。
7. 失败回滚 Redis + 写对账日志。

为什么：Kafka 持久化、分区、消费组、手动 ACK、重试/DLQ 比 Redis Stream 更适合订单链路；Lua 保证 Redis 原子性；DB 事务保证落库一致性。

### 11.5 订单查询/取消

plus 新增：

- `POST /voucher-order/get/seckill/voucher/order-id`：按 orderId 查（先 Redis，再路由表）；
- `POST /voucher-order/get/seckill/voucher/order-id/by/voucher-id`：按券查用户订单；
- `POST /voucher-order/cancel`：取消订单、库存 +1、写恢复流水、回滚 Redis、清理订阅、Top 买家 -1、自动发券。

迁移时把这三个接口加到 `VoucherOrderController`，Service 按 plus 实现。

### 11.6 订阅/自动发券

Redis 结构：

- `seckill:subscribe:user:{voucherId}`：SET，订阅用户；
- `seckill:subscribe:zset:{voucherId}`：ZSet，score 为订阅时间；
- `seckill:subscribe:status:{voucherId}`：Hash，userId → 状态。

流程：

1. 用户订阅：写 SET/ZSet/Status，TTL 到券结束。
2. 库存增加/取消回流：取 ZSet 最早未购用户 → 校验等级 → Lua 扣减 → 发 Kafka（autoIssue=true）。
3. 消费成功：清理订阅 ZSet，发自动发券通知。

为什么用 ZSet：按订阅时间排序，先到先得；SET 用于幂等/去重。

### 11.7 延迟提醒

`VoucherServiceImpl.delayVoucherReminder` 调 `DelayQueueContext.sendMessage`，延迟到开抢前 2 分钟。

消费者 `ConsumerDelayedVoucherReminder`：

- 从等级 SET / 近 30 天 Top 买家构造人群；
- 去重（Redis key）；
- 发通知（plus 目前只打日志）。

迁移时保留 Redisson 延迟队列，不用 Kafka 延迟。

### 11.8 Top 买家/等级

- 订单成功：`seckill:shop:topbuyers:daily:{shopId}:{yyyyMMdd}` +1；
- 取消：-1；
- 等级：`seckill:user:level:{level}:members` SET；
- 秒杀前 `verifyUserLevel` 校验 `allowedLevels/minLevel`。

### 11.9 博客/关注/上传

- `BlogServiceImpl.saveBlog`：feed key 用 `follow.getUserId()`，不要用 `follow.getId()`；
- `followCommons` 返回 `List`，不要返回 `Stream`；
- 评论接口按需补；
- 上传目录改成配置项，别写死 `F:\...`；
- 后端加 `/imgs/**` 静态映射。

### 11.10 聊天后端

见第 14 章。

### 11.11 对账/补偿

见第 13 章。

---

## 12. Kafka/MQ 深潜：把你缺的这块补齐

> 这一章是给“只写过 Redis Stream、没系统用过 Kafka”的人准备的。先讲概念，再讲 plus 代码，最后做实验。

### 12.1 为什么需要 MQ

同步下单：

```text
请求 → 扣库存 → 写订单 → 返回
```

问题：DB 慢、峰值打满、失败一起失败。

异步下单：

```text
请求 → 扣 Redis → 发消息 → 返回 orderId
消费者 → 慢慢写 DB
```

好处：削峰、解耦、失败隔离、可重放。

你的 Redis Stream 已经是这个思路，但缺：

- 消费组初始化；
- 可靠 ACK/PEL 处理；
- 重试/DLQ；
- 分区/水平扩展；
- 运维工具。

### 12.2 Kafka 核心概念

| 概念 | 解释 | 在本项目中的对应 |
|---|---|---|
| broker | Kafka 服务节点 | `localhost:9092` |
| topic | 消息分类 | `hmdp-seckill_voucher_topic` |
| partition | topic 的分区，分区内有序 | 3 个分区 |
| offset | 消费者在分区中的位置 | 手动 ACK 后提交 |
| consumer group | 一组消费者共同消费 | `create_voucher_order` |
| rebalance | 消费者增减触发分区重分配 | 扩缩容时 |
| replica | 分区副本 | 单机 1 副本 |
| ISR | 与 leader 同步的副本 | `acks=all` 依赖 |
| retention | 消息保留时间 | 默认 7 天 |

顺序：**同一 partition 内有序，跨 partition 无序**。所以 key 要按业务选：订单按 `userId` 或 `voucherId`。

一条消息的生命周期：

```text
Producer.send(topic, key, value)
  → 按 key hash 选 partition
  → 写入 leader partition
  → follower 同步（ISR）
  → acks 满足后返回 offset
  → Consumer poll 到消息
  → 业务处理
  → 手动 ACK / 提交 offset
  → 保留到 retention 到期
```

三个容易混的点：

1. **offset 是分区级别的**，不是 topic 级别；同一个 group 在不同分区各有 offset。
2. **rebalance 会触发分区重新分配**，消费者数量超过分区数时，多出来的消费者空闲。
3. **acks=all 只保证写入 ISR**，不保证消费成功；消费成功要靠手动 ACK + 幂等。

### 12.3 Spring Kafka 配置

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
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

逐项解释：

- `acks=all`：所有 ISR 副本写入才确认，最可靠；
- `retries=5`：生产端重试；
- `enable.idempotence=true`：生产端幂等，避免重试重复；
- `max.in.flight.requests.per.connection=5`：配合幂等，保证重试顺序；
- `enable-auto-commit=false`：手动 ACK，处理成功才提交；
- `auto-offset-reset=latest`：新消费组从最新开始；
- `manual_immediate`：调用 `acknowledge()` 立即提交。

生产端/消费端 Bean 的常见写法：

```java
@Bean
public ProducerFactory<String, MessageExtend<?>> producerFactory() {
    Map<String, Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
    return new DefaultKafkaProducerFactory<>(props);
}

@Bean
public KafkaTemplate<String, MessageExtend<?>> kafkaTemplate() {
    return new KafkaTemplate<>(producerFactory());
}
```

序列化选择：

- `StringSerializer` + 手动 JSON：最可控，本项目用这种；
- `JsonSerializer`：自动加类型头，消费端要用 `JsonDeserializer` 并配置信任包；
- Avro/Protobuf：强 schema，适合跨团队，但本项目不需要。

> 本项目的 producer `value-serializer` 是 `JsonSerializer`，consumer `value-deserializer` 是 `StringDeserializer`：生产端把 `MessageExtend` 序列化成 JSON 字节，消费端按字符串收，再在 `AbstractConsumerHandler.convert` 里 `JSON.parseObject`。两端必须配套；如果一边改成对象反序列化，另一边也要改。

### 12.4 消息模型

```java
MessageExtend<SeckillVoucherMessage> message = MessageExtend.of(body);
message.setKey(String.valueOf(userId));
```

`SeckillVoucherMessage`：

```java
Long userId;
Long voucherId;
Long orderId;
Long traceId;
Integer beforeQty;
Integer changeQty;
Integer afterQty;
Boolean autoIssue;
```

为什么带 `before/change/after`：消费失败时能按原数量回滚 Redis，不用再查一次。

消息设计四条硬规则：

1. **必须有业务唯一键**：本项目是 `orderId`，幂等靠它；`uuid` 是消息级唯一键，用于去重/追踪。
2. **消息体只放“消费端独立完成业务”所需字段**：不要把整个实体塞进去，避免字段漂移。
3. **消息要可重放**：消费逻辑必须能对同一条消息执行多次而不改变结果。
4. **消息要可观测**：至少带 `uuid`、`orderId`、`userId`、`voucherId`、`traceId`，日志按这些字段串。

### 12.5 生产端可靠性

`AbstractProducerHandler.sendMqMessage` 是异步发送 + 回调。`SeckillVoucherProducer` 在 `afterSendFailure` 里回滚 Redis。

`AbstractProducerHandler` 的关键方法（plus 源码）：

```java
public final CompletableFuture<SendResult<String, M>> sendMqMessage(String topic, M message) {
    Assert.hasText(topic, "topic must not be blank");
    Assert.notNull(message, "message must not be null");
    CompletableFuture<SendResult<String, M>> future = kafkaTemplate.send(topic, message);
    return future.whenComplete((result, throwable) -> {
        if (throwable == null) afterSendSuccess(result);
        else afterSendFailure(topic, message, throwable);
    });
}
```

`SeckillVoucherProducer.afterSendFailure`：

```java
@Override
protected void afterSendFailure(String topic, MessageExtend<SeckillVoucherMessage> message, Throwable t) {
    super.afterSendFailure(topic, message, t);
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
}
```

这一段解决的问题：Kafka 明确发送失败时，把 Redis 已扣的库存/已购标记回滚。

它没解决的问题：**发送是异步的，接口已经返回 orderId**。如果进程在“Redis 扣减成功、Kafka 未发送成功”之间崩溃，回调不会执行，消息就丢了。

失败矩阵：

| 失败点 | Redis | Kafka | DB | 结果 |
|---|---|---|---|---|
| Lua 失败 | 未扣 | 未发 | 无 | 直接返回错误 |
| Lua 成功，send 抛异常 | 已扣 | 未发 | 无 | afterSendFailure 回滚 |
| Lua 成功，进程崩溃 | 已扣 | 未发 | 无 | **丢消息，需对账** |
| send 成功，消费失败 | 已扣 | 已发 | 无 | 重试/DLQ/回滚 |
| 消费成功，ACK 失败 | 已扣 | 已发 | 有 | 重投，靠幂等 |

工程解法：Outbox/本地消息表。

```sql
CREATE TABLE tb_outbox (
  id BIGINT PRIMARY KEY,
  message_id VARCHAR(64) NOT NULL,
  topic VARCHAR(128) NOT NULL,
  payload TEXT NOT NULL,
  status TINYINT NOT NULL DEFAULT 0, -- 0待发送 1已发送 2失败
  retry_count INT NOT NULL DEFAULT 0,
  next_retry_time DATETIME,
  create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_message_id (message_id)
);
```

流程：

1. 业务事务里写 `tb_outbox`（和订单/扣减记录同事务）；
2. 定时任务扫 `status=0`，发送 Kafka；
3. 成功改 `status=1`，失败 `retry_count+1`、`next_retry_time` 退避；
4. 超过阈值告警/人工。

plus 目前没实现 Outbox，只做了发送失败回滚；教程这里给出补强方案。

### 12.6 消费端可靠性

`SeckillVoucherConsumer`：

```java
@KafkaListener(topics = "hmdp-seckill_voucher_topic")
public void onMessage(String value, @Headers Map<String,Object> headers,
                      @Header(KafkaHeaders.RECEIVED_KEY) String key,
                      Acknowledgment ack) {
    consumeRaw(value, key, headers);
    ack.acknowledge();
}
```

`AbstractConsumerHandler.consume`：

```java
if (!beforeConsume(message)) return;
try {
    doConsume(message);
} catch (Throwable t) {
    afterConsumeFailure(message, t);
    throw t;
}
afterConsumeSuccess(message);
```

关键：**只有 `doConsume` 成功才 ACK**。抛异常就不 ACK，Kafka 会重投。

幂等三层：

1. DB 唯一键：`(user_id, voucher_id)` 或订单 ID；
2. `tb_voucher_reconcile_log.message_id` 唯一；
3. Redis `SETNX` / `@RepeatExecuteLimit`。

plus 的 `createVoucherOrderV2` 先查订单，再扣库存；DB 查重是最后防线。

把 `SeckillVoucherConsumer` 的四个钩子拆开看：

```java
@Override
protected Boolean beforeConsume(MessageExtend<SeckillVoucherMessage> message) {
    long delay = System.currentTimeMillis() - message.getProducerTime().getTime();
    if (delay > 10_000) {
        // 延迟超过 10 秒：回滚 Redis，写对账日志，返回 false 丢弃
        return false;
    }
    return true;
}

@Override
protected void doConsume(MessageExtend<SeckillVoucherMessage> message) {
    voucherOrderService.createVoucherOrderV2(message);
}

@Override
protected void afterConsumeSuccess(MessageExtend<SeckillVoucherMessage> message) {
    // 清理订阅 ZSet、Top 买家 +1、自动发券通知
}

@Override
protected void afterConsumeFailure(MessageExtend<SeckillVoucherMessage> message, Throwable t) {
    // 回滚 Redis、写对账日志
}
```

为什么要判延迟：Kafka 消息可能因为消费积压/重启延迟很久；一个 10 秒前的秒杀消息如果现在才落单，库存和活动状态可能已经变了，所以 plus 选择“延迟即回滚”。

幂等落点要分三层：

| 层 | 做法 | 作用 |
|---|---|---|
| 消息层 | `message.uuid` + 去重表 | 防止同一条消息重复消费 |
| 业务层 | `(user_id, voucher_id)` 唯一键/查重 | 防止同一用户重复下单 |
| 状态层 | 订单状态机 | 防止取消后又被旧消息改回正常 |

`createVoucherOrderV2` 里还写了订单路由表：

```java
VoucherOrderRouter router = new VoucherOrderRouter();
router.setId(snowflakeIdGenerator.nextId());
router.setOrderId(voucherOrder.getId());
router.setUserId(userId);
router.setVoucherId(voucherOrder.getVoucherId());
voucherOrderRouterService.save(router);
```

为什么：订单表按 `user_id`/`voucher_id` 分片，按 `orderId` 查不到；路由表按 `order_id` 分片，专门解决“用户拿着 orderId 查订单”的问题。

### 12.7 重试与死信

生产端：

- `retries` + 幂等 + 退避；
- 超过次数进 DLQ（plus 的缓存失效生产者有实现）。

消费端：

- `DefaultErrorHandler` + `ExponentialBackOff`；
- 不可重试异常直接进 DLQ；
- DLQ 消费者只记录/告警，人工重放。

示例：

```java
@Bean
public DefaultErrorHandler errorHandler(KafkaTemplate<String, String> template) {
    DeadLetterPublishingRecoverer recoverer =
        new DeadLetterPublishingRecoverer(template,
            (record, ex) -> new TopicPartition(record.topic() + ".DLQ", record.partition()));
    return new DefaultErrorHandler(recoverer, new ExponentialBackOff(500, 2.0, 5000));
}
```

plus 的缓存失效生产者 `SeckillVoucherInvalidationProducer` 已经有一套“生产端重试 + DLQ”：

```java
@Override
protected void afterSendFailure(String topic, MessageExtend<SeckillVoucherInvalidationMessage> message, Throwable t) {
    int retryCount = parseRetryCount(message);
    if (retryCount < retryMaxAttempts) {
        long backoff = Math.min(initialBackoffMillis * (1L << retryCount), maxBackoffMillis);
        message.getHeaders().put("retryCount", String.valueOf(retryCount + 1));
        sleepQuietly(backoff);
        sendRecord(topic, message);
        return;
    }
    sendToDlq(topic, message.getMessageBody(), "send failed: " + t.getMessage());
}
```

注意：这是**生产端**重试，不是消费端重试。订单 topic 的消费端重试要单独配 `DefaultErrorHandler`/`@RetryableTopic`。

订单 DLQ 的最小方案：

1. `@KafkaListener` 里让异常抛出；
2. 配 `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`；
3. DLQ topic：`hmdp-seckill_voucher_topic.DLQ`；
4. DLQ 消费者只做“落库/告警/人工重放”，不要自动回主 topic，避免死循环。

### 12.8 延迟消息

Kafka 没有原生延迟。不要用 `Thread.sleep` 卡消费者。

plus 的做法：

- 开抢提醒：Redisson `RDelayedQueue`；
- 订单超时：目前没实现，建议延迟 topic + 定时扫描，或 RocketMQ 延迟级别。

### 12.9 顺序与重复

- key 用 `userId`，同一用户订单进同一分区；
- 消费端按 `orderId` 幂等；
- 旧消息覆盖新状态：加版本号/状态机，只允许合法迁移。

### 12.10 事务与一致性

DB 事务和 Kafka 发送不是原子的。三种方案：

1. 先发 Kafka 再写 DB：消息可能先到，消费时 DB 没数据；
2. 先写 DB 再发 Kafka：发送失败，DB 有数据但没消息；
3. Outbox：同事务写消息表，异步投递（推荐）。

plus 用“Redis 扣减 + Kafka + DB 落库 + 对账日志”做最终一致，但没有 Outbox；教程第 13 章补。

### 12.11 从 Redis Stream 迁移

概念映射：

| Redis Stream | Kafka |
|---|---|
| `XADD stream.orders` | `kafkaTemplate.send(topic, message)` |
| `XGROUP CREATE` | 消费者组自动创建/`group-id` |
| `XREADGROUP` | `@KafkaListener` |
| `XACK` | `Acknowledgment.acknowledge()` |
| PEL | 未 ACK 消息 + 重试/DLQ |
| `XPENDING` | `kafka-consumer-groups.sh --describe` |

改造 `VoucherOrderServiceImpl`：

1. 删除 `ExecutorService`、`VoucherOrderHandler`、`XREADGROUP`、`XACK`、`proxy`。
2. 注入 `SeckillVoucherProducer`。
3. `seckillVoucher` 里 Lua 成功后 `producer.sendPayload(topic, message)`。
4. 新建 `SeckillVoucherConsumer`，调用 `createVoucherOrderV2`。
5. 删除 `stream.orders` 相关 Redis key/初始化。

旧代码（你的项目，节选）：

```java
// 生产者
Long result = redis.execute(SECKILL_SCRIP, Collections.emptyList(),
        voucherId.toString(), userId.toString(), String.valueOf(orderId));
if (result != 0) return Result.fail(...);

// 消费者线程
List<MapRecord<String,Object,Object>> list = redis.opsForStream().read(
    Consumer.from("g1","c1"),
    StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
    StreamOffset.create("stream.orders", ReadOffset.lastConsumed())
);
VoucherOrder order = BeanUtil.fillBeanWithMap(record.getValue(), new VoucherOrder(), true);
handleVoucherOrder(order);
redis.opsForStream().acknowledge("stream.orders","g1",record.getId());
```

新代码（plus 风格，节选）：

```java
// 生产者：Lua 成功后发 Kafka
SeckillVoucherDomain domain = seckillVoucherOperate.execute(keys, args);
if (!domain.getCode().equals(BaseCode.SUCCESS.getCode())) {
    throw new HmdpFrameException(BaseCode.getRc(domain.getCode()));
}
SeckillVoucherMessage body = new SeckillVoucherMessage(
    userId, voucherId, orderId, traceId,
    domain.getBeforeQty(), domain.getDeductQty(), domain.getAfterQty(), false
);
seckillVoucherProducer.sendPayload(
    SpringUtil.getPrefixDistinctionName() + "-seckill_voucher_topic",
    body
);
return Result.ok(orderId);

// 消费者：手动 ACK
@KafkaListener(topics = "${prefix.distinction.name:hmdp}-seckill_voucher_topic")
public void onMessage(String value, @Headers Map<String,Object> headers,
                      @Header(KafkaHeaders.RECEIVED_KEY) String key,
                      Acknowledgment ack) {
    consumeRaw(value, key, headers);
    ack.acknowledge();
}
```

迁移时最容易漏的三件事：

1. **删掉 `XGROUP CREATE`/`stream.orders` 初始化**，否则 Redis 里会残留旧数据；
2. **不要再启动后台消费线程**，否则会和 Kafka 消费者重复消费；
3. **`createVoucherOrder` 改为 `createVoucherOrderV2`**，入参从 `VoucherOrder` 变成 `MessageExtend<SeckillVoucherMessage>`，事务里要查重/扣库存/写路由/写对账。

### 12.12 运维与观测

```bash
# 列出 topic
kafka-topics.sh --bootstrap-server localhost:9092 --list

# 查看消费组 lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group create_voucher_order

# 控制台消费
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic --from-beginning
```

指标：发送成功率、消费成功率、重试次数、DLQ 积压、端到端耗时。

日志：每条消息带 `uuid`/`orderId`/`traceId`，方便串联。

### 12.13 六个实验

实验 1：生产/消费

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic
# 输入一条 JSON，例如：
{"messageBody":{"userId":1,"voucherId":10,"orderId":1001},"uuid":"test-1","key":"1"}

kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic hmdp-seckill_voucher_topic --from-beginning
```

预期：消费者打印消息；`kafka-consumer-groups.sh --describe` 能看到 offset。

实验 2：手动 ACK

在 `doConsume` 里临时抛 `RuntimeException`，发一条消息，观察：

- 日志出现重试；
- `kafka-consumer-groups.sh --describe` 的 `CURRENT-OFFSET` 不前进；
- 恢复代码后消息被重新消费。

实验 3：幂等

用同一个 `uuid`/`orderId` 发两次；预期 DB 只有一条订单，第二次被查重/唯一键拦截。

实验 4：DLQ

让消费者连续失败超过重试阈值；预期消息进入 `hmdp-seckill_voucher_topic.DLQ`，主 topic 的 lag 不再增长。

实验 5：Broker 挂

```bash
docker compose stop kafka
```

调用秒杀接口；预期接口返回 orderId，但 `afterSendFailure` 回滚 Redis，日志有发送失败。恢复 Kafka 后确认库存/已购集合一致。

实验 6：延迟

手动构造一条 `producerTime` 为 20 秒前的消息；预期 `beforeConsume` 返回 false，Redis 回滚，`tb_voucher_reconcile_log` 多一条 `BusinessType.TIMEOUT` 记录。

每个实验都要记录：topic、partition、offset、group、lag、DB 行数、Redis 库存、对账日志条数。

---

## 13. 一致性与对账

### 13.1 三张表

- `tb_voucher_order`：订单；
- `tb_voucher_order_router`：订单路由（orderId → userId/voucherId），解决分片后按 orderId 查不到；
- `tb_voucher_reconcile_log`：对账日志（扣减/恢复、前后库存、traceId、messageId）。

### 13.2 状态机

```text
Redis 扣减成功
  → Kafka 发送成功
  → DB 订单创建成功
  → 对账一致

任一步失败：
  → 回滚 Redis
  → 写对账日志
  → 定时任务扫描补偿
```

### 13.3 对账任务

`ReconciliationTaskServiceImpl`：

- 扫 Redis trace log；
- 扫待处理订单；
- 比对订单/日志数量；
- 不一致标记 `ABNORMAL`；
- 删 Redis 库存触发重建。

注意：plus 的时间条件 `create_time <= now + 2min` 几乎选中全部，建议改成 `<= now - 2min`；并且加 `@Scheduled`。

### 13.4 失败矩阵

| 场景 | Redis | DB | 处理 |
|---|---|---|---|
| 扣减成功，发送失败 | 已扣 | 无单 | 回滚 Redis + 日志 |
| 发送成功，消费失败 | 已扣 | 无单 | 重试；超限 DLQ + 回滚 |
| 消费成功，ACK 失败 | 已扣 | 有单 | 重投，靠幂等 |
| 重复消费 | 已扣 | 有单 | 查重/唯一键 |
| 取消订单 | 回滚 | 状态改 | 库存 +1 + 日志 |

---

## 14. 聊天后端迁移

### 14.1 要迁的类

```text
ChatMessage
ChatMessageMapper
IChatMessageService / ChatMessageServiceImpl
ChatFriendDTO / ChatMessageDTO / ChatSendDTO / ChatUnreadDTO
ChatController
ChatWsController
AuthHandshakeInterceptor
ChatHandshakeHandler
ChatConnectListener
OnlineUserRegistry
StompPrincipal
WebsocketConfig
```

### 14.2 表

```sql
CREATE TABLE IF NOT EXISTS tb_chat_message (
  id BIGINT NOT NULL,
  from_id BIGINT NOT NULL,
  to_id BIGINT NOT NULL,
  content VARCHAR(500) NOT NULL,
  status TINYINT NOT NULL DEFAULT 0,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_from_to_id (from_id, to_id, id),
  KEY idx_to_from_id (to_id, from_id, id),
  KEY idx_to_status (to_id, status)
);
```

放 `ds_0` 单表，不要进分片。

### 14.3 配置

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
        registry.enableSimpleBroker("/queue", "/topic");
        registry.setApplicationDestinationPrefixes("/app");
        registry.setUserDestinationPrefix("/user");
    }
}
```

### 14.4 好友校验

`ChatMessageServiceImpl.sendMessage` 和 `listHistory` 都要校验：

```java
if (!followService.isFriend(fromId, toId)) {
    throw new ChatException("你们还不是好友");
}
```

`FollowMapper` 加：

```sql
select follow_user_id from tb_follow
where user_id = #{userId}
  and follow_user_id in (
    select user_id from tb_follow where follow_user_id = #{userId}
  )
```

### 14.5 为什么

- 聊天是单机内存在线状态，多实例会失真；先接受这个限制；
- 历史消息必须校验好友，否则越权；
- 消息 ID 用雪花并序列化成字符串。

---

## 15. 测试、上线与学习顺序

### 15.1 编译

```bash
mvn -q -DskipTests compile
mvn -q -DskipTests test-compile
```

### 15.2 启动

```bash
docker compose up -d
mvn -pl hmdp-core-service spring-boot:run
```

### 15.3 冒烟

```bash
curl -X POST "http://localhost:8081/user/code?phone=13900000001"
curl -X POST "http://localhost:8081/user/login" \
  -H "Content-Type: application/json" \
  -d '{"phone":"13900000001","code":"898989"}'
curl "http://localhost:8081/shop-type/list"
curl "http://localhost:8081/shop/1"
```

### 15.4 秒杀验证

1. 建券/秒杀券；
2. 领 token；
3. 带 token 下单；
4. 轮询订单；
5. 查 DB/Redis/Kafka lag。

### 15.5 聊天验证

用任意 STOMP 客户端连接：

```text
ws://localhost:8081/ws?token={登录token}
```

订阅：

```text
/user/queue/messages
/user/queue/ack
/user/queue/errors
```

发送：

```text
/app/chat.send
{"toId":"对方用户id","content":"hello","tempId":"t1"}
```

验证点：对方实时收到、发送方收到 ack、`/chat/unread` 增加、`PUT /chat/read/{friendId}` 后未读清零。

### 15.6 学习顺序

1. 先跑通 plus 空业务（第 2/10 章）；
2. 再学 Redis/Redisson（第 5/6 章）；
3. 再学 MQ（第 12 章），这是最难的；
4. 最后迁业务（第 11 章）和聊天（第 14 章）。

---

## 16. 附录：文件/接口/表/配置/错误码

### 16.1 文件映射

| 你的文件 | plus 文件 | 动作 |
|---|---|---|
| `pom.xml` | `hmdp-plus/pom.xml` | 替换为聚合 pom |
| `src/main/java/com/hmdp/**` | `hmdp-core-service/src/main/java/org/javaup/**` | 按模块迁 |
| `src/main/resources/application.yaml` | `hmdp-core-service/src/main/resources/application.yml` | 重写 |
| `src/main/resources/seckill.lua` | `src/main/resources/lua/seckillVoucher.lua` | 替换 |
| `src/main/resources/unLock.lua` | 删除 | 用 Redisson |
| `src/main/resources/db/hmdp.sql` | `sql/hmdp_0.sql`/`hmdp_1.sql` | 拆分 + 迁移 |

### 16.2 接口对照

| 你的接口 | plus 接口 | 变化 |
|---|---|---|
| `POST /voucher-order/seckill/{id}` | 先 `GET /voucher-order/seckill/token/{id}`，再 `POST ...?accessToken=` | 两步 |
| 无 | `POST /voucher-order/get/seckill/voucher/order-id` | 查订单 |
| 无 | `POST /voucher-order/cancel` | 取消 |
| 无 | `/voucher/subscribe` 等 | 订阅 |
| `/chat/**` | 需反移植 | 保留 |

### 16.3 表对照

| 旧表 | 新表 | 变化 |
|---|---|---|
| `tb_user` | `tb_user_0/1` | 分片，phone 保留 |
| `tb_user_info` | `tb_user_info_0/1` | 新增 id，按 user_id |
| 无 | `tb_user_phone_0/1` | 手机号表 |
| `tb_voucher` | `tb_voucher_0/1` | 分片 |
| `tb_seckill_voucher` | `tb_seckill_voucher_0/1` | 新增 id/init_stock/levels |
| `tb_voucher_order` | `tb_voucher_order_0/1` | 新增 status/reconcile |
| 无 | `tb_voucher_order_router_0/1` | 路由 |
| 无 | `tb_voucher_reconcile_log_0/1` | 对账 |
| 无 | `tb_chat_message` | 聊天 |

### 16.4 常见错误

| 错误 | 原因 | 解决 |
|---|---|---|
| `NoSuchBeanDefinition: RedisCache` | 自动装配 imports 没复制 | 补 `META-INF/spring/...imports` |
| `javax.servlet` 找不到 | 没改 Jakarta | 全局替换 |
| `YAMLException` | SnakeYAML 2.x | 用 plus 的 `Representer` + 1.33 |
| `NOGROUP` | Redis Stream 没建组 | 迁到 Kafka 后不会再出现 |
| `Topic not found` | 没预建 topic | 用命令建 |
| `TooManyResultsException` | 分片表按非分片键查 | 用路由键/改成单表 |
| 缓存删不掉 | key 少了 `hmdp-` 前缀 | 用 `RedisKeyBuild` |
| 订单不落库 | Kafka 未启动/消费异常 | 看 lag/日志/DLQ |
| 重复下单 | 幂等没做 | DB 唯一键 + messageId |

### 16.5 学习检查表

- [ ] 能画出 Boot3 多模块依赖图
- [ ] 能解释 `RedisKeyBuild` 前缀
- [ ] 能说出四种锁的使用场景
- [ ] 能解释布隆过滤器为什么不能删除
- [ ] 能解释雪花 ID 的 workerId 怎么分配
- [ ] 能解释 ShardingSphere 的路由公式
- [ ] 能解释 Kafka 的 topic/partition/offset/group
- [ ] 能解释 acks/幂等/手动 ACK
- [ ] 能解释重试/DLQ/Outbox
- [ ] 能独立完成 6 个 MQ 实验
- [ ] 能跑通聊天 E2E

---

> 教程结束。下一步建议：先按第 2、10 章把 plus 基座跑起来，再按第 12 章做 MQ 实验，最后迁业务和聊天。不要一上来改 `VoucherOrderServiceImpl`。
