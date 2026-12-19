# hm-dianping（Voucher_Platform）

基于 Spring Boot 3 的点评 / 优惠券秒杀平台后端，在经典黑马点评项目基础上升级了分库分表、Redis 缓存与秒杀可靠性。

## 技术栈

- Java 17、Spring Boot 3.5.4、Maven
- MyBatis-Plus 3.5.7、MySQL、ShardingSphere 5.5.3（2 库 4 表分片）
- Redis、Redisson、Lua 脚本、Bloom 过滤器
- Kafka（秒杀异步下单）、WebSocket/STOMP（聊天）
- Hutool

## 模块

| 模块 | 说明 |
|---|---|
| `hm-dianping-common` | 通用常量、枚举、DTO 等 |
| `hm-dianping-framework` | 基础设施：Redis、Redisson、分布式锁、ID 生成、配置 |
| `hm-dianping-service` | 业务实现：用户、商铺、博客、关注、聊天、优惠券秒杀、订单、对账任务 |
| `hm-dianping-web` | 启动类、Controller、配置文件与 SQL |

## 主要功能

- 用户登录、商铺类型 / 商铺详情缓存（缓存穿透、击穿、雪崩处理）
- 探店博客、点赞、关注、好友聊天
- 优惠券秒杀：Lua 扣减库存 + 请求令牌 + 固定窗口限流
- Kafka 异步下单：直发消息、发送失败回调回滚 Redis、消费端手动 ACK、幂等建单、超时回滚
- 订单查询、取消、Redisson 延迟取消 + DB 超时兜底扫描
- 定时对账任务：处理 Redis 已扣减但 DB 无订单的脏数据
- 分库分表、雪花 ID、优雅停机

## 本地运行

1. 准备 MySQL、Redis、Kafka，并建好数据库（2 个分库、对应分表，参考 `hm-dianping-web/src/main/resources/shardingsphere.yaml` 与 `db/hmdp.sql`）。
2. 修改 `hm-dianping-web/src/main/resources/application.yaml` 中的 Redis / Kafka 地址，以及 `shardingsphere.yaml` 中的数据源。
3. 打包运行：

```bash
mvn clean package -DskipTests
java -jar hm-dianping-web/target/hm-dianping-web-0.0.1-SNAPSHOT.jar
```

默认端口：`8081`。
