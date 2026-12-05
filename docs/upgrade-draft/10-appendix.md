# 10. 附录

## 10.1 文件迁移映射

| 你现在的文件 | 升级后放哪 | plus 参考 |
|---|---|---|
| `src/main/java/com/hmdp/HmDianPingApplication.java` | `hm-dianping-web` | `org.javaup.HmDianPingApplication` |
| `config/MvcConfig` | `hm-dianping-web` | `org.javaup.config.MvcConfig` |
| `config/MybatisConfig` | `hm-dianping-web` | `HmdpCommonAutoConfig` |
| `config/RedissonConfig` | `hm-dianping-framework` | `RedissonCommonAutoConfiguration` |
| `config/WebExceptionAdvice` | `hm-dianping-web` | `org.javaup.config.WebExceptionAdvice` |
| `config/WebsocketConfig` | `hm-dianping-web` | 无，保留你的 |
| `controller/*` | `hm-dianping-web` | `org.javaup.controller.*` |
| `dto/Result` | `hm-dianping-common` | `org.javaup.dto.Result` |
| `dto/UserDTO`、`LoginFormDTO` | `hm-dianping-common` | `org.javaup.dto.*` |
| `dto/Chat*` | `hm-dianping-common` | 无，保留 |
| `entity/*` | `hm-dianping-service` | `org.javaup.entity.*` |
| `mapper/*` | `hm-dianping-service` | `org.javaup.mapper.*` |
| `service/*` | `hm-dianping-service` | `org.javaup.service.*` |
| `utils/CacheClient` | `hm-dianping-framework` | `org.javaup.utils.CacheClient` |
| `utils/RedisIdWorker` | 删除/替换 | `SnowflakeIdGenerator` |
| `utils/SimpleRedisLock`、`ILcok` | 删除 | `ServiceLockTool` |
| `utils/RefreshTokenInterceptor`、`LoginInterceptor` | `hm-dianping-framework` 或 common | `org.javaup.utils.*` |
| `utils/UserHolder` | `hm-dianping-common` | `org.javaup.utils.UserHolder` |
| `ws/*` | `hm-dianping-web` | 无，保留 |
| `resources/application.yaml` | `hm-dianping-web` | `application.yml` |
| `resources/seckill.lua` | `hm-dianping-service` | `lua/seckillVoucher.lua` |
| `resources/mapper/*.xml` | `hm-dianping-service` | `mapper/*.xml` |

## 10.2 表结构变化

| 旧表 | 新表/变化 | 说明 |
|---|---|---|
| `tb_user` | 保留，可加分片 | phone 仍保留 |
| `tb_user_info` | 新增独立 `id`，`user_id` 为业务键 | 老表主键是 `user_id` |
| 无 | `tb_user_phone` | 手机号 → userId |
| `tb_voucher` | 保留 | 可分片 |
| `tb_seckill_voucher` | 新增 `id`、`init_stock`、`allowed_levels`、`min_level` | 老主键是 `voucher_id` |
| `tb_voucher_order` | 新增 `reconciliation_status` | 订单状态语义要统一 |
| 无 | `tb_voucher_order_router` | 按 orderId 查订单 |
| 无 | `tb_voucher_reconcile_log` | 对账日志 |
| 无 | `tb_chat_message` | 你的聊天表 |

## 10.3 配置模板

```yaml
server:
  port: 8081

spring:
  datasource:
    url: jdbc:mysql://localhost:3306/hmdp?useUnicode=true&characterEncoding=UTF-8&serverTimezone=Asia/Shanghai
    username: root
    password: root
  data:
    redis:
      host: localhost
      port: 6379
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      acks: all
      retries: 5
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        enable.idempotence: true
    consumer:
      group-id: create_voucher_order
      enable-auto-commit: false
      auto-offset-reset: latest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
    listener:
      ack-mode: manual_immediate
```

## 10.4 常见错误

| 错误 | 原因 | 处理 |
|---|---|---|
| `javax.servlet` 找不到 | 没改 Jakarta | `javax.*` → `jakarta.*` |
| `Invalid bound statement` | Mapper XML namespace/路径不对 | 检查 `namespace` 和 `mybatis-plus.mapper-locations` |
| `NoSuchBeanDefinition` | 配置类没扫描/没注册 | 检查 `@Configuration`/`@MapperScan`/模块依赖 |
| `NoSuchMethodError Representer` | SnakeYAML 版本冲突 | 保留 plus 的 `Representer` 覆盖类，或锁 1.33 |
| `Topic not found` | Kafka topic 没建 | 预建 topic |
| 订单不落库 | Kafka 没起/消费异常 | 看 consumer lag、日志、DLQ |
| 重复下单 | 幂等没做 | DB 唯一键 + messageId |
| 缓存删不掉 | key 少了前缀 | 用统一 key 构造器 |
| 雪花 ID 前端精度丢失 | Long 没序列化成字符串 | Jackson Long → String |

## 10.5 学习检查表

- [ ] 能画出单模块 → 多模块的依赖图
- [ ] 能解释为什么先升 Boot3 再拆模块
- [ ] 能解释 `Result`/异常/枚举的职责
- [ ] 能解释 Redis key 前缀和 `RedisCache` 的作用
- [ ] 能解释四种锁的使用场景
- [ ] 能解释布隆过滤器为什么不能删除
- [ ] 能解释雪花 ID 的 workerId 分配
- [ ] 能解释 Kafka 的 topic/partition/offset/group
- [ ] 能解释 acks/幂等/手动 ACK
- [ ] 能解释重试/DLQ/Outbox
- [ ] 能独立完成 6 个 MQ 实验
- [ ] 能跑通聊天 E2E
