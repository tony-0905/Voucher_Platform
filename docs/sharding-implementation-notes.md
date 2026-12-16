# 附录：2 库 4 表分片实际落地（ShardingSphere 5.5.3）

> 本文记录项目从单库 `hmdp` 切到 `hmdp_0 / hmdp_1` 的实际做法，和主教程第 5 章的单库写法有差异。主教程仍可作为“先单库跑通业务”的版本，本文件是分片版本的实施说明。

## 1. 拓扑

```text
应用
  └─ ShardingSphere-JDBC 5.5.3
       ├─ ds_0 → hmdp_0
       └─ ds_1 → hmdp_1
```

每个库里有 2 张分表：

```text
tb_user_0/1
tb_user_phone_0/1
tb_user_info_0/1
tb_voucher_0/1
tb_seckill_voucher_0/1
tb_voucher_order_0/1
```

广播表（两个库各一份）：

```text
tb_blog, tb_blog_comments, tb_follow, tb_shop, tb_shop_type, tb_sign, tb_rollback_failure_log
```

## 2. 依赖

`hm-dianping-web/pom.xml`：

```xml
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-jdbc</artifactId>
    <version>5.5.3</version>
    <exclusions>
        <exclusion>
            <groupId>mysql</groupId>
            <artifactId>mysql-connector-java</artifactId>
        </exclusion>
        <exclusion>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
        </exclusion>
        <exclusion>
            <groupId>com.microsoft.sqlserver</groupId>
            <artifactId>mssql-jdbc</artifactId>
        </exclusion>
        <exclusion>
            <groupId>com.h2database</groupId>
            <artifactId>h2</artifactId>
        </exclusion>
    </exclusions>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-sharding-core</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-broadcast-core</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-infra-data-source-pool-hikari</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-parser-sql-engine-mysql</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-database-connector-mysql</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-infra-url-classpath</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-standalone-mode-repository-memory</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.shardingsphere</groupId>
    <artifactId>shardingsphere-authority-simple</artifactId>
    <version>5.5.3</version>
</dependency>
<dependency>
    <groupId>org.apache.commons</groupId>
    <artifactId>commons-lang3</artifactId>
    <version>3.20.0</version>
</dependency>
<dependency>
    <groupId>com.mysql</groupId>
    <artifactId>mysql-connector-j</artifactId>
    <scope>runtime</scope>
</dependency>
```

### 为什么是 5.5.3，不是 5.4.1 或 plus 的 5.3.2

- Boot 3.5 使用 SnakeYAML 2.4；5.3.x/5.4.x 依赖 SnakeYAML 1.x，启动会报 `Representer` / `TagInspector` 类冲突。
- 5.4.x 用 `shardingsphere-jdbc-core`，5.5.x 改成模块化：`shardingsphere-jdbc` 只是驱动，必须再显式引入 `sharding-core`、`broadcast-core`、MySQL parser、Hikari pool 等模块。
- 5.5.3 依赖 `commons-lang3` 的 `Strings` 类，Boot 管理的 3.17.0 没有，必须显式升到 3.20.0。

## 3. 数据源配置

`application.yaml`：

```yaml
spring:
  datasource:
    driver-class-name: org.apache.shardingsphere.driver.ShardingSphereDriver
    url: jdbc:shardingsphere:classpath:shardingsphere.yaml
```

`shardingsphere.yaml` 关键部分：

```yaml
mode:
  type: Standalone
  repository:
    type: MEMORY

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
      # ... 其它表
  - !BROADCAST
    tables:
      - tb_blog
      - tb_blog_comments
      - tb_follow
      - tb_shop
      - tb_shop_type
      - tb_sign
      - tb_rollback_failure_log
```

### 三个配置坑

1. **`MOD` / `HASH_MOD` 不能用在标准分表策略里。**
   5.4 之后它们属于 AutoTable 专用算法，会报：
   `tables sharding configuration can not use auto sharding algorithm`
   统一改成 `INLINE` 表达式。

2. **广播表不能再写在 `!SHARDING` 里。**
   5.4 报 `Unable to find property 'broadcastTables'`，5.5 报 `Invalid tag: !BROADCAST`（因为没引 `broadcast-core`）。
   正确写法是单独的 `- !BROADCAST` 规则，并引入 `shardingsphere-broadcast-core`。

3. **`broadcastTables` 不要写成一整行逗号字符串。**
   plus 的配置里是：

   ```yaml
   broadcastTables:
     - tb_blog,tb_blog_comments,tb_follow,tb_shop,tb_shop_type,tb_sign,tb_rollback_failure_log
   ```

   ShardingSphere 会把它当成一个表名，广播规则失效。要拆成 YAML 列表。

## 4. 分片规则

| 逻辑表 | 分库键 | 分表键 | 说明 |
|---|---|---|---|
| `tb_user` | id % 2 | `id.intdiv(2) % 2` | 用户主体 |
| `tb_user_phone` | `abs(phone.hashCode()) % 2` | `abs(hash).intdiv(2) % 2` | 登录只有手机号，必须按 phone 路由 |
| `tb_user_info` | user_id % 2 | `user_id.intdiv(2) % 2` | 与 user 同片 |
| `tb_voucher` | id % 2 | `id.intdiv(2) % 2` | 券主体 |
| `tb_seckill_voucher` | voucher_id % 2 | `voucher_id.intdiv(2) % 2` | 秒杀券 |
| `tb_voucher_order` | user_id % 2 | `voucher_id % 2` | 用户订单/券订单都能路由 |

## 5. 实体写法

- 实体 `@TableName` 写**逻辑表名**，不要写 `_0/_1`。
- 主键用 `IdType.INPUT`，由 `SnowflakeIdGenerator` 提前发号：

```java
@TableId(value = "id", type = IdType.INPUT)
private Long id;
```

- `tb_user_info` 的 `id` 是物理主键，`user_id` 是业务键，查资料必须 `WHERE user_id = ?`。
- 所有 `Long` 必须序列化成字符串，否则前端丢精度。

## 6. 注册的跨库问题

注册要写三张表：

```text
tb_user      按 id 分片
tb_user_info 按 user_id 分片
tb_user_phone 按 phone 分片
```

`tb_user` 和 `tb_user_info` 因为 `user_id == user.id`，会落同一个库同一张分表；`tb_user_phone` 由手机号哈希决定，可能落到另一个库。

当前实现：

```java
@Override
@Transactional
public User createNewUser(String phone) {
    long userId = snowflakeIdGenerator.nextId();
    // 1. tb_user
    // 2. tb_user_info（id 独立雪花，user_id = userId）
    // 3. tb_user_phone（id 独立雪花，user_id = userId）
}
```

调用方必须走代理，否则 `@Transactional` 不生效：

```java
user = ((IUserService) AopContext.currentProxy()).createNewUser(phone);
```

单库时这是本地事务；分片后如果三张表落在不同库，ShardingSphere 的本地事务不能保证跨库原子性。当前接受“最终一致”，并依赖：

```text
tb_user_phone.uk_phone       唯一索引防重复手机号
tb_user_info.uk_user_id      唯一索引防一个用户多条资料
```

生产环境更严谨的做法是加补偿表或 Outbox，本项目暂不做。

## 7. 数据迁移范围

已迁移：

```text
tb_shop / tb_shop_type     两个库原本已有
tb_voucher                 10、11 两条
tb_seckill_voucher         10、11 两条
```

未迁移：

```text
tb_user / tb_user_phone / tb_user_info   老库 1028 个测试用户，不迁
tb_voucher_order                          8 笔测试订单，不迁
tb_chat_message                           聊天要删除，不迁
```

新库自带 3 个 demo 用户和 1 条 id=1 的秒杀券（plus 数据），与本项目老数据不一致，后续确认是否需要清理。

## 8. 验证

启动日志应出现：

```text
ShardingSphere-JDBC Standalone mode started successfully
Logic SQL: ...
Actual SQL: ds_0 ::: ...
```

已验证：

```text
GET /shop/1                 广播表，正常
tb_user 按 id 查询          ds_1.tb_user_0
tb_user 按 phone 查询       广播到两个库
新用户注册                  三张表写入成功
/user/info/{id}             user_id 路由正确，level=1
登出                        token 删除成功
```

## 9. 回退单库

```yaml
spring:
  datasource:
    driver-class-name: com.mysql.cj.jdbc.Driver
    url: "jdbc:mysql://192.168.100.101:3306/hmdp?..."
    username: root
    password: Atguigu.123
```

同时把 `pom.xml` 里的 ShardingSphere 依赖移除（可选，保留不影响单库）。老库 `hmdp` 始终没有删除，可以随时切回。

## 10. 当前已知差异

1. `tb_seckill_voucher` 分片表比实体多 `id`、`init_stock`、`allowed_levels`、`min_level`。读取不受影响，新建秒杀券会因 `init_stock` 无默认值失败，后续要改实体和 `VoucherServiceImpl`。
2. 新库 id=1 的券是 plus demo（type=1），老库 id=1 是普通券（type=0），迁移时跳过了，语义不一致。
3. `tb_voucher_order` 分片表多 `reconciliation_status`，实体没映射，插入走默认值。

## 11. 简历表述（基于实际完成的内容）

```text
基于 ShardingSphere-JDBC 5.5.3 将用户与订单域拆为 2 库 4 表：
- tb_user / tb_user_info 按 id、user_id 同片路由
- tb_user_phone 按 phone 哈希路由，解决登录无 userId 的查询问题
- tb_voucher_order 按 user_id 分库、voucher_id 分表
- 商铺、博客等配置类表配置为广播表
- 注册跨库写入采用本地事务 + 唯一索引 + 最终一致
```

不要写“分库提升了性能”。当前数据量下不成立，写“具备水平扩展能力”和“分片键设计取舍”更稳。
