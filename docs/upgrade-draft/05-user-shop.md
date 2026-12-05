# 5. 用户/登录 + 商铺缓存

> 本章只改两条线：**用户/登录** 和 **商铺缓存**。聊天、券、秒杀不在本章。
>
> 前置假设：第 2 章已经升到 Boot 3 + JDK 17（`javax.*` → `jakarta.*`），第 4 章已经提供 Redis 封装、雪花 ID、分布式锁、布隆过滤器。下面的"改成"代码按第 4 章的产物写；如果你还没做第 4 章，每个小节末尾都给了"不依赖第 4 章的等价写法"。
>
> 原则：先加表、再双写、再切读、最后删旧列。任何一步都能回滚。

## 5.0 本章依赖的第 4 章产物

| 本章用到的类 | 作用 | 第 4 章没做时的替代 |
|---|---|---|
| `SnowflakeIdGenerator#nextId()` | 生成 19 位全局 ID | `RedisIdWorker`（不推荐，见 5.1.3） |
| `RedisCache` + `RedisKeyBuild` + `RedisKeyManage` | 统一 key 构造、JSON 读写 | `StringRedisTemplate` + `JSONUtil` |
| `RedissonClient` / `ServiceLockTool` | 分布式锁 | 项目里已有的 `RedissonClient` |
| `BloomFilterHandlerFactory` | 商铺布隆过滤器 | Redisson `RBloomFilter` 直接建 |

本章最终推荐的代码用 `StringRedisTemplate + RedissonClient` 写，只把"雪花 ID / 布隆"当成外部能力。这样即使第 4 章的封装还没定稿，本章也能直接落地。

### 本章改动清单

| # | 你的文件 | 改动 | 风险 |
|---|---|---|---|
| 1 | `entity/User.java`、`UserInfo.java`、新增 `UserPhone.java` | 主键策略、`tb_user_phone`、`UserInfo` 加独立 `id` | 高（动表） |
| 2 | `service/impl/UserServiceImpl.java` | 登录改走 `tb_user_phone`、注册三表同写、雪花 ID、logout 去掉单例字段 | 高 |
| 3 | `controller/UserController.java` | logout 从请求头取 token、info 按 userId 查 | 中 |
| 4 | `service/IUserInfoService.java` + `impl` | 增加 `getByUserId` + 缓存 | 低 |
| 5 | `utils/CacheClient.java` | 修 TTL 误用、锁误释放、逻辑过期空值 | 中 |
| 6 | `service/impl/ShopServiceImpl.java` | V4：布隆 + 空值 + 双重检查锁；更新缓存删对 key | 中 |
| 7 | `controller/ShopController.java` | `saveShop` 下沉到 service | 低 |
| 8 | `config/JacksonConfig.java`（新增） | Long 转字符串，解决 JS 精度 | 中（影响所有数字字段） |

---

## 5.1 用户与登录

### 5.1.1 表结构：`tb_user` 拆出 `tb_user_phone`，`tb_user_info` 换主键

**你的文件**

- `src/main/java/com/hmdp/entity/User.java`
- `src/main/java/com/hmdp/entity/UserInfo.java`
- `src/main/resources/db/hmdp.sql`（`tb_user` 在第 194 行，`tb_user_info` 在第 1219 行）

**现在**

`tb_user` 自己存手机号，并且是唯一索引：

```sql
CREATE TABLE `tb_user` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `phone` varchar(11) NOT NULL,
  ...
  PRIMARY KEY (`id`),
  UNIQUE INDEX `uniqe_key_phone`(`phone`)
);
```

`UserInfo` 更省事，直接把 `user_id` 当主键：

```java
@TableId(value = "user_id", type = IdType.AUTO)
private Long userId;
```

对应 SQL：

```sql
CREATE TABLE `tb_user_info` (
  `user_id` bigint(20) UNSIGNED NOT NULL COMMENT '主键，用户id',
  ...
  PRIMARY KEY (`user_id`)
);
```

**改成**

1）新增手机号表。单库单表阶段先不搞分片：

```sql
-- 单表阶段：phone 唯一；以后按 phone 哈希分片时，唯一性靠路由 + 应用层保证
CREATE TABLE `tb_user_phone` (
  `id`          bigint       NOT NULL COMMENT '主键（雪花ID）',
  `user_id`     bigint       NOT NULL COMMENT '用户id',
  `phone`       varchar(32)  NOT NULL COMMENT '手机号',
  `create_time` timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_phone` (`phone`),
  KEY `idx_user_id` (`user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户手机表';
```

2）历史数据回填。老用户 id 是 1~1010 这种小数字，新 id 是 19 位雪花，两者不会撞；所以回填时直接拿 `user_id` 当 `id`：

```sql
INSERT INTO `tb_user_phone` (`id`, `user_id`, `phone`, `create_time`, `update_time`)
SELECT `id`, `id`, `phone`, `create_time`, `update_time`
FROM `tb_user`;
```

3）`tb_user_info` 加独立主键，`user_id` 变业务键：

```sql
-- 表里没数据就直接重建（你现在这份 hmdp.sql 就是空的）
DROP TABLE IF EXISTS `tb_user_info`;
CREATE TABLE `tb_user_info` (
  `id`          bigint      NOT NULL COMMENT '主键（雪花ID）',
  `user_id`     bigint      NOT NULL COMMENT '用户id',
  `city`        varchar(64) DEFAULT '',
  `introduce`   varchar(128) DEFAULT NULL,
  `fans`        int         DEFAULT 0,
  `followee`    int         DEFAULT 0,
  `gender`      tinyint     DEFAULT 0,
  `birthday`    date        DEFAULT NULL,
  `credits`     int         DEFAULT 0,
  `level`       tinyint     DEFAULT 0 COMMENT '0~9，0 表示未开通',
  `create_time` timestamp   NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` timestamp   NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_user_id` (`user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

有数据就不能重建，按四步迁：

```sql
ALTER TABLE `tb_user_info` ADD COLUMN `id` bigint NOT NULL DEFAULT 0 FIRST;
UPDATE `tb_user_info` SET `id` = `user_id` WHERE `id` = 0;
ALTER TABLE `tb_user_info`
  DROP PRIMARY KEY,
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `uk_user_id` (`user_id`);

-- 关键：把 tinyint(1) 改成 tinyint，避免 Connector/J 继续按 Boolean 处理
ALTER TABLE `tb_user_info` MODIFY COLUMN `level` tinyint NOT NULL DEFAULT 0;
```

4）实体跟着改：

```java
// entity/User.java
@TableId(value = "id", type = IdType.INPUT)   // 不再 AUTO_INCREMENT
private Long id;
private String phone;                          // 兼容列：阶段 A 双写，阶段 C 删除
```

```java
// entity/UserInfo.java
@TableId(value = "id", type = IdType.INPUT)
private Long id;

private Long userId;

// 原来是 Boolean，必须改 Integer
private Integer level;
```

```java
// entity/UserPhone.java（新增）
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("tb_user_phone")
public class UserPhone implements Serializable {
    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    private Long userId;
    private String phone;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
```

再照 `UserInfo` 的三件套补 `UserPhoneMapper`（`extends BaseMapper<UserPhone>`）、`IUserPhoneService`（`extends IService<UserPhone>`）、`UserPhoneServiceImpl`。`@MapperScan("com.hmdp.mapper")` 已经覆盖，不用改启动类。

**为什么**

- **手机号成为独立聚合**。一个用户以后可能有多个手机号（换号、绑定小号），`tb_user.phone` 一个唯一列表达不了。
- **分片路由**。plus 的分片配置里（`hmdp-core-service/src/main/resources/shardingsphere.yaml` 第 56~75 行）：`tb_user` 按 `id` 分片、`tb_user_info` 按 `user_id` 分片、`tb_user_phone` 按 `phone` 分片。登录只有手机号，没有 userId，所以必须有一张"以 phone 为分片键"的表先把 phone 换成 userId；否则 `SELECT * FROM tb_user WHERE phone=?` 要广播到所有分片。
- **`tb_user_info` 加 `id` 是为了让"业务键"和"物理主键"分开**。分片键是 `user_id`，主键却可以是雪花 ID；以后换存储、做归档、做逻辑删除都不动业务键。
- **`level` 必须是 `Integer`**。MySQL Connector/J 默认把 `tinyint(1)` 当 Boolean 处理；你现在的 `Boolean level` 会把等级 2~9 全部读成 `true`，再写回就变成 1。等级功能会被这个字段类型悄悄毁掉。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/UserPhone.java`（第 20~50 行）
- `hmdp-core-service/src/main/java/org/javaup/entity/UserInfo.java`（第 29~35 行：`id` + `userId`，`level` 是 `Integer`）
- `sql/hmdp_1.sql`（第 283~293、342~356、409~417 行）

**验证**

```sql
-- 1. 回填条数必须和 tb_user 一致
SELECT (SELECT COUNT(*) FROM tb_user) AS user_cnt,
       (SELECT COUNT(*) FROM tb_user_phone) AS phone_cnt;

-- 2. 不能有孤儿
SELECT COUNT(*) FROM tb_user_phone p
LEFT JOIN tb_user u ON u.id = p.user_id
WHERE u.id IS NULL;          -- 必须是 0

-- 3. 每个用户只有一条 info
SELECT user_id, COUNT(*) FROM tb_user_info GROUP BY user_id HAVING COUNT(*) > 1;  -- 必须空

-- 4. 登录查询走唯一索引
EXPLAIN SELECT user_id FROM tb_user_phone WHERE phone = '13686869696';
-- 期望：type=const/ref，key=uk_phone
```

**回滚**

阶段 A 只加表、只双写，不改读路径，所以回滚就是"停双写 + 保留新表"。不要在第 1 天就删 `tb_user.phone`。

---

### 5.1.2 登录：`tb_user.phone` 直查 → `tb_user_phone` 查 userId

**你的文件**

- `src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（第 95 行）
- `src/main/java/com/hmdp/service/IUserService.java`

**现在**

```java
// UserServiceImpl#login
User user = query().eq("phone", loginForm.getPhone()).one();
if (user == null) {
    user = createNewUser(loginForm.getPhone());
}
```

**改成**

```java
@Override
@Transactional(rollbackFor = Exception.class)
public Result login(LoginFormDTO loginForm, HttpSession session) {
    String phone = loginForm.getPhone();
    if (RegexUtils.isPhoneInvalid(phone)) {
        return Result.fail("手机号格式无效");
    }

    String cacheCode = redis.opsForValue().get(LOGIN_CODE_KEY + phone);
    if (cacheCode == null || !cacheCode.equals(loginForm.getCode())) {
        return Result.fail("验证码错误");
    }

    // 1. 手机号 -> userId，唯一入口
    UserPhone userPhone = userPhoneService.lambdaQuery()
            .eq(UserPhone::getPhone, phone)
            .one();

    User user;
    if (userPhone == null) {
        // 2. 新用户：user + user_info + user_phone 三表一起写
        user = createUserWithPhone(phone);
    } else {
        // 3. 老用户：按 userId 查，不要再按 phone 查 tb_user
        user = getById(userPhone.getUserId());
        if (user == null) {
            // 历史脏数据：phone 表有、user 表没有。修复而不是静默失败
            log.warn("tb_user_phone 指向不存在的用户, phone={}, userId={}",
                    phone, userPhone.getUserId());
            user = createUserWithPhone(phone);
        }
    }

    // 4. 写 token。注意：这段还在事务里，Redis 抛异常会让用户注册回滚；
    //    如果不想回滚，把 token 写移到 TransactionSynchronization#afterCommit 里

    String token = UUID.randomUUID().toString(true);
    UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);
    Map<String, Object> userMap = BeanUtil.beanToMap(userDTO, new HashMap<>(),
            CopyOptions.create()
                    .setIgnoreNullValue(true)                 // 关键：null 不能进 toString()
                    .setFieldValueEditor((k, v) -> v.toString()));

    String tokenKey = LOGIN_USER_KEY + token;
    redis.opsForHash().putAll(tokenKey, userMap);
    redis.expire(tokenKey, Duration.ofMinutes(LOGIN_USER_TTL));

    return Result.ok(token);
}
```

**为什么**

1. **分片后按 phone 查 `tb_user` 是广播查询**。`tb_user` 按 `id` 分片，phone 不在分片键里，SQL 会打到所有分片再合并；用户量一大就是慢查询 + 连接数爆炸。
2. **phone 的唯一性应该由 phone 表保证**。`tb_user.phone` 的唯一索引在"一个用户多个手机号"的模型下必须去掉；去掉之后，再按 phone 查 `tb_user` 就既慢又可能查到多条。
3. **登录是读多写少**。`tb_user_phone` 上 `uk_phone` 是等值查询，一条索引命中；`tb_user` 按主键回表，两次点查，稳定可控。

**并发首次登录要接住唯一键冲突**

两个请求同时用同一个新手机号登录，都会看到 `userPhone == null`，都去插入。`uk_phone` 会拦住一个，输的那个抛 `DuplicateKeyException`。

不要在 `@Transactional` 的 `login` 里 catch 后继续跑：失败语句可能已经把当前事务标记成 rollback-only，后面查出来的数据不可靠。让异常抛出去回滚，在**事务外层**重试一次：

```java
// UserController（事务外层）
for (int i = 0; i < 2; i++) {
    try {
        return userService.login(loginForm, session);
    } catch (DuplicateKeyException e) {
        if (i == 1) {
            return Result.fail("登录繁忙，请重试");
        }
    }
}
```

如果不想让用户看到重试，就在 `login` 外面套一个按 phone 的分布式锁（**锁必须在事务提交之后才释放**，否则下一个线程还是看不到刚插入的行），或者用 `SELECT ... FOR UPDATE` 把 find-or-create 串行化。单机单库、并发不高时，上面的重试足够。

**plus 的实现有个坑，别照抄**

`hmdp-core-service/src/main/java/org/javaup/service/impl/UserServiceImpl.java` 第 107~116 行：

```java
UserPhone userPhone = userPhoneService.lambdaQuery().eq(UserPhone::getPhone, phone).one();
...
user = lambdaQuery().eq(User::getPhone, userPhone.getPhone()).one();   // 又按 phone 查了一次
```

它虽然先查了 `tb_user_phone`，但拿到的是 `phone`，然后又回 `tb_user` 按 phone 查。这等于把"phone → userId"的收益扔了，而且依赖 `tb_user.phone` 永远存在。

正确写法是按 `userPhone.getUserId()` 查：

```java
user = getById(userPhone.getUserId());
```

另外 plus 的 `sendCode` 把验证码直接放进响应（`Result.ok(code)`，第 86 行），只适合本地测试。你的代码现在只写日志，保持这样；把 `898989` 改成配置开关：

```java
@Value("${hmdp.login.mock-code:}")
private String mockCode;

String code = StrUtil.isBlank(mockCode) ? RandomUtil.randomNumbers(6) : mockCode;
```

**验证**

```sql
-- 开 MyBatis SQL 日志后登录一次，应该只有两条：
-- 1) SELECT ... FROM tb_user_phone WHERE phone = ?
-- 2) SELECT ... FROM tb_user WHERE id = ?
```

```powershell
# 新手机号登录 -> 三张表各一条
curl.exe -s -X POST "http://localhost:8081/user/login" `
  -H "Content-Type: application/json" `
  -d "{\"phone\":\"13900000001\",\"code\":\"898989\"}"
```

```sql
SELECT u.id, u.phone, p.phone, i.user_id
FROM tb_user u
JOIN tb_user_phone p ON p.user_id = u.id
JOIN tb_user_info  i ON i.user_id = u.id
WHERE u.phone = '13900000001';
```

**不依赖第 4 章的等价写法**

把 `Duration.ofMinutes(...)` 换成 `LOGIN_USER_TTL, TimeUnit.MINUTES` 即可；其余不变。

---

### 5.1.3 注册：三表一次写，主键换雪花 ID

**你的文件**

- `src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（第 192~200 行 `createNewUser`）
- `src/main/java/com/hmdp/utils/RedisIdWorker.java`（如果还在用）

**现在**

```java
private User createNewUser(String phone) {
    User user = new User();
    user.setPhone(phone);
    user.setNickName(USER_NICK_NAME_PREFIX + RandomUtil.randomString(10));
    save(user);          // 依赖 AUTO_INCREMENT 回填 id
    return user;
}
```

只写 `tb_user`，`tb_user_info` 根本没有行；所以 `/user/info/{id}` 永远返回空，等级功能没有数据基础。

**改成**

先给 `UserServiceImpl` 补三个依赖：

```java
@Resource
private IUserPhoneService userPhoneService;

@Resource
private IUserInfoService userInfoService;

@Resource
private SnowflakeIdGenerator snowflakeIdGenerator;
```

注册逻辑：

```java
private User createUserWithPhone(String phone) {
    // 1. 用户
    User user = new User();
    user.setId(snowflakeIdGenerator.nextId());
    user.setPhone(phone);                       // 阶段 A：兼容列双写
    user.setNickName(USER_NICK_NAME_PREFIX + RandomUtil.randomString(10));
    save(user);

    // 2. 用户详情（默认等级 1，和 plus 一致；0 表示未开通会员）
    UserInfo info = new UserInfo();
    info.setId(snowflakeIdGenerator.nextId());
    info.setUserId(user.getId());
    info.setLevel(1);
    userInfoService.save(info);

    // 3. 手机号映射
    UserPhone userPhone = new UserPhone();
    userPhone.setId(snowflakeIdGenerator.nextId());
    userPhone.setUserId(user.getId());
    userPhone.setPhone(phone);
    userPhoneService.save(userPhone);

    return user;
}
```

**为什么用雪花，不用 `AUTO_INCREMENT` / `RedisIdWorker`**

- `AUTO_INCREMENT` 在多库多表下会撞。plus 的 `tb_user` 已经按 `id` 分 2 库 2 表，自增主键只能保证单表唯一。
- 自增 ID 会暴露业务量。用户 id=1000 和 id=1000000，一眼看出注册规模。
- 你的 `RedisIdWorker` 也不是不能用，但它有 32 位时间步 + 32 位序列，2026 年生成值约 `1.2e17`，**已经超过 JS 的 `Number.MAX_SAFE_INTEGER`（9007199254740991）**；而且它依赖 Redis 日期 key，Redis 丢数据会重号。统一换成雪花，订单、用户、商铺一个来源。

**关键：雪花 ID 不能直接以 JSON 数字返回**

19 位 Long 到浏览器会丢精度：

```js
Number("1987041610793484289")   // 1987041610793484300
```

加一个 Jackson 配置，把 Long 序列化成字符串：

```java
@Configuration
public class JacksonConfig {
    @Bean
    public Jackson2ObjectMapperBuilderCustomizer longToString() {
        return builder -> {
            SimpleModule module = new SimpleModule();
            module.addSerializer(Long.class, ToStringSerializer.instance);
            module.addSerializer(Long.TYPE, ToStringSerializer.instance);
            builder.modules(module);
        };
    }
}
```

注意副作用：所有 `Long` 字段都会变字符串，包括 `Result.total`、`Shop.avgPrice`、聊天里的 `fromId/toId`。前端如果用 `total` 做加减，要改成 `Number(res.total)`。plus 用的是更粗暴的全局开关（`JacksonCustom.java` 第 84 行 `WRITE_NUMBERS_AS_STRINGS`），连 `score`、`sold` 都变字符串；建议只对 `Long` 下手。

**实体主键类型**

```java
@TableId(value = "id", type = IdType.INPUT)
```

不要用 MyBatis-Plus 的 `ASSIGN_ID` 再配一个自己的雪花生成器：两套生成器各自算 workerId，理论上可能撞。要么全用 MP 的，要么全用自己的；本章选自己的，`IdType.INPUT` 强制"id 必须由调用方给"，漏设直接报错，比静默生成好排查。

**建表配合**

```sql
-- 去掉自增，主键由应用生成
ALTER TABLE `tb_user` MODIFY COLUMN `id` bigint UNSIGNED NOT NULL COMMENT '主键';
ALTER TABLE `tb_shop` MODIFY COLUMN `id` bigint UNSIGNED NOT NULL COMMENT '主键';
```

对应实体也要把 `Shop.id` 从 `AUTO` 改成 `INPUT`，否则 MyBatis-Plus 仍然按数据库自增处理，`shop.setId(...)` 会被忽略：

```java
// entity/Shop.java
@TableId(value = "id", type = IdType.INPUT)
private Long id;
```

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/UserServiceImpl.java` 第 204~230 行：`user.setId(nextId())`、`userInfo.setId(nextId())`、`userPhone.setId(nextId())`
- `hmdp-id-generator-framework/src/main/java/org/javaup/toolkit/SnowflakeIdGenerator.java`

**验证**

```java
@Test
void idShouldBe19Digits() {
    long id = snowflakeIdGenerator.nextId();
    assertTrue(String.valueOf(id).length() >= 18);
    assertTrue(id > 9_007_199_254_740_991L);   // 故意超过 JS 安全整数
}
```

```powershell
# 接口返回的 id 必须是带引号的字符串
curl.exe -s "http://localhost:8081/user/1"
# {"success":true,"data":{"id":"1987...","nickName":"..."}}
```

多实例部署时，`workerId` 必须每实例不同（配置或环境变量），不要用 MAC 自动推导：容器里 MAC 可能重复。

---

### 5.1.4 `logout`：单例字段 `login_key` 的并发 bug

**你的文件**

- `src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（第 47、113、141~148 行）
- `src/main/java/com/hmdp/controller/UserController.java`（第 64~68 行）

**现在**

```java
@Service
public class UserServiceImpl ... {
    private String login_key;          // ← 单例 Bean 的实例字段

    public Result login(...) {
        ...
        login_key = RedisConstants.LOGIN_USER_KEY + token;   // 每次登录覆盖
        ...
    }

    public Result logout() {
        if (login_key == null || login_key.isEmpty()) {
            return Result.fail("你还未登录，请先登录喵~");
        }
        redis.delete(login_key);
        return Result.ok();
    }
}
```

**问题**

Spring 的 `@Service` 默认单例，`UserServiceImpl` 全进程只有一个对象，`login_key` 是**所有用户共享**的。

时序：

1. 用户 A 登录 → `login_key = login:token:AAA`
2. 用户 B 登录 → `login_key = login:token:BBB`
3. 用户 A 点退出 → 删掉的是 `login:token:BBB`，**B 被踢下线，A 还活着**
4. A 的 token 继续有效 30 分钟，直到自然过期

另外这个字段不是 `volatile`，并发下还可能读到旧值；服务重启后为 `null`，退出直接失败。

**改成**

Controller 从请求头取 token，Service 无状态：

```java
// UserController
@PostMapping("/logout")
public Result logout(HttpServletRequest request) {
    return userService.logout(request.getHeader("authorization"));
}
```

```java
// IUserService
Result logout(String token);
```

```java
// UserServiceImpl
@Override
public Result logout(String token) {
    if (StrUtil.isBlank(token)) {
        return Result.fail("你还未登录，请先登录");
    }
    // 幂等：token 已经过期也返回 ok，前端重复点退出不报错
    redis.delete(LOGIN_USER_KEY + token);
    return Result.ok();
}
```

字段 `login_key` 整行删掉。

**为什么不用 ThreadLocal 存 token**

`UserHolder` 只存了 `UserDTO`，没有 token。硬塞进去要改 DTO、改拦截器、改序列化，收益为零。退出是"带凭证的请求"，token 本来就在 `authorization` 头里，直接读最省事。

**参考 plus**

plus 的 `UserController#logout`（第 65~69 行）直接 `return Result.fail("功能未完成")`——它没实现。这块按上面的写法自己补，不要找参考。

**验证**

```powershell
# 1) A、B 分别登录，拿 tokenA / tokenB
# 2) A 退出
curl.exe -s -X POST "http://localhost:8081/user/logout" -H "authorization: $tokenA"

# 3) B 仍然是登录态
curl.exe -s "http://localhost:8081/user/me" -H "authorization: $tokenB"
# 期望 success=true

# 4) A 已经不是
curl.exe -s "http://localhost:8081/user/me" -H "authorization: $tokenA"
# 期望 data=null（LoginInterceptor 返回 401）
```

---

### 5.1.5 `/user/info/{id}`：主键变了，必须按 `userId` 查

**你的文件**

- `src/main/java/com/hmdp/controller/UserController.java`（第 77~89 行）
- `src/main/java/com/hmdp/service/IUserInfoService.java`
- `src/main/java/com/hmdp/service/impl/UserInfoServiceImpl.java`

**现在**

```java
@GetMapping("/info/{id}")
public Result info(@PathVariable("id") Long userId) {
    UserInfo info = userInfoService.getById(userId);   // 现在能跑，因为 PK 就是 user_id
    if (info == null) {
        return Result.ok();
    }
    info.setCreateTime(null);
    info.setUpdateTime(null);
    return Result.ok(info);
}
```

**改成**

```java
// IUserInfoService
UserInfo getByUserId(Long userId);

Result updateUserLevel(Long userId, Integer newLevel);
```

```java
// UserInfoServiceImpl
@Resource
private StringRedisTemplate redis;

@Override
public UserInfo getByUserId(Long userId) {
    String key = RedisConstants.USER_INFO_KEY + userId;
    String json = redis.opsForValue().get(key);
    if (StrUtil.isNotBlank(json)) {
        return JSONUtil.toBean(json, UserInfo.class);
    }
    UserInfo info = lambdaQuery().eq(UserInfo::getUserId, userId).one();
    if (info == null) {
        return null;                       // 语义是"没有详情"，不抛异常
    }
    // 必须有 TTL，否则改等级后忘了删就永久脏
    redis.opsForValue().set(key, JSONUtil.toJsonStr(info),
            RedisConstants.USER_INFO_TTL, TimeUnit.MINUTES);
    return info;
}
```

`UserInfo` 里有 `LocalDateTime`，缓存序列化前先跑一遍 5.2.4 的 round-trip 单测，确认 `createTime` 能原样回来。

```java
// UserController
@GetMapping("/info/{id}")
public Result info(@PathVariable("id") Long userId) {
    UserInfo info = userInfoService.getByUserId(userId);
    if (info == null) {
        return Result.ok();
    }
    info.setCreateTime(null);
    info.setUpdateTime(null);
    return Result.ok(info);
}
```

常量：

```java
public static final String USER_INFO_KEY = "user:info:";
public static final Long USER_INFO_TTL = 30L;
```

**为什么**

- `tb_user_info` 的主键从 `user_id` 变成 `id` 之后，`getById(userId)` 查的是 `WHERE id = userId`。老数据回填时 `id = user_id`，所以老用户"碰巧"能查到；新用户是 19 位雪花，`getById(userId)` 永远返回 null。**这是最阴的 bug：测试用老账号一切正常，新注册用户全部看不到详情。**
- 查详情必须用业务键 `user_id`，并且 `uk_user_id` 保证只有一条。
- 加缓存是因为详情页/等级校验会频繁读；但 TTL 必须有，否则后台改了等级，缓存不会自己好。

**参考 plus（以及它的三个坑）**

1. `hmdp-core-service/src/main/java/org/javaup/controller/UserController.java` 第 78~90 行仍然写的是 `userInfoService.getById(Long.parseLong(userId))`，主键已经是 `id`，和上面的 bug 一模一样。plus 自己新增的 `getByUserId`（`UserInfoServiceImpl.java` 第 38 行）反而没被这个接口用上。
2. `getByUserId` 里 `redisCache.set(key, userInfo)` 没有 TTL（`UserInfoServiceImpl.java` 第 47 行），是永久缓存；`updateUserLevel` 删了缓存才不脏，一旦有别的写路径忘了删，就永久脏。
3. `getByUserId` 查不到直接 `throw new HmdpFrameException(USER_NOT_EXIST)`（第 45 行）。`/user/info` 的语义是"没有详情返回空"，抛异常会让前端看到 500。你的接口保持返回 `null`。

**验证**

```powershell
# 新注册一个用户，拿它的 userId（字符串），再查详情
curl.exe -s "http://localhost:8081/user/info/1987041610793484289"
# 期望 success=true，data 里有 level

# 不存在的 userId 不能 500
curl.exe -s "http://localhost:8081/user/info/999999999999999999"
# 期望 {"success":true,"data":null}
```

```sql
-- 确认没有走主键误查
EXPLAIN SELECT * FROM tb_user_info WHERE user_id = 1987041610793484289;
-- 期望 key=uk_user_id
```

**升级等级时的缓存一致性**

后台改等级要删 `user:info:{userId}`：

```java
@Transactional(rollbackFor = Exception.class)
public Result updateUserLevel(Long userId, Integer newLevel) {
    if (userId == null || newLevel == null || newLevel < 0) {
        return Result.fail("参数非法");
    }
    boolean updated = lambdaUpdate()
            .set(UserInfo::getLevel, newLevel)
            .eq(UserInfo::getUserId, userId)
            .update();
    if (!updated) {
        return Result.fail("用户信息不存在");
    }
    redis.delete(RedisConstants.USER_INFO_KEY + userId);
    return Result.ok();
}
```

如果后面要做"按等级圈人"的秒杀（plus 的 `SECKILL_USER_LEVEL_MEMBERS_TAG_KEY`），还要同步维护等级 SET；那是第 6 章的事，这里先留好 `userId` 这个入口。

---

### 5.1.6 登录链路的三个顺手修

这三个不改也能跑，但会在关键时刻咬人。

**1）`beanToMap` 必须忽略 null**

`UserDTO.icon` 可能是 `null`（数据库里 `icon` 允许 NULL）。你现在这样写：

```java
BeanUtil.beanToMap(userDTO, new HashMap<>(),
        CopyOptions.create().setFieldValueEditor((k, v) -> v.toString()));
```

`v` 为 null 时直接 NPE。加 `setIgnoreNullValue(true)`，和 plus 第 123~126 行一致。

**2）token TTL 用 `Duration`，不要手写分钟**

```java
redis.expire(tokenKey, Duration.ofMinutes(LOGIN_USER_TTL));
```

Boot 3 的 `StringRedisTemplate.expire(K, Duration)` 已经支持；plus 转成秒是为了绕 Redisson 的 `pExpire` 递归问题（`UserServiceImpl.java` 第 130~135 行注释），你如果不用 Redisson 的 `RExpirable` 就不需要。

**3）`RefreshTokenInterceptor` 只加两处**

```java
// 1. 如果前端以后加 "Bearer " 前缀，这里要剥掉
String token = request.getHeader("authorization");
if (StrUtil.isBlank(token)) {
    return true;
}
// ...
stringRedisTemplate.expire(key, Duration.ofMinutes(LOGIN_USER_TTL));
```

`LoginInterceptor` 不用改，它只判断 `UserHolder.getUser() == null`。注意 `RefreshTokenInterceptor#afterCompletion` 和 `LoginInterceptor#afterCompletion` 都调了 `removeUser()`，重复调用无害；保留两处，防止以后调整拦截器顺序导致 ThreadLocal 泄漏。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/UserServiceImpl.java` 第 123~135 行：`setIgnoreNullValue(true)` + 秒级 TTL
- `hmdp-core-service/src/main/java/org/javaup/utils/RefreshTokenInterceptor.java` 第 48~53 行

**验证**

```powershell
# 不带 token 访问受保护接口 -> 401
curl.exe -i "http://localhost:8081/user/me"
# HTTP/1.1 401
```

---

## 5.2 商铺缓存

### 5.2.1 先看现状：`queryWithPassThrough` 的五个具体问题

**你的文件**

- `src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`（第 46~61 行）
- `src/main/java/com/hmdp/utils/CacheClient.java`
- `src/main/java/com/hmdp/utils/RedisConstants.java`

**现在**

```java
// ShopServiceImpl
Shop shop = cacheClient.queryWithPassThrough(
        RedisConstants.CACHE_SHOP_KEY, id, Shop.class, this::getById,
        RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);   // ← 传的是 NULL 的 TTL
```

```java
// CacheClient
public <R,ID> R queryWithPassThrough(...) {
    String key = keyPrefix + id;
    String json = redis.opsForValue().get(key);
    if (StrUtil.isNotBlank(json)) {
        return JSONUtil.toBean(json, type);
    }
    if (json != null) {
        return null;                       // 空值缓存
    }
    R r = dbFallback.apply(id);
    if (r == null) {
        redis.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
        return null;
    }
    this.set(key, r, time, unit);
    return r;
}
```

**五个问题**

| # | 位置 | 问题 | 后果 |
|---|---|---|---|
| 1 | `ShopServiceImpl:49-50` | 正常缓存传了 `CACHE_NULL_TTL`（5 分钟），不是 `CACHE_SHOP_TTL`（30 分钟） | 商铺缓存 5 分钟就过期，命中率低，DB 压力大 6 倍 |
| 2 | `CacheClient:50-78` | 没有互斥锁 | 热点 key 一过期，N 个请求同时查 DB（击穿） |
| 3 | `CacheClient:71` | 空值 TTL 写死 5 分钟，方法参数 `time/unit` 只作用于正常值 | 调用方以为能控制，实际不能 |
| 4 | 全链路 | 没有布隆过滤器 | 随机不存在的 id 每次都能穿到 DB（穿透） |
| 5 | 全链路 | TTL 固定 5 分钟、无抖动 | 同一批 key 同时失效（雪崩） |

外加两个隐藏 bug：

- `queryWithMutex` 第 150~153 行：抢锁失败后 `Thread.sleep(50)` 再**递归调用自己**，高并发下递归深度不可控，可能 `StackOverflowError`。
- 同一个方法的 `finally`（第 168~170 行）无条件 `unLock(lockKey)`。如果当前线程**没抢到锁**，`return queryWithMutex(...)` 会触发 `finally`，把**别人刚拿到的锁删掉**。这是比递归更严重的问题。

**最小修复（只改 TTL，先止血）**

```java
Shop shop = cacheClient.queryWithPassThrough(
        RedisConstants.CACHE_SHOP_KEY, id, Shop.class, this::getById,
        RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);   // 30 分钟，不是 NULL_TTL
```

这一行能把命中率从 5 分钟拉到 30 分钟；穿透/击穿要靠下面的 V4。

**三种缓存问题与手段对照**

| 问题 | 触发条件 | 现象 | 手段 | plus 对应 |
|---|---|---|---|---|
| 缓存穿透 | 查一个数据库里不存在的 id | 每次都打 DB | 空值缓存（短 TTL）+ 布隆过滤器 | V1 空值；V4 布隆 + 独立空 key |
| 缓存击穿 | 某个热点 key 刚过期 | 瞬时并发全打到 DB | 互斥锁 + 双重检查；或逻辑过期 | V2 互斥锁；V3 逻辑过期；V4 双重检查 |
| 缓存雪崩 | 大批 key 同时过期，或 Redis 宕机 | DB 被打满 | TTL 抖动、逻辑过期、Redis 高可用、限流降级 | 部分（TTL + 逻辑过期） |

下面按 V1→V4 的顺序改。最终版在 5.2.8，赶时间可以直接跳过去。

---

### 5.2.2 穿透：空值缓存 + 布隆过滤器

**你的文件**

- `src/main/java/com/hmdp/utils/CacheClient.java`
- `src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`
- 新增 `src/main/java/com/hmdp/config/BloomFilterConfig.java`（或第 4 章的 `BloomFilterHandlerFactory`）

**现在**

只有空值缓存，且空值和真实值**共用同一个 key**（`cache:shop:{id}` 里存空串）。能挡住重复的无效 id，但挡不住"每次换一个随机 id"的攻击。

**改成**

第一步，空值仍然保留，但把 TTL 收到 2~5 分钟（plus 用 30 分钟，偏长；商铺新建后最多脏 5 分钟更合理）。

第二步，加布隆过滤器。启动时把 `tb_shop` 所有 id 灌进去，新建商铺时补一条：

```java
@Configuration
public class BloomFilterConfig {

    @Bean
    public RBloomFilter<String> shopBloomFilter(RedissonClient redissonClient) {
        RBloomFilter<String> filter = redissonClient.getBloomFilter("hmdp:bloom:shop");
        // 预估 10 万商铺，误判率 1%
        filter.tryInit(100_000L, 0.01D);
        return filter;
    }
}

@Slf4j
@Component
public class ShopBloomFilterInit {

    @Resource
    private RBloomFilter<String> shopBloomFilter;

    @Resource
    private IShopService shopService;

    @PostConstruct
    public void init() {
        List<Shop> shops = shopService.list();
        for (Shop shop : shops) {
            shopBloomFilter.add(String.valueOf(shop.getId()));
        }
        log.info("商铺布隆过滤器初始化完成，size={}", shops.size());
    }
}
```

查询时先过布隆，再查空值，最后才查 DB：

```java
String key = CACHE_SHOP_KEY + id;

String json = redis.opsForValue().get(key);
if (StrUtil.isNotBlank(json)) {
    return JSONUtil.toBean(json, Shop.class);
}

// 1) 布隆说"一定不存在" -> 直接返回，不查 Redis 空值，也不查 DB
if (!shopBloomFilter.contains(String.valueOf(id))) {
    return null;
}

// 2) 布隆说"可能存在"（有 1% 误判）-> 再看空值标记
if (Boolean.TRUE.equals(redis.hasKey(CACHE_SHOP_NULL_KEY + id))) {
    return null;
}

// 3) 都没有 -> 查 DB（下面 5.2.4 的锁）
```

**为什么**

- 布隆过滤器是"不存在"的快速否定：说不存在一定不存在；说存在可能误判。误判的代价只是多查一次 DB，可接受。
- 空值缓存解决"同一个不存在的 id 被反复查"，布隆解决"每次换一个随机 id"。两者叠加才完整。
- 布隆不能删元素。商铺删除后，布隆里仍然有它；靠空值缓存兜底（查 DB 为空 → 写空值）。如果要支持删除，用计数布隆或定期重建。
- **布隆存在 Redis 里，运维清库会把布隆一起清掉。** 清完不重启应用，`contains` 全是 false，所有商铺都会"查不到"。所以：清 Redis 后必须重启应用（或调用重建接口）重新灌布隆；上线检查清单里写死这一条。
- `saveShop` 里 `shopBloomFilter.add(...)` 失败 = 新店永远查不到（只有重启重建能救）。至少要 `log.error` 并接告警；返回 false 时当作失败处理。

**空值 key 的两种设计，必须选一个并贯彻**

| 方案 | 真实值 key | 空值 key | 更新时删几个 | 适合 |
|---|---|---|---|---|
| A：同 key 空串 | `cache:shop:1` | `cache:shop:1` = `""` | 1 个 | 简单，你现在的写法 |
| B：独立空值 key（plus V4） | `cache:shop:info:1` | `cache:shop:null:1` | 2 个 | 语义清晰，可单独统计/清理 |

选 B 就必须在所有写路径同时删两个 key，漏一个就是脏数据。这是下一节 "key 前缀坑" 的核心。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/ShopServiceImpl.java` 第 127~134 行：布隆判断 + 空值 key `CACHE_SHOP_KEY_NULL`
- `hmdp-core-service/src/main/java/org/javaup/init/BloomFilterDataInit.java` 第 38~44 行：启动全量灌入
- `hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-bloom-filter-framework/src/main/java/org/javaup/handler/BloomFilterHandler.java` 第 21~29 行：`tryInit(expectedInsertions, falseProbability)`

**验证**

```powershell
# 1) 清掉布隆和缓存后重启，确认启动日志有初始化条数
# 2) 连续请求 1000 次不存在的 id
1..1000 | ForEach-Object {
  curl.exe -s "http://localhost:8081/shop/999999999" | Out-Null
}
```

```sql
-- 开 MyBatis 日志，统计 SELECT tb_shop 次数：应为 1 次
-- 第一次查 DB 后写空值；之后布隆/空值直接挡掉
```

```bash
redis-cli EXISTS "cache:shop:null:999999999"   # 1
redis-cli TTL    "cache:shop:null:999999999"   # <= 300
```

---

### 5.2.3 击穿：互斥锁 + 双重检查

**你的文件**

- `src/main/java/com/hmdp/utils/CacheClient.java`（第 127~174 行）

**现在**

```java
boolean isLock = tryLock(lockKey);
if (!isLock) {
    Thread.sleep(50);
    return queryWithMutex(keyPrefix, id, type, dbFallback, time, unit);  // 递归
}
...
} finally {
    unLock(lockKey);        // 没抢到锁也会走到这里
}
```

**改成**

用 Redisson，循环重试，不再递归；只有真正持锁的线程才解锁：

> `CacheClient` 现在是 `@Component` 但只有 `StringRedisTemplate`。先给它加一个 `@Resource RedissonClient redissonClient;`，后面的 V2/V3 都复用。

```java
public <R, ID> R queryWithMutex(String keyPrefix, ID id, Class<R> type,
                                Function<ID, R> dbFallback,
                                long time, TimeUnit unit) {
    String key = keyPrefix + id;
    String lockKey = LOCK_SHOP_KEY + id;
    RLock lock = redissonClient.getLock(lockKey);

    for (int attempt = 0; attempt < 3; attempt++) {
        String json = redis.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) {
            return JSONUtil.toBean(json, type);
        }
        if (json != null) {
            return null;                       // 空值缓存
        }

        boolean locked = false;
        try {
            locked = lock.tryLock(50, TimeUnit.MILLISECONDS);
            if (!locked) {
                Thread.sleep(50);
                continue;                      // 让别人重建，自己下一轮读缓存
            }

            // 双重检查：等锁期间别人可能已经写好
            json = redis.opsForValue().get(key);
            if (StrUtil.isNotBlank(json)) {
                return JSONUtil.toBean(json, type);
            }
            if (json != null) {
                return null;
            }

            R r = dbFallback.apply(id);
            if (r == null) {
                redis.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
                return null;
            }

            long ttlSeconds = unit.toSeconds(time)
                    + ThreadLocalRandom.current().nextLong(300);   // 0~5 分钟抖动
            redis.opsForValue().set(key, JSONUtil.toJsonStr(r),
                    ttlSeconds, TimeUnit.SECONDS);
            return r;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
    return null;      // 3 次都没抢到，按不存在处理；也可以抛限流异常
}
```

**为什么**

- 互斥锁把"同时查 DB"收敛成"一个线程查，其他线程等"。等的那部分最多 3 轮（每轮最多等锁 50ms + 睡 50ms），比递归不可控好。
- **双重检查**是必须的：抢到锁的线程在拿到锁之后、查 DB 之前，缓存可能已经被上一个持锁者写好了；不复查就会重复查 DB。
- `isHeldByCurrentThread()` 是 Redisson 的保护：锁超时自动释放后，原线程不能再 `unlock`，否则抛 `IllegalMonitorStateException`。
- 选 `tryLock(50ms)` 而不是 `lock()`：热点 key 重建通常几十毫秒，等 50ms 足够；等不到就让请求快速失败/读旧值，避免线程池被拖死。

**plus 的 V2 有同样的 bug**

`ShopServiceImpl.java` 第 110~113 行只是调用 `cacheClient.queryWithMutex`，而 plus 的 `CacheClient`（第 125~172 行）也是"递归 + finally 无条件解锁"，和你的代码同源。参考它的**思路**，不要参考它的实现。

**验证**

```bash
# 1) 预热
curl http://localhost:8081/shop/1
# 2) 删缓存（按你实际的 key 前缀替换；5.2.6 之后是 cache:shop:info:1）
redis-cli DEL "cache:shop:1"
# 3) 100 并发
ab -n 1000 -c 100 http://localhost:8081/shop/1
```

开 MyBatis 日志，`SELECT ... FROM tb_shop WHERE id=1` 应该只有 **1 次**（重建那一次），其余请求读缓存或短暂重试。如果出现几十次，说明锁没生效或 key 不一致。

---

### 5.2.4 击穿：逻辑过期（热点 key 不阻塞）

**你的文件**

- `src/main/java/com/hmdp/utils/CacheClient.java`（第 81~124 行）
- `src/main/java/com/hmdp/utils/RedisData.java`（**注意：`entity/RedisData.java` 是没人用的重复类，删掉它**）

**现在**

```java
public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
    RedisData data = new RedisData();
    data.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
    data.setData(value);
    redis.opsForValue().set(key, JSONUtil.toJsonStr(data));   // 没有物理 TTL
}
```

```java
// 重建线程里
R newR = dbFallback.apply(id);
this.setWithLogicalExpire(key, newR, time, unit);   // newR 可能是 null
```

**三个问题**

1. **没有物理 TTL**：key 永远不消失，冷数据永久占内存。
2. **DB 返回 null 时照样写**：`data.data = null`，下一次读时 `JSONUtil.toBean(null, type)` 得到 null，后续用这个对象直接 NPE；而且空值会一直留在缓存里。
3. **没有双重检查**：多个线程可能先后拿到锁（前一个释放后），重复重建。

**改成**

```java
public <R, ID> R queryWithLogicalExpire(String keyPrefix, ID id, Class<R> type,
                                        Function<ID, R> dbFallback,
                                        long time, TimeUnit unit) {
    String key = keyPrefix + id;
    String json = redis.opsForValue().get(key);

    // 冷启动：逻辑过期方案要求热点 key 预热；没有就回源一次（或直接返回 null）
    if (StrUtil.isBlank(json)) {
        R r = dbFallback.apply(id);
        if (r != null) {
            setWithLogicalExpire(key, r, time, unit);
        }
        return r;
    }

    RedisData data = JSONUtil.toBean(json, RedisData.class);
    R r = JSONUtil.toBean((JSONObject) data.getData(), type);
    if (data.getExpireTime().isAfter(LocalDateTime.now())) {
        return r;                              // 未过期，直接返回
    }

    // 已过期：只让一个线程重建，其他线程继续返回旧值
    RLock lock = redissonClient.getLock(LOCK_SHOP_KEY + id);
    boolean locked = false;
    try {
        locked = lock.tryLock();
        if (locked) {
            // 双重检查：可能别人刚重建完
            String latest = redis.opsForValue().get(key);
            if (StrUtil.isBlank(latest)) {     // 物理 TTL 到了 / 被删了，直接返回旧值
                return r;
            }
            RedisData latestData = JSONUtil.toBean(latest, RedisData.class);
            if (latestData.getExpireTime().isAfter(LocalDateTime.now())) {
                return JSONUtil.toBean((JSONObject) latestData.getData(), type);
            }

            R fresh = dbFallback.apply(id);
            if (fresh != null) {               // null 不写，保留旧值
                setWithLogicalExpire(key, fresh, time, unit);
            }
        }
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    } finally {
        if (locked && lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }
    return r;      // 拿不到锁 / 重建失败，都返回旧值
}
```

```java
public void setWithLogicalExpire(String key, Object value, long time, TimeUnit unit) {
    RedisData data = new RedisData();
    data.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
    data.setData(value);

    // 物理 TTL 只做兜底：比逻辑过期长 4 倍 + 1 小时，防止冷 key 永久占内存
    long physicalSeconds = unit.toSeconds(time) * 4 + 3600;
    redis.opsForValue().set(key, JSONUtil.toJsonStr(data),
            physicalSeconds, TimeUnit.SECONDS);
}
```

**为什么**

- 逻辑过期的目标是**请求不等待**：缓存逻辑上过期了，但物理上还在，所有请求先拿旧值，只有一个线程去重建。适合"详情页允许几十秒旧数据"的场景（商铺详情正好适合）。
- 物理 TTL 必须留一个比逻辑过期更长的兜底值，否则冷 key 永久占内存；也不能等于逻辑过期，否则退化成普通缓存。
- `RedisData` 里是 `Object data`，Hutool 反序列化会变成 `JSONObject`，所以必须强转。**先写一个 round-trip 单测**：

```java
@Test
void redisDataRoundTrip() {
    Shop shop = new Shop();
    shop.setId(1L);
    shop.setName("测试店");
    shop.setCreateTime(LocalDateTime.of(2026, 1, 1, 12, 0));

    RedisData data = new RedisData();
    data.setExpireTime(LocalDateTime.now().plusMinutes(1));
    data.setData(shop);

    String json = JSONUtil.toJsonStr(data);
    RedisData back = JSONUtil.toBean(json, RedisData.class);
    Shop backShop = JSONUtil.toBean((JSONObject) back.getData(), Shop.class);

    assertEquals(shop.getName(), backShop.getName());
    assertEquals(shop.getCreateTime(), backShop.getCreateTime());   // LocalDateTime 必须能往返
}
```

这个测试不过，逻辑过期一定在线上炸；Hutool 的 `LocalDateTime` 序列化格式和你 `toBean` 的目标类型必须一致。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/utils/CacheClient.java` 第 80~123 行（plus 也有"null 照样写 + 无物理 TTL"的问题）
- `hmdp-core-service/src/main/java/org/javaup/service/impl/ShopServiceImpl.java` 第 115~118 行（V3 用 20 秒逻辑过期）

**验证**

```bash
# 1) 手动写一个逻辑过期 10 秒的 key（前缀按你实际配置替换）
redis-cli SET "cache:shop:2" '{"data":{"id":2,"name":"旧值"},"expireTime":"2026-01-01T00:00:00"}'
# 2) 20 并发请求
ab -n 100 -c 20 http://localhost:8081/shop/2
# 3) 所有请求都应立即返回旧值；DB 只被一个线程查一次；日志里能看到重建
```

---

### 5.2.5 雪崩：TTL 抖动、物理兜底、降级

**你的文件**

- `src/main/java/com/hmdp/utils/RedisConstants.java`
- `src/main/java/com/hmdp/utils/CacheClient.java`
- `src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`

**现在**

所有商铺缓存固定 5 分钟（因为 5.2.1 的 TTL 误用），同一批商品/商铺在活动开始前被批量预热，5 分钟后**同时失效**，DB 瞬间被打满。

**改成**

1. **TTL 抖动**：任何写缓存的地方都加随机偏移。

```java
long ttlSeconds = RedisConstants.CACHE_SHOP_TTL * 60
        + ThreadLocalRandom.current().nextLong(300);   // 30 分钟 + 0~5 分钟抖动
redis.opsForValue().set(key, json, ttlSeconds, TimeUnit.SECONDS);
```

2. **逻辑过期的物理 TTL 只做长兜底**：不要设成和逻辑过期一样短，否则热点 key 还是会同时消失。按 5.2.4 的 `逻辑过期 * 4 + 1 小时`。

3. **空值 TTL 也要抖**：否则攻击者换一批 id，空值又同时过期。

4. **Redis 高可用**：单机 Redis 挂了，所有缓存同时失效。至少 Sentinel；有条件上 Cluster。这不是代码能解决的，但文档要写清楚。

5. **降级**：重建失败/拿不到锁时，返回旧值或默认值，不要把所有请求转成 DB 查询。

6. **限流**：在网关或 `LoginInterceptor` 前面做一层按 IP 的限流；秒杀章节会讲 Lua 令牌桶，普通接口用 Redisson `RRateLimiter` 也够。

**为什么**

雪崩的本质是"失效时间集中"或"缓存层整体不可用"。抖动打散时间，逻辑过期打散依赖，高可用兜底，限流保命。四件事缺一不可，但优先级是：**先抖 TTL（一行代码），再逻辑过期（热点），最后高可用（运维）**。

**参考 plus**

plus 的 `hmdp-core-service/src/main/java/org/javaup/utils/CacheClient.java` 只有固定 TTL，没有抖动；这段是本章补的，plus 里没有对应实现。逻辑过期部分参考同文件第 80~123 行。

**验证**

```bash
# 抽样 100 个商铺 key 的 TTL，不应该大量相同
for i in $(seq 1 100); do redis-cli TTL "cache:shop:info:$i"; done | sort | uniq -c | sort -rn | head
```

---

### 5.2.6 更新缓存：key 前缀坑（本章最重要的一节）

**你的文件**

- `src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`（第 67~80 行）
- `src/main/java/com/hmdp/utils/RedisConstants.java`
- `src/main/java/com/hmdp/controller/ShopController.java`（第 49~55 行）

**现在**

```java
@Override
@Transactional
public Result updateShop(Shop shop) {
    updateById(shop);                    // 1. 先更新数据库
    Long id = shop.getId();
    if (id == null) {                    // 2. 再检查 id，太晚了
        return Result.fail("店铺id不能为空");
    }
    redis.delete(RedisConstants.CACHE_SHOP_KEY + id);   // 3. 事务还没提交就删缓存
    return Result.ok();
}
```

三个问题：

1. `id == null` 在 `updateById` 之后才判断，null id 会先让 MyBatis-Plus 抛异常/更新 0 行。
2. 在事务提交前删缓存：并发请求读到旧 DB 值，又把旧值写回缓存，缓存永久脏（直到 TTL）。
3. 如果改成 plus 的独立空值 key，这里只删了真实值 key，空值标记还在。

**四个 key 坑，逐个说**

**坑 1：读写用了不同的 key 构造函数（plus 真实存在）**

plus 的 `RedisKeyBuild.createRedisKey`（`RedisKeyBuild.java` 第 31~34 行）会给 key 加全局前缀：

```java
return new RedisKeyBuild(SpringUtil.getPrefixDistinctionName() + "-" + redisRelKey);
// 默认 prefix.distinction.name = "hmdp"
// 所以读的是：hmdp-cache:shop:1
```

但 plus 的 `update`（`ShopServiceImpl.java` 第 173 行）删的是：

```java
stringRedisTemplate.delete(CACHE_SHOP_KEY + id);    // cache:shop:1，没有 hmdp- 前缀
```

**读 `hmdp-cache:shop:1`，删 `cache:shop:1`，永远删不掉。** 商铺更新后缓存最多脏 30 分钟。

规则：**谁构造 key，谁负责删 key。** 读用 `RedisKeyBuild`，删也必须用 `RedisKeyBuild`：

```java
RedisKeyBuild key = RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_KEY, id);
redisCache.get(key, Shop.class);
...
redisCache.del(key);
```

你现在的项目没有全局前缀，`CACHE_SHOP_KEY + id` 读写一致，所以没这个问题；但第 4 章一旦引入前缀，所有手写 `redis.delete("cache:shop:" + id)` 都要审计一遍。

**坑 2：真实值和空值分开后，必须删两个 key**

plus V4 读真实值用 `cache:shop:{id}`，读空值用 `cache:shop_null:{id}`；`update` 只删了前者。如果某个 id 先被判定"不存在"写了空值，后来商铺被创建/恢复，空值标记会继续挡住它，最长 30 分钟。

```java
// 正确：两个一起删
redis.delete(Arrays.asList(
        CACHE_SHOP_KEY + id,
        CACHE_SHOP_NULL_KEY + id
));
```

**坑 3：`cache:shop:type` 和 `cache:shop:{id}` 共享前缀**

`RedisConstants.java` 第 12~13 行：

```java
public static final String CACHE_SHOP_KEY = "cache:shop:";
public static final String CACHE_SHOP_TYPE_KEY = "cache:shop:type";
```

如果你以后写一个"按前缀批量清缓存"的工具：

```java
// 危险：会把 type 缓存也清掉；把后缀当 Long 解析还会 NumberFormatException
Set<String> keys = redis.keys("cache:shop:*");
```

建议把类型缓存改成不共享前缀的名字，或者至少加一层隔离：

```java
public static final String CACHE_SHOP_KEY      = "cache:shop:info:";
public static final String CACHE_SHOP_NULL_KEY = "cache:shop:null:";
public static final String CACHE_SHOP_TYPE_KEY = "cache:shop-type:all";
```

换前缀后旧 key 不会自动消失，发布时用 `SCAN`（不要用 `KEYS`）清一次：

```bash
redis-cli --scan --pattern 'cache:shop:*' | xargs -r -n 100 redis-cli DEL
```

**坑 4：换了缓存结构，必须换 key 版本**

V1/V2 往 `cache:shop:{id}` 里写的是 `Shop` 的裸 JSON；V3 写的是 `{"data":{...},"expireTime":"..."}`。两种结构共用同一个 key 时：

- V3 读到 V1 的裸 JSON：`data` 和 `expireTime` 都是 null，反序列化或 `expireTime.isAfter(...)` 直接抛异常。
- V1 读到 V3 的包装 JSON：`JSONUtil.toBean(json, Shop.class)` 找不到 `id/name` 字段 → 返回一个所有字段都是 null 的 `Shop`，而且因为 `json` 非空，**不会回源 DB**，前端看到空白店铺。

要么换 key 前缀（`cache:shop:v2:`），要么发布时清空旧 key。不要指望"代码上线后自然覆盖"。

**改成（更新 + 新建）**

```java
@Override
@Transactional(rollbackFor = Exception.class)
public Result updateShop(Shop shop) {
    Long id = shop.getId();
    if (id == null) {
        return Result.fail("店铺id不能为空");
    }

    updateById(shop);

    // 事务提交后再删，避免"删缓存 -> 事务未提交 -> 并发读回旧值"
    String key = CACHE_SHOP_KEY + id;
    String nullKey = CACHE_SHOP_NULL_KEY + id;
    if (TransactionSynchronizationManager.isSynchronizationActive()) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                redis.delete(Arrays.asList(key, nullKey));
                redis.delete(CACHE_SHOP_TYPE_KEY);   // 列表缓存如果以后加了，一起失效
            }
        });
    } else {
        redis.delete(Arrays.asList(key, nullKey));
    }
    return Result.ok();
}
```

```java
// ShopController：新建下沉到 service，不要在 controller 里直接 save
@PostMapping
public Result saveShop(@RequestBody Shop shop) {
    return Result.ok(shopService.saveShop(shop));
}
```

```java
// IShopService 要加一行，否则 controller 编译不过
Long saveShop(Shop shop);
```

```java
// ShopServiceImpl
@Override
@Transactional(rollbackFor = Exception.class)
public Long saveShop(Shop shop) {
    shop.setId(snowflakeIdGenerator.nextId());
    save(shop);

    // 这个 id 之前可能被写过空值，必须清掉，否则新店最长 5 分钟查不到
    redis.delete(RedisConstants.CACHE_SHOP_NULL_KEY + shop.getId());

    // 布隆在事务内加：回滚最多留下一个误判（false positive），不会漏真实数据
    shopBloomFilter.add(String.valueOf(shop.getId()));

    // 坐标存在就同步 GEO，否则按距离查不到新店
    if (shop.getX() != null && shop.getY() != null && shop.getTypeId() != null) {
        redis.opsForGeo().add(
                RedisConstants.SHOP_GEO_KEY + shop.getTypeId(),
                new Point(shop.getX(), shop.getY()),
                String.valueOf(shop.getId()));
    }
    return shop.getId();
}
```

**为什么删缓存而不是更新缓存**

- 更新缓存要处理并发写顺序：A 先写 1、B 后写 2，但网络乱序可能让 1 覆盖 2，缓存永久是旧值。
- 删除是幂等的，下一次读自然回源最新值。
- 删除的唯一风险是"读旧值 → 写回缓存"的窗口。`afterCommit` 已经把窗口缩到很小；如果业务要求强一致，再加一次延迟双删（提交后 500ms 再删一次），或者用 binlog/Canal 订阅。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/ShopServiceImpl.java` 第 74~83 行（saveShop：雪花 + 布隆）
- 同文件第 120~161 行（V4：双重检查 + 空值 key）
- 同文件第 163~175 行（update：**这就是坑 1 的反面教材**）

**验证**

```bash
# 1) 读一次，确认缓存存在
curl http://localhost:8081/shop/1
redis-cli EXISTS "cache:shop:info:1"     # 1

# 2) 更新商铺名
curl -X PUT http://localhost:8081/shop \
  -H "Content-Type: application/json" \
  -d '{"id":1,"name":"新名字"}'

# 3) 两个 key 都必须没了
redis-cli EXISTS "cache:shop:info:1"     # 0
redis-cli EXISTS "cache:shop:null:1"     # 0

# 4) 再读，必须是新名字
curl http://localhost:8081/shop/1
```

如果第 3 步返回 1，八成是"读的 key 带前缀、删的 key 不带"，回到坑 1。

**坐标更新的遗留问题**

上面的 `updateShop` 没有处理 `x/y` 变化。`tb_shop` 的经纬度改了，Redis GEO 里还是旧坐标，按距离排序会错。彻底的做法是更新前先 `getById(id)` 拿到旧坐标，对比后 `ZREM` 旧 member 再 `GEOADD` 新坐标。plus 的 `update` 也没做这件事，属于已知缺口；商铺坐标很少变，可以先记录为 TODO。

---

### 5.2.7 最终版 `ShopServiceImpl`（V4，可直接对照改写）

**你的文件**

- `src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`

**现在**

V1 空值缓存 + 注释掉的 V3 逻辑过期，TTL 传错。

**改成**

```java
package com.hmdp.service.impl;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.SnowflakeIdGenerator;
import com.hmdp.utils.SystemConstants;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    @Resource
    private StringRedisTemplate redis;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private RBloomFilter<String> shopBloomFilter;

    @Resource
    private SnowflakeIdGenerator snowflakeIdGenerator;

    private String shopKey(Long id) {
        return RedisConstants.CACHE_SHOP_KEY + id;
    }

    private String shopNullKey(Long id) {
        return RedisConstants.CACHE_SHOP_NULL_KEY + id;
    }

    @Override
    public Result queryGetByid(Long id) {
        Shop shop = queryByIdV4(id);
        if (shop == null) {
            return Result.fail("店铺不存在！");
        }
        return Result.ok(shop);
    }

    public Shop queryByIdV4(Long id) {
        String key = shopKey(id);

        // 1. 先读缓存
        String json = redis.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) {
            return JSONUtil.toBean(json, Shop.class);
        }

        // 2. 布隆：不存在直接返回（挡住随机 id 穿透）
        if (!shopBloomFilter.contains(String.valueOf(id))) {
            return null;
        }

        // 3. 空值标记：挡住布隆的误判 + 重复的无效 id
        if (Boolean.TRUE.equals(redis.hasKey(shopNullKey(id)))) {
            return null;
        }

        // 4. 互斥锁 + 双重检查
        RLock lock = redissonClient.getLock(RedisConstants.LOCK_SHOP_KEY + id);
        boolean locked = false;
        try {
            locked = lock.tryLock(50, TimeUnit.MILLISECONDS);
            if (!locked) {
                // 别人在重建：等它一下，最多重试 3 次（每次 50ms），不要直接判"不存在"
                for (int i = 0; i < 3; i++) {
                    Thread.sleep(50);
                    Shop retried = readCache(key);
                    if (retried != null) {
                        return retried;
                    }
                }
                return null;
            }

            // 双重检查
            Shop cached = readCache(key);
            if (cached != null) {
                return cached;
            }
            if (Boolean.TRUE.equals(redis.hasKey(shopNullKey(id)))) {
                return null;
            }

            Shop shop = getById(id);
            if (shop == null) {
                redis.opsForValue().set(shopNullKey(id), "1",
                        RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
                return null;
            }

            long ttlSeconds = RedisConstants.CACHE_SHOP_TTL * 60
                    + ThreadLocalRandom.current().nextLong(300);
            redis.opsForValue().set(key, JSONUtil.toJsonStr(shop),
                    ttlSeconds, TimeUnit.SECONDS);
            return shop;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private Shop readCache(String key) {
        String json = redis.opsForValue().get(key);
        return StrUtil.isBlank(json) ? null : JSONUtil.toBean(json, Shop.class);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Long saveShop(Shop shop) {
        shop.setId(snowflakeIdGenerator.nextId());
        save(shop);
        redis.delete(shopNullKey(shop.getId()));
        shopBloomFilter.add(String.valueOf(shop.getId()));
        if (shop.getX() != null && shop.getY() != null && shop.getTypeId() != null) {
            redis.opsForGeo().add(
                    RedisConstants.SHOP_GEO_KEY + shop.getTypeId(),
                    new Point(shop.getX(), shop.getY()),
                    String.valueOf(shop.getId()));
        }
        return shop.getId();
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result updateShop(Shop shop) {
        Long id = shop.getId();
        if (id == null) {
            return Result.fail("店铺id不能为空");
        }
        updateById(shop);

        String key = shopKey(id);
        String nullKey = shopNullKey(id);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    redis.delete(Arrays.asList(key, nullKey));
                    redis.delete(RedisConstants.CACHE_SHOP_TYPE_KEY);
                }
            });
        } else {
            redis.delete(Arrays.asList(key, nullKey));
        }
        return Result.ok();
    }

    @Override
    public Result queryShopType(Integer typeId, Integer current, Double x, Double y) {
        if (x == null || y == null) {
            Page<Shop> page = query()
                    .eq("type_id", typeId)
                    .page(new Page<>(current, SystemConstants.DEFAULT_PAGE_SIZE));
            return Result.ok(page.getRecords());
        }

        int from = (current - 1) * SystemConstants.DEFAULT_PAGE_SIZE;
        int end = current * SystemConstants.DEFAULT_PAGE_SIZE;
        String key = RedisConstants.SHOP_GEO_KEY + typeId;

        GeoResults<RedisGeoCommands.GeoLocation<String>> results = redis.opsForGeo().search(
                key,
                GeoReference.fromCoordinate(x, y),
                new Distance(5000),
                // Boot 3 / Spring Data Redis 3.x：GeoRadiusCommandArgs 换成了 GeoSearchCommandArgs
                RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs()
                        .includeDistance().limit(end));

        if (results == null) {
            return Result.ok(Collections.emptyList());
        }
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> list = results.getContent();
        if (list.size() <= from) {
            return Result.ok(Collections.emptyList());
        }

        List<Long> ids = new ArrayList<>(list.size());
        Map<String, Distance> distanceMap = new HashMap<>(list.size());
        list.stream().skip(from).forEach(result -> {
            String shopId = result.getContent().getName();
            ids.add(Long.valueOf(shopId));
            distanceMap.put(shopId, result.getDistance());
        });

        if (ids.isEmpty()) {
            return Result.ok(Collections.emptyList());
        }

        String idStr = StrUtil.join(",", ids);
        List<Shop> shops = query().in("id", ids)
                .last("order by field(id," + idStr + ")").list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        return Result.ok(shops);
    }
}
```

**为什么把 V4 内联到 `ShopServiceImpl` 而不是继续用 `CacheClient`**

- V4 的"布隆 + 空值 + 双重检查"是商铺专属逻辑，塞进通用工具类会让 `CacheClient` 变成参数黑洞（布隆、空值 key、锁、TTL 抖动全要传）。
- `CacheClient` 保留 V1/V2/V3 作为教学/其他业务的通用缓存工具；商铺走自己的 V4。
- 如果你更喜欢 plus 的 `RedisCache` 风格，把 `redis.opsForValue().get/set` 换成 `redisCache.get/set`，但**key 必须用同一个构造函数**，见 5.2.6 坑 1。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/ShopServiceImpl.java` 第 120~161 行（V4 主体）
- 同文件第 74~83 行（saveShop）
- 同文件第 177~233 行（按类型 + GEO 查询）

**plus 的 V4 有两个别抄的地方**

1. `queryShopByType` 开头直接 `x = null; y = null;`（第 181~182 行），把地理查询整个关掉了。这是 plus 的临时降级，你如果要按距离排序，保留 `x/y` 参数。
2. V4 查不到商铺时 `throw new RuntimeException("查询商铺不存在")`（第 129/133/140/152 行），依赖全局异常处理器转成错误响应。你的接口契约是 `Result.fail("店铺不存在！")`，保持 `Result` 返回，不要抛。

---

## 5.3 本章验证清单

按顺序跑，每步都能独立回滚。

### 5.3.1 编译与启动

```powershell
mvn -q -DskipTests compile
mvn -q spring-boot:run
```

启动日志里应该看到：

- 布隆过滤器初始化条数 = `SELECT COUNT(*) FROM tb_shop`
- 没有 `javax.servlet` / `javax.annotation` 的 `ClassNotFoundException`

### 5.3.2 用户链路

| 场景 | 操作 | 期望 |
|---|---|---|
| 新用户注册 | 新手机号 + `898989` 登录 | `tb_user` / `tb_user_info` / `tb_user_phone` 各 1 条 |
| 老用户登录 | 已存在的手机号 | 不新建用户，token 正常返回 |
| 重复手机号 | 同一手机号并发登录 10 次 | 一个成功；其余在事务外层重试，`tb_user_phone` 只有 1 条 |
| 退出 | A、B 同时登录，A 退出 | B 仍是登录态，A 401 |
| 详情 | `/user/info/{新用户id}` | `level` 正确返回，不是 `true/false` |
| 详情不存在 | `/user/info/999999` | `success=true, data=null`，不是 500 |
| ID 精度 | 浏览器 Network 看响应 | `id` 带引号，`typeof data.id === "string"` |

### 5.3.3 商铺缓存

| 场景 | 操作 | 期望 |
|---|---|---|
| 正常读 | `GET /shop/1` 两次 | 第二次不查 DB |
| 穿透 | 1000 次 `GET /shop/999999` | DB 最多查 1 次，`cache:shop:null:999999` 存在 |
| 击穿 | 删 key 后 100 并发 `GET /shop/1` | DB 只查 1 次 |
| 雪崩 | 抽样 100 个 key 的 TTL | 不应大量相同 |
| 更新 | `PUT /shop` 改名字后立刻 `GET` | 返回新名字，不是旧值 |
| 新建 | `POST /shop` 后立刻 `GET /shop/{newId}` | 能查到；如果之前查过这个 id，空值标记已被清 |
| 空值回填 | 先查不存在的 id，再插入同 id 商铺，再查 | 最长 5 分钟后能查到（或 save 时已清空值） |

### 5.3.4 缓存 key 审计

```bash
# 列出所有商铺相关 key，确认前缀符合预期
redis-cli --scan --pattern '*shop*'

# 期望（推荐命名）
# hmdp-cache:shop:info:1
# hmdp-cache:shop:null:999999
# hmdp-cache:shop-type:all
```

如果看到 `cache:shop:1` 和 `hmdp-cache:shop:1` 同时存在，说明有代码混用了两种 key 构造函数，回到 5.2.6 坑 1。

### 5.3.5 回归

改完用户和商铺，至少回归：

- 聊天 WebSocket 握手（`AuthHandshakeInterceptor` 直接读 `login:token:{token}` 这个 Hash，token 结构没变；`UserDTO.id` 仍是 `Long`）
- 关注/点赞（依赖 `UserHolder.getUser().getId()`，ID 变字符串不影响后端 Long）
- 秒杀下单（第 6 章会改，但先确认 `userId` 能正常取到）

---

## 5.4 上线顺序与回滚

### 用户表迁移（建议分三次发布）

| 阶段 | 动作 | 读路径 | 回滚 |
|---|---|---|---|
| A | 建 `tb_user_phone`，回填；注册双写 `tb_user.phone` + `tb_user_phone`；`tb_user_info` 加 `id` | 仍旧读 `tb_user.phone` | 停双写，删新表 |
| B | 登录切到 `tb_user_phone`；`/user/info` 切到 `getByUserId` | 新路径 | 切回旧代码，旧表还在 |
| C | `tb_user.phone` 改可空、去掉唯一索引；观察一周后删列 | 只读 `tb_user_phone` | 从 `tb_user_phone` 回填 `tb_user.phone` |

阶段 C 的 SQL：

```sql
ALTER TABLE `tb_user` MODIFY COLUMN `phone` varchar(32) NULL;
ALTER TABLE `tb_user` DROP INDEX `uniqe_key_phone`;
-- 观察一周，再：
-- ALTER TABLE `tb_user` DROP COLUMN `phone`;
```

### 商铺缓存

- 换 key 前缀/结构时，先发代码，再 `SCAN` 清旧 key；不要反过来（清了旧 key，旧代码还在跑，会瞬间全量回源）。
- 布隆过滤器初始化在启动时做；如果 `tb_shop` 很大（几十万），改成分批灌入 + 启动后异步补齐，避免启动超时。
- 回滚缓存代码时，Redis 里的新结构 key 不影响旧代码（旧代码读旧前缀）；如果共用了前缀，先清空再回滚。

---

## 5.5 常见错误

| 现象 | 原因 | 处理 |
|---|---|---|
| 新用户 `/user/info` 永远空 | 还在 `getById(userId)`，PK 已经是 `id` | 改 `getByUserId` |
| 等级只能显示 true/false | `UserInfo.level` 还是 `Boolean` | 改 `Integer` |
| 商铺更新后一直旧值 | 读 key 带全局前缀，删 key 不带 | 统一用 `RedisKeyBuild` 或同一个字符串函数 |
| 新商铺 5 分钟内查不到 | 之前写过空值 key，save 没清 | `saveShop` 里删 `CACHE_SHOP_NULL_KEY + id` |
| 缓存里是空对象/字段全 null | V1 裸 JSON 和 V3 `RedisData` 共用一个 key | 换 key 版本或清旧 key |
| 高并发下 `StackOverflowError` | `queryWithMutex` 递归 | 改循环 |
| 锁偶尔提前失效，DB 被重复查 | 没抢到锁的线程在 `finally` 里 `unlock` | 加 `locked && isHeldByCurrentThread()` |
| 前端 id 末位变 0 | Long 直接 JSON 数字 | Long → String 序列化 |
| 启动报 `Invalid bound statement` | 新增 `UserPhoneMapper` 没被扫描 | 确认 `@MapperScan("com.hmdp.mapper")` 覆盖 |
| 布隆说存在但 DB 没有 | 正常误判（1%） | 空值缓存兜底，不用修 |

---

## 5.6 本章不做什么

- 不碰聊天 WebSocket 的鉴权逻辑，只保证 `UserHolder` 里的 `id` 类型不变（仍是 `Long`）。
- 不引入 ShardingSphere。`tb_user_phone` 单表足够；等第 6 章订单分片时再一起上。
- 不做手机号加密。plus 的 `tb_user_phone.phone` 是 `varchar(512)`，可能为加密预留；你如果要做，先把列宽改到 512，再在 `UserPhone` 的 setter/getter 里加解密，别在 SQL 里做。
- 不做多级缓存（Caffeine + Redis）。先把 Redis 这层打稳，L1 缓存等有明确热点数据再加。
