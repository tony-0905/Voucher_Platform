# 4. 公共层 + Redis + Redisson + ID

这一章是后面所有业务改造的地基。目标不是把 `hmdp-plus` 的 `common`、`redis-tool`、`redisson` 三个模块整套搬过来，而是**用你现在的类名和调用习惯，逐步换掉底层实现**，每一步都能单独编译、单独上线。

三条原则：

1. **先兼容，再替换。** `Result.fail("...")` 这种几十处调用不要一次性改成抛异常；先让新老写法并存。
2. **只封装现在用得到的。** plus 的 `RedisCache` 有 1300 行接口，你第一阶段有 15 个方法就够；剩下的用 `raw()` 兜底。
3. **plus 是参考，不是圣经。** 下面会标出 plus 里几个照抄会踩的坑（`hmdp-` 前缀、Lua 硬编码 key、`HmdpFrameException` 的 `message` 字段、workerId 分配脚本等）。

本章代码全部是参考片段，不直接改 `src/`。

---

## 4.0 改造顺序

| 步骤 | 内容 | 完成标志 |
|---|---|---|
| 1 | `Result` 泛型化 + 异常体系 + `BaseCode` | 老接口 JSON 不变，新代码能抛业务异常 |
| 2 | `RedisKeyManage` / `RedisKeyBuild` / `RedisCache` | 新代码不再手拼 key，`ShopServiceImpl` 能跑通 |
| 3 | Redisson 配置统一 + `ServiceLockTool` | 不再出现裸 `redissonClient.getLock(...)` |
| 4 | 布隆过滤器 + 空值缓存 | 随机不存在的 id 不打 DB |
| 5 | `SnowflakeIdGenerator` + Long 转 String | 前端拿到的 id 不丢精度 |
| 6 | `RDelayedQueue` 延迟队列 | 优惠券提醒 / 订单超时取消能跑 |

每一步之间没有强依赖，但建议按顺序做：第 2 步的 `RedisKeyBuild` 会被第 4、6 步复用。

---

## 4.1 公共层：Result、异常、枚举、常量

### 4.1.1 `Result` 泛型化，但不改前端契约

**你的文件**：`src/main/java/com/hmdp/dto/Result.java`

**现在**：

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Result {
    private Boolean success;
    private String errorMsg;
    private Object data;
    private Long total;

    public static Result ok() { ... }
    public static Result ok(Object data) { ... }
    public static Result ok(List<?> data, Long total) { ... }
    public static Result fail(String errorMsg) { ... }
}
```

问题不是“非泛型不能跑”，而是：

- Controller 返回 `Result`，Service 里 `Result.ok(shop)` 把类型信息全擦掉了，编译期发现不了“这里返回的是 `Result<Shop>` 还是 `Result<List<Shop>>`”。
- `fail` 只有字符串，业务错误码无处安放。
- `data` 是 `Object`，Swagger/OpenAPI 生成出来全是 `object`。

**改成**：保持 4 个字段和 JSON 结构完全不变，只加泛型和 `BaseCode` 重载。

```java
package com.hmdp.dto;

import com.hmdp.common.enums.BaseCode;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Result<T> {

    private Boolean success;
    private String errorMsg;
    private T data;
    private Long total;

    public static <T> Result<T> ok() {
        return new Result<>(true, null, null, null);
    }

    public static <T> Result<T> ok(T data) {
        return new Result<>(true, null, data, null);
    }

    public static <T> Result<T> ok(List<T> data, Long total) {
        return new Result<>(true, null, data, total);
    }

    public static <T> Result<T> fail() {
        return new Result<>(false, "系统繁忙，请稍后重试", null, null);
    }

    public static <T> Result<T> fail(String errorMsg) {
        return new Result<>(false, errorMsg, null, null);
    }

    public static <T> Result<T> fail(T data) {
        return new Result<>(false, null, data, null);
    }

    public static <T> Result<T> fail(BaseCode baseCode) {
        return new Result<>(false, baseCode.getMsg(), null, null);
    }
}
```

> `BaseCode` 在 4.1.3 定义；这里先引用，按顺序读下去就接上了。

**为什么这样改**：

- 静态方法 `ok(T)` 的擦除签名还是 `ok(Object)`，`fail(String)` 还是 `fail(String)`，现有调用一行不用改就能编译。
- `success` / `errorMsg` / `data` / `total` 四个字段没动，前端不用改。
- 暂时**不加** `code` 字段。想加也可以，但加 `@JsonInclude(NON_NULL)`，否则老前端会突然多一个 `"code":null`。第一阶段建议只让 `BaseCode` 负责错误文案，等前端愿意配合再回传 code。

**第一阶段保留 `com.hmdp.dto.Result` 这个包名**，只改泛型和静态方法，别同时改包名。阶段 2 拆模块时再用 IDE 全局 rename 到 `com.hmdp.common.result`，单独一次提交；两件事混在一起，diff 会很难审。

**参考 plus 文件**：
`hmdp-core-service/src/main/java/org/javaup/dto/Result.java`。plus 的 `Result` 也是非泛型改泛型、保留 `success/errorMsg/data/total`，思路可以直接用；但不要把它的 `BaseCode` 全量抄过来（见 4.1.3）。

**验证**：

```bash
mvn -q -DskipTests compile
curl -s http://localhost:8081/shop/1
```

返回 JSON 仍然是：

```json
{"success":true,"data":{...},"total":null}
```

字段名、层级不变，才算兼容。

---

### 4.1.2 异常体系：从 `return Result.fail` 到 `throw`

**你的文件**：

- `src/main/java/com/hmdp/config/WebExceptionAdvice.java`
- `src/main/java/com/hmdp/ws/ChatException.java`
- 所有 `service/impl/*.java` 里的 `return Result.fail("...")`

**现在**：

```java
@Slf4j
@RestControllerAdvice
public class WebExceptionAdvice {
    @ExceptionHandler(RuntimeException.class)
    public Result handleRuntimeException(RuntimeException e) {
        log.error(e.toString(), e);
        return Result.fail("服务器异常");
    }
}
```

问题是：业务失败和系统崩溃都走 `RuntimeException`，全返回“服务器异常”；`ChatException` 在 REST 里抛出来也会被吞成“服务器异常”，前端看不到“你们还不是好友”。

**改成**：三层异常 + 分类型 advice。

```java
package com.hmdp.common.exception;

import lombok.Getter;

@Getter
public class BaseException extends RuntimeException {

    private final Integer code;

    public BaseException(Integer code, String message) {
        super(message);
        this.code = code;
    }

    public BaseException(String message) {
        this(null, message);
    }

    public BaseException(String message, Throwable cause) {
        super(message, cause);
        this.code = null;
    }
}
```

```java
package com.hmdp.common.exception;

import com.hmdp.common.enums.BaseCode;

public class HmdpFrameException extends BaseException {

    public HmdpFrameException(BaseCode baseCode) {
        super(baseCode.getCode(), baseCode.getMsg());
    }

    public HmdpFrameException(String message) {
        super(message);
    }

    public HmdpFrameException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

```java
package com.hmdp.common.exception;

import lombok.Getter;

import java.util.List;

@Getter
public class ArgumentException extends BaseException {

    private final List<ArgumentError> errors;

    public ArgumentException(List<ArgumentError> errors) {
        super(400, "参数校验失败");
        this.errors = errors;
    }
}
```

```java
package com.hmdp.common.exception;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class ArgumentError {
    private String argumentName;
    private String message;
}
```

Advice 改成按类型处理：

```java
package com.hmdp.config;

import com.hmdp.common.enums.BaseCode;
import com.hmdp.common.exception.ArgumentException;
import com.hmdp.common.exception.ArgumentError;
import com.hmdp.common.exception.HmdpFrameException;
import com.hmdp.dto.Result;
import com.hmdp.ws.ChatException;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.validation.BindingResult;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@RestControllerAdvice
public class WebExceptionAdvice {

    @ExceptionHandler(HmdpFrameException.class)
    public Result<Void> handleBiz(HmdpFrameException e) {
        log.warn("业务异常: {}", e.getMessage());
        String message = e.getMessage() == null
                ? BaseCode.SYSTEM_BUSY.getMsg()
                : e.getMessage();
        return Result.fail(message);
    }

    @ExceptionHandler(ArgumentException.class)
    public Result<List<ArgumentError>> handleArgument(ArgumentException e) {
        return Result.fail(e.getErrors());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public Result<List<ArgumentError>> handleValid(MethodArgumentNotValidException e) {
        BindingResult bindingResult = e.getBindingResult();
        List<ArgumentError> errors = bindingResult.getFieldErrors().stream()
                .map(fieldError -> new ArgumentError(
                        fieldError.getField(),
                        fieldError.getDefaultMessage()))
                .collect(Collectors.toList());
        return Result.fail(errors);
    }

    // 聊天是 WebSocket，但 REST 里也可能抛，保留原始文案
    @ExceptionHandler(ChatException.class)
    public Result<Void> handleChat(ChatException e) {
        return Result.fail(e.getMessage());
    }

    @ExceptionHandler(Throwable.class)
    public Result<Void> handleAll(Throwable e, HttpServletRequest request) {
        log.error("未捕获异常 method={} url={}", request.getMethod(),
                request.getRequestURL(), e);
        return Result.fail(BaseCode.SYSTEM_BUSY);
    }
}
```

**为什么**：

- 业务代码以后只写 `throw new HmdpFrameException(BaseCode.SECKILL_STOCK_INSUFFICIENT)`，不用每个 Service 都记得 `return Result.fail`。
- 旧代码继续 `return Result.fail("...")`，完全兼容；不需要一次性重构所有调用点。
- `ChatException` 保留。它有自己的 WebSocket 错误帧协议（`ChatWsController#handleChatException`），不要硬塞进 `HmdpFrameException`。
- Boot 3 之后 `javax.servlet` 要换 `jakarta.servlet`，`javax.annotation.Resource` 换 `jakarta.annotation.Resource`。这是编译错误，不是运行时坑，升级时一起改。

**plus 的坑，别照抄**：

```java
// plus: HmdpFrameException.java
@EqualsAndHashCode(callSuper = true)
@Data
public class HmdpFrameException extends BaseException {
    private Integer code;
    private String message;   // ← 这里
    ...
    public HmdpFrameException(String message) {
        super(message);        // 只传给父类，没有给 this.message 赋值
    }
}
```

`@Data` 会给这个 `message` 字段生成 `getMessage()`，**覆盖** `Throwable.getMessage()`。于是 `new HmdpFrameException("库存不足")` 走父类构造器，而 `getMessage()` 读到的是字段 `null`，advice 返回的 `errorMsg` 就是 `null`。plus 里大量用 `new HmdpFrameException(BaseCode.X)`（这个构造器给字段赋了值）所以没暴露，但你只要写一次字符串构造器就会中招。

本节的写法**不要重复声明 `message` 字段**，直接用 `RuntimeException` 的 message。这是“参考 plus 但不照抄”的典型例子。

另外 plus 的 `BaseException(Integer code, String message, Throwable cause)` 收了 `code` 却没存，等于白传；上面的版本把 `code` 存成 `final` 字段。

**迁移规则**（很重要，不然会写乱）：

1. 新写的 Service 方法：抛 `HmdpFrameException`。
2. 老方法：先不动，继续 `return Result.fail`。
3. Controller 不写 `try/catch`，交给 advice。
4. 定时任务/消费者里不要吞异常：记录日志后继续或抛出，让上层决定重试。
5. `@ExceptionHandler(Throwable.class)` 只做兜底，不要在业务里 `catch (Throwable)`。

**参考 plus 文件**：
`hmdp-common/src/main/java/org/javaup/exception/BaseException.java`、`HmdpFrameException.java`、`ArgumentException.java`、`ArgumentError.java`；
`hmdp-core-service/src/main/java/org/javaup/config/WebExceptionAdvice.java`。

**验证**：

```bash
# 触发一个业务异常，比如查询不存在的商铺
curl -s http://localhost:8081/shop/999999
```

期望：`{"success":false,"errorMsg":"店铺不存在"}`，日志是 `WARN` 而不是一整段堆栈；数据库/Redis 真异常时才是 `ERROR` + “系统繁忙”。

---

### 4.1.3 枚举：只抽真正有分支的

**你的文件**：

- `src/main/java/com/hmdp/entity/VoucherOrder.java`（status 1~6 只有注释）
- `src/main/java/com/hmdp/entity/ChatMessage.java`（status 0/1）
- `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（“库存不足/不能重复下单”散落）
- `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`（`setStatus(0)` 魔法值）

**现在**：状态是 `Integer`，业务错误是字符串，靠注释沟通。

**改成**：只建三个枚举，别把 plus 的 `BaseCode` 全量搬。

```java
package com.hmdp.common.enums;

import lombok.Getter;

@Getter
public enum BaseCode {

    SUCCESS(0, "OK"),

    // 10xxx：商铺 / 优惠券 / 秒杀
    SHOP_NOT_EXIST(10001, "店铺不存在"),
    VOUCHER_NOT_EXIST(10002, "优惠券不存在"),
    SECKILL_NOT_BEGIN(10003, "秒杀尚未开始"),
    SECKILL_ENDED(10004, "秒杀已结束"),
    SECKILL_STOCK_INSUFFICIENT(10005, "库存不足"),
    SECKILL_REPEAT_ORDER(10006, "不能重复下单"),
    REQUEST_FREQUENT(10007, "请求过于频繁，请稍后再试"),

    // 20xxx：用户 / 聊天
    USER_NOT_EXIST(20001, "用户不存在"),
    LOGIN_CODE_ERROR(20002, "验证码错误"),
    PHONE_INVALID(20003, "手机号格式无效"),
    NOT_LOGIN(20004, "请先登录"),
    NOT_FRIEND(20005, "你们还不是好友"),

    // 90xxx：系统
    SYSTEM_BUSY(90001, "系统繁忙，请稍后重试");

    private final int code;
    private final String msg;

    BaseCode(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public static String msgOf(int code) {
        for (BaseCode value : values()) {
            if (value.code == code) {
                return value.msg;
            }
        }
        return "";
    }
}
```

```java
package com.hmdp.common.enums;

import lombok.Getter;

@Getter
public enum ChatMessageStatus {
    UNREAD(0, "未读"),
    READ(1, "已读");

    private final int code;
    private final String desc;

    ChatMessageStatus(int code, String desc) {
        this.code = code;
        this.desc = desc;
    }
}
```

`VoucherOrderStatus` 暂时**不建**。你的代码里目前没有任何 `voucherOrder.getStatus()` 的分支（项目还没做支付/取消），建了就是摆设。等第 6 章真的要做“未支付 15 分钟取消”时再建，枚举跟着业务走。

**为什么**：

- `BaseCode` 只放你实际会用的错误，10xxx/20xxx/90xxx 分段够用。plus 的 `BaseCode` 有 30 多个秒杀专用码，你现在的秒杀只有 3 个分支，抄过来只会增加维护面。
- 实体字段继续用 `Integer`，**不要**为了“优雅”把 `VoucherOrder.status` 改成枚举。MyBatis-Plus 虽然支持 `@EnumValue` / `IEnum`，但那会改变 SQL 参数类型和 JSON 序列化，前端和数据库都要跟着动。第一阶段不值得。
- 枚举只在 Service 边界用：`ChatMessageStatus.UNREAD.getCode()` 赋给实体，读出来再 `ChatMessageStatus` 判断。

**如果你确实想把枚举映射到数据库**（第二阶段再做）：

```java
@Getter
public enum VoucherOrderStatus implements IEnum<Integer> {
    UNPAID(1), PAID(2), USED(3), CANCELLED(4);
    private final int code;
    ...
    @Override
    public Integer getValue() { return code; }
}
```

并在 `application.yaml` 配 `mybatis-plus.configuration.default-enum-type-handler: org.apache.ibatis.type.EnumTypeHandler`（或 MP 的 `MybatisEnumTypeHandler`）。**这是一次数据库/接口契约变更，必须单独评估**，不要跟本章一起上。

**参考 plus 文件**：
`hmdp-common/src/main/java/org/javaup/enums/BaseCode.java`（看结构，不要抄数量）；
`hmdp-common/src/main/java/org/javaup/enums/` 下的 `VoucherStatus`、`OrderStatus`、`SubscribeStatus`（第 6、8 章会用到）。

**验证**：

- 单测：`BaseCode.msgOf(10005)` 返回“库存不足”，未知 code 返回 `""`。
- `grep -r "setStatus(0)" src/main/java` 应该只剩枚举转换处，不再有裸 `0`。

---

### 4.1.4 常量：key 和 TTL 分家

**你的文件**：`src/main/java/com/hmdp/utils/RedisConstants.java`

**现在**：

```java
public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;          // 分钟
    public static final Long LOGIN_USER_TTL = 30L;         // 分钟
    public static final Long CACHE_NULL_TTL = 5L;          // 分钟
    public static final Long LOCK_SHOP_TTL = 5L;           // 秒
    ...
}
```

三个问题：

1. **单位靠注释**。`LOCK_SHOP_TTL=5` 是秒，`CACHE_NULL_TTL=5` 是分钟，值一样、含义完全相反。调用方写错 `TimeUnit` 就是 5 分钟锁或 5 秒空缓存。
2. **key 和 TTL 混在一起**，`RedisConstants` 既当 key 注册表又当过期时间表。
3. 用 `Long` 装箱常量，没必要。

**改成**：key 进 `RedisKeyManage` 枚举，TTL 进 `CacheTtl`，用 `Duration` 带单位。

```java
package com.hmdp.common.constant;

import lombok.Getter;

@Getter
public enum RedisKeyManage {

    LOGIN_CODE("login:code:%s", "登录验证码"),
    LOGIN_TOKEN("login:token:%s", "登录用户"),
    CACHE_SHOP("cache:shop:%s", "商铺缓存"),
    CACHE_SHOP_NULL("cache:shop:null:%s", "商铺空值标记"),
    CACHE_SHOP_TYPE("cache:shop:type", "商铺类型"),
    LOCK_SHOP("lock:shop:%s", "商铺缓存重建锁"),
    SECKILL_STOCK("seckill:stock:%s", "秒杀库存"),
    SECKILL_ORDER("seckill:order:%s", "秒杀下单用户集合"),
    BLOG_LIKED("blog:liked:%s", "博客点赞"),
    FEED("feed:%s", "关注推送"),
    SHOP_GEO("shop:geo:%s", "商铺地理坐标"),
    // 注意：签到 key 是 "sign:{userId}:{yyyyMM}"，两个占位符
    USER_SIGN("sign:%s:%s", "用户签到（用户id + yyyyMM）");

    private final String key;
    private final String desc;

    RedisKeyManage(String key, String desc) {
        this.key = key;
        this.desc = desc;
    }
}
```

签到 key 要传两个参数，才能保持现在的 `sign:5:202612` 结构：

```java
String yyyyMM = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMM"));
RedisKeyBuild signKey = RedisKeyBuild.createRedisKey(
        RedisKeyManage.USER_SIGN, userId, yyyyMM);
```

```java
package com.hmdp.common.constant;

import java.time.Duration;

public final class CacheTtl {

    private CacheTtl() {
    }

    public static final Duration LOGIN_CODE = Duration.ofMinutes(2);
    public static final Duration LOGIN_TOKEN = Duration.ofMinutes(30);
    public static final Duration SHOP = Duration.ofMinutes(30);
    public static final Duration SHOP_NULL = Duration.ofMinutes(5);
    public static final Duration SHOP_TYPE = Duration.ofMinutes(60);
    public static final Duration SHOP_LOCK = Duration.ofSeconds(5);
}
```

**为什么**：

- `Duration` 自带单位，`redisCache.set(key, value, CacheTtl.SHOP)` 不会再把分钟写成秒。
- key 模板集中在一个枚举，`grep` 一个地方就能看到所有 Redis key；新增 key 必须改枚举，评审时看得见。
- 旧的 `RedisConstants` 不要立刻删。先标 `@Deprecated`，让旧代码继续编译：

```java
@Deprecated
public class RedisConstants {
    // 保持旧值，不要 alias 成 RedisKeyManage 的 "%s" 模板，
    // 否则老代码的 CACHE_SHOP_KEY + id 会拼出 "cache:shop:%s1"
    public static final String CACHE_SHOP_KEY = "cache:shop:";
    public static final String CACHE_SHOP_TYPE_KEY = "cache:shop:type";
    ...
}
```

等 `grep -r "RedisConstants" src/main/java` 清零后再删。

**注意 `SHOP_GEO` 的大小写**：你现在是 `"SHOP:GEO:"`，新枚举写成 `"shop:geo:%s"`。如果 Redis 里已经有 GEO 数据，改 key 等于丢数据。`queryShopType` 目前把 `x/y` 强制置空，GEO 分支没在用，所以风险低；但上线前要确认，要么保留原大小写，要么接受重建。

`SystemConstants.IMAGE_UPLOAD_DIR` 这种硬编码路径也顺手处理：不要留在常量类里，改成 `hmdp.upload.dir` 配置项，用 `@ConfigurationProperties` 注入。这个不属于 Redis 地基，但和第 9 章部署相关，先记着。

**参考 plus 文件**：
`hmdp-redis-tool-framework/hmdp-redis-framework/src/main/java/org/javaup/core/RedisKeyManage.java`。plus 把 TTL 也放在业务常量里，且 key 用 `%s` 占位；结构可以学，但它的秒杀 key 数量对你现在太多了。

**验证**：

```bash
grep -r "RedisConstants" src/main/java | wc -l
```

迁移过程中这个数字应该只减不增；最后为 0。

---

## 4.2 Redis 封装：RedisKeyManage / RedisKeyBuild / RedisCache

### 4.2.1 三个角色分别干什么

你现在到处是：

```java
String key = RedisConstants.CACHE_SHOP_KEY + id;
String json = redis.opsForValue().get(key);
redis.opsForValue().set(key, JSONUtil.toJsonStr(shop), 30, TimeUnit.MINUTES);
```

调用方要记住：前缀、拼接方式、序列化方式、TTL 单位。四个东西错一个就出 bug。

拆成三个角色：

| 角色 | 职责 | 你现在对应的东西 |
|---|---|---|
| `RedisKeyManage` | key 模板的唯一注册表 | `RedisConstants` 里的 `*_KEY` |
| `RedisKeyBuild` | 把模板 + 参数 + 环境前缀拼成最终 key | 手写字符串拼接 |
| `RedisCache` | 序列化/反序列化 + 常用命令 | `StringRedisTemplate` + `JSONUtil` 散落各处 |

**你的文件**：`src/main/java/com/hmdp/utils/CacheClient.java`、`ShopServiceImpl.java`、`UserServiceImpl.java`、`BlogServiceImpl.java`、`FollowServiceImpl.java`、`VoucherServiceImpl.java`、`ShopTypeServiceImpl.java`、`RefreshTokenInterceptor.java`、`AuthHandshakeInterceptor.java`

**现在**：每个 Service/拦截器自己注入 `StringRedisTemplate`，自己拼 key、自己 `JSONUtil.toJsonStr`。登录 token 的 key 在 `UserServiceImpl` 写、在 `RefreshTokenInterceptor` 和 `AuthHandshakeInterceptor` 读，改前缀时三处必须同步。

**改成**：新增 `com.hmdp.framework.redis` 包，业务只依赖 `RedisCache`。

#### 1）`RedisKeyBuild`

```java
package com.hmdp.framework.redis;

import cn.hutool.core.util.StrUtil;
import com.hmdp.common.constant.RedisKeyManage;
import lombok.Getter;

import java.util.Objects;

@Getter
public final class RedisKeyBuild {

    /**
     * 环境前缀，最终形态是 "hmdp-"。为空时不加前缀。
     */
    private static volatile String prefix = "";

    private final String relKey;

    private RedisKeyBuild(String relKey) {
        this.relKey = relKey;
    }

    public static void setPrefix(String p) {
        if (StrUtil.isBlank(p)) {
            prefix = "";
            return;
        }
        String normalized = p.endsWith("-") ? p.substring(0, p.length() - 1) : p;
        prefix = StrUtil.isBlank(normalized) ? "" : normalized + "-";
    }

    public static RedisKeyBuild createRedisKey(RedisKeyManage manage, Object... args) {
        return new RedisKeyBuild(rawKey(manage, args));
    }

    /**
     * 无占位符 / 基础设施 key 用这个，返回值直接给 redis-cli 或 Stream API。
     */
    public static String rawKey(RedisKeyManage manage, Object... args) {
        return prefix + String.format(manage.getKey(), args);
    }

    /**
     * 给非 key 模板的场景用，比如布隆过滤器名字。
     */
    public static String prefixed(String name) {
        return prefix + name;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        RedisKeyBuild that = (RedisKeyBuild) o;
        return relKey.equals(that.relKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(relKey);
    }
}
```

前缀初始化放在启动类，保证在任何 Bean 使用之前完成：

```java
package com.hmdp.config;

import com.hmdp.framework.redis.RedisKeyBuild;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;

public class RedisPrefixInitializer
        implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    @Override
    public void initialize(ConfigurableApplicationContext context) {
        String prefix = context.getEnvironment()
                .getProperty("hmdp.redis.prefix", "");
        RedisKeyBuild.setPrefix(prefix);
    }
}
```

```java
@SpringBootApplication
@MapperScan("com.hmdp.mapper")
@EnableAspectJAutoProxy(exposeProxy = true)
public class HmDianPingApplication {

    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(HmDianPingApplication.class);
        app.addInitializers(new RedisPrefixInitializer());
        app.run(args);
    }
}
```

`application.yaml`：

```yaml
hmdp:
  redis:
    prefix: hmdp
```

这样最终的 key 是 `hmdp-cache:shop:1`。

> 测试里不会走 `main` 方法，`@SpringBootTest` 默认不会执行 `addInitializers`。要么在测试类上挂 `@ContextConfiguration(initializers = RedisPrefixInitializer.class)`，要么在测试基类里手动 `RedisKeyBuild.setPrefix("hmdp")`，否则测试读写的 key 不带前缀，和生产不一致。

> 如果你讨厌静态上下文，第二阶段可以改成注入式 `RedisKeyBuilder`（`@Value` 注入前缀，业务注入 bean）。第一阶段照 plus 的静态工厂，调用点和 plus 一致，学习成本最低。

#### 2）`RedisCache`：先只定义你会用的方法

```java
package com.hmdp.framework.redis;

import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.List;

public interface RedisCache {

    <T> T get(RedisKeyBuild key, Class<T> type);

    void set(RedisKeyBuild key, Object value);

    void set(RedisKeyBuild key, Object value, Duration ttl);

    boolean setIfAbsent(RedisKeyBuild key, Object value, Duration ttl);

    boolean hasKey(RedisKeyBuild key);

    void del(RedisKeyBuild... keys);

    boolean expire(RedisKeyBuild key, Duration ttl);

    Long incrBy(RedisKeyBuild key, long delta);

    void putHash(RedisKeyBuild key, String hashKey, Object value, Duration ttl);

    <T> T getForHash(RedisKeyBuild key, String hashKey, Class<T> type);

    <T> List<T> getList(RedisKeyBuild key, Class<T> type);

    /**
     * 兜底出口：bitmap 签到、GEO、Stream 这些专用命令暂时还用原生 template。
     * 不要为了“统一”把它们硬塞进这个接口。
     */
    StringRedisTemplate raw();
}
```

> `UserServiceImpl` 登录时用的是 `opsForHash().putAll(key, map)`。要么给 `RedisCache` 再加一个 `putHash(RedisKeyBuild, Map<String, ?>, Duration)` 重载，要么暂时用 `raw().opsForHash().putAll(...)` 并自己 `expire`。不要为了这一个调用把整个登录逻辑重写。

实现（关键方法，不是全部）：

```java
package com.hmdp.framework.redis;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class RedisCacheImpl implements RedisCache {

    private final StringRedisTemplate redis;

    public RedisCacheImpl(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public <T> T get(RedisKeyBuild key, Class<T> type) {
        String value = redis.opsForValue().get(key.getRelKey());
        if (StrUtil.isBlank(value)) {
            return null;
        }
        if (String.class.equals(type)) {
            return type.cast(value);
        }
        return JSONUtil.toBean(value, type);
    }

    @Override
    public void set(RedisKeyBuild key, Object value) {
        redis.opsForValue().set(key.getRelKey(), toJson(value));
    }

    @Override
    public void set(RedisKeyBuild key, Object value, Duration ttl) {
        redis.opsForValue().set(key.getRelKey(), toJson(value), ttl);
    }

    @Override
    public boolean setIfAbsent(RedisKeyBuild key, Object value, Duration ttl) {
        Boolean result = redis.opsForValue()
                .setIfAbsent(key.getRelKey(), toJson(value), ttl);
        return Boolean.TRUE.equals(result);
    }

    @Override
    public boolean hasKey(RedisKeyBuild key) {
        return Boolean.TRUE.equals(redis.hasKey(key.getRelKey()));
    }

    @Override
    public void del(RedisKeyBuild... keys) {
        List<String> keyList = Arrays.stream(keys)
                .map(RedisKeyBuild::getRelKey)
                .toList();
        redis.delete(keyList);
    }

    @Override
    public boolean expire(RedisKeyBuild key, Duration ttl) {
        return Boolean.TRUE.equals(
                redis.expire(key.getRelKey(), ttl.toSeconds(), TimeUnit.SECONDS));
    }

    @Override
    public Long incrBy(RedisKeyBuild key, long delta) {
        return redis.opsForValue().increment(key.getRelKey(), delta);
    }

    @Override
    public void putHash(RedisKeyBuild key, String hashKey, Object value, Duration ttl) {
        redis.opsForHash().put(key.getRelKey(), hashKey, toJson(value));
        redis.expire(key.getRelKey(), ttl.toSeconds(), TimeUnit.SECONDS);
    }

    @Override
    public <T> T getForHash(RedisKeyBuild key, String hashKey, Class<T> type) {
        Object value = redis.opsForHash().get(key.getRelKey(), hashKey);
        if (value == null) {
            return null;
        }
        if (String.class.equals(type)) {
            return type.cast(value.toString());
        }
        return JSONUtil.toBean(value.toString(), type);
    }

    @Override
    public <T> List<T> getList(RedisKeyBuild key, Class<T> type) {
        String value = redis.opsForValue().get(key.getRelKey());
        if (StrUtil.isBlank(value)) {
            return new ArrayList<>();
        }
        return JSONUtil.toList(value, type);
    }

    @Override
    public StringRedisTemplate raw() {
        return redis;
    }

    private String toJson(Object value) {
        // String 必须原样存，不能 JSON 序列化成带引号的 "\"abc\""
        return value instanceof String ? (String) value : JSONUtil.toJsonStr(value);
    }
}
```

配置：

```java
package com.hmdp.config;

import com.hmdp.framework.redis.RedisCache;
import com.hmdp.framework.redis.RedisCacheImpl;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration
public class RedisConfig {

    @Bean
    public RedisCache redisCache(StringRedisTemplate stringRedisTemplate) {
        return new RedisCacheImpl(stringRedisTemplate);
    }
}
```

**为什么不用 plus 的 `@Primary` 双 template**：

plus 的 `RedisFrameWorkAutoConfig` 额外建了 `redisToolRedisTemplate` 和 `redisToolStringRedisTemplate`，是因为它的框架模块可能和业务模块各自有 template。你现在只有一个 Spring Boot 自动配置的 `StringRedisTemplate`，直接注入就行。多建一个 `@Primary` bean 只会让 `@Resource` 按名字注入的旧代码（你有很多字段叫 `redis`）行为不确定。

**为什么用 Hutool 而不是 fastjson**：

plus 的 `RedisCacheImpl` 用 `com.alibaba.fastjson.JSON`。你项目里已经是 `hutool-all`，`CacheClient` 也一直用 `JSONUtil`，没必要为了缓存封装再引入 fastjson（Boot 3 + fastjson 1.x 还有兼容性问题）。`JSONUtil` 对 `LocalDateTime` 的序列化在当前项目已经能跑通，继续用。

**String 不能 JSON 化**：`UserServiceImpl` 把用户信息放进 Redis Hash，值都是 String，登录拦截器用 `BeanUtil.fillBeanWithMap` 还原。如果 `putHash` 对 String 也 `JSONUtil.toJsonStr`，存进去会变成 `"123"`（带引号），`Long` 字段转换直接炸。plus 的 `value instanceof String ? (String) value : JSON.toJSONString(value)` 就是处理这个，必须保留。

#### 3）before / after：商铺更新删缓存

**现在**（`ShopServiceImpl#updateShop`）：

```java
updateById(shop);
Long id = shop.getId();
redis.delete(RedisConstants.CACHE_SHOP_KEY + id);
```

**改成**：

```java
updateById(shop);
Long id = shop.getId();
redisCache.del(
        RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_KEY, id),
        RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL_KEY, id)
);
```

**为什么连空值 key 一起删**：如果之前有人查过这个 id 且当时不存在，你写了 `cache:shop:null:{id}`。现在商铺创建/更新了，只删 `cache:shop:{id}`，空值标记还在，接下来 5 分钟所有请求都认为“商铺不存在”。plus 的 `update` 只删了 `CACHE_SHOP_KEY`，这是个真实的坑，别照抄。

**注意并发窗口**：`@Transactional` 里“更新 DB -> 删缓存”，如果删完缓存、事务还没提交，另一个请求读到旧 DB 又把旧值写回缓存，就会脏。这个问题不是本章能彻底解决的，第 5 章会讲延迟双删/Canal。现在至少做到“先更新 DB，再删缓存”，不要反顺序。

#### 4）before / after：商铺查询

**现在**：

```java
Shop shop = cacheClient.queryWithPassThrough(
        RedisConstants.CACHE_SHOP_KEY, id, Shop.class, this::getById,
        RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
if (shop == null) {
    return Result.fail("店铺不存在！");
}
return Result.ok(shop);
```

**改成**（先不带布隆和锁，完整版在 4.4.3）：

```java
RedisKeyBuild cacheKey =
        RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_KEY, id);
Shop shop = redisCache.get(cacheKey, Shop.class);
if (shop != null) {
    return Result.ok(shop);
}

shop = getById(id);
if (shop == null) {
    redisCache.set(
            RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL_KEY, id),
            "1", CacheTtl.SHOP_NULL);
    return Result.fail(BaseCode.SHOP_NOT_EXIST);
}
redisCache.set(cacheKey, shop, CacheTtl.SHOP);
return Result.ok(shop);
```

**`CacheClient` 怎么办**：

不要删。它是你学习缓存穿透/击穿/逻辑过期的活教材。但它现在有四个真实的 bug，生产路径不要再调它：

1. `queryWithMutex` 的 `finally` 在外层，**没拿到锁也会执行 `unLock`**。递归调用返回后，外层 finally 把内层（或别的线程）的锁删了。
2. `unLock` 是裸 `redis.delete(key)`，没有 owner 校验。互斥锁和逻辑过期重建都可能删掉别人的锁。
3. `queryWithLogicalExpire` 的锁 key 写死 `LOCK_SHOP_KEY + id`，忽略了传入的 `keyPrefix`。以后缓存券、用户也走这个方法，全部抢同一把 `lock:shop:{id}`。
4. `CACHE_REBUILD_EXECUTOR` 是 `Executors.newFixedThreadPool(10)`，无界队列、非守护线程，重建任务里的 `throw new RuntimeException(e)` 在 executor 里没人接。

处理方式：`ShopServiceImpl` 改走 `RedisCache`；`CacheClient` 标注 `@Deprecated`，第 5 章讲缓存策略时可以留着对照，但不要在新代码里注入它。如果暂时不想改 `ShopServiceImpl`，至少先修第 1、2 个 bug——这两个会直接造成并发错误。

**参考 plus 文件**：

- `hmdp-redis-tool-framework/hmdp-redis-framework/src/main/java/org/javaup/redis/RedisCache.java`
- `.../RedisCacheImpl.java`
- `.../RedisKeyBuild.java`
- `.../core/RedisKeyManage.java`
- `.../redis/config/RedisCacheAutoConfig.java`
- `hmdp-common/src/main/java/org/javaup/core/SpringUtil.java`（前缀读取）

**验证**：

```bash
# 1. 写缓存
curl -s http://localhost:8081/shop/1 > /dev/null

# 2. 看 key 和 TTL（应该是 hmdp-cache:shop:1）
redis-cli --scan --pattern 'hmdp-cache:shop:*'
redis-cli TTL hmdp-cache:shop:1

# 3. 看值是不是 JSON
redis-cli GET hmdp-cache:shop:1
```

再查一个不存在的 id，确认出现 `hmdp-cache:shop:null:999999` 且 TTL 约 5 分钟。更新商铺后，两个 key 都要消失。

---

### 4.2.2 `hmdp-` 前缀的坑（重点）

`RedisKeyBuild` 默认给所有 key 加 `hmdp-`，这不是换个名字那么简单。

#### 坑 1：旧 key 全部失效，缓存瞬间归零

你现在的 key 是 `cache:shop:1`，改完变成 `hmdp-cache:shop:1`。上线后第一波请求全部 miss，直接打 MySQL。秒杀场景更危险：`seckill:stock:1` 和 `hmdp-seckill:stock:1` 是两个 key，Java 读不到 Lua 扣的库存。

登录链路尤其容易漏：`UserServiceImpl` 写 `login:token:{token}`，`RefreshTokenInterceptor` 和 `AuthHandshakeInterceptor` 读同一个 key。只改写入方，不改读取方，登录后立刻 401，WebSocket 握手也连不上。迁移前缀时把这三处一起改。

迁移粒度按**业务闭环**，不要按类逐个改：一个 key 的所有读写方（Service、拦截器、Lua、定时任务）一起切换。最怕的是“查询读新 key、更新删旧 key”，看起来都改了，实际永远不一致。

三种处理，按环境选：

```bash
# 开发/测试：直接清 Redis（确认没有别的业务共用）
redis-cli FLUSHDB

# 预发/生产：低峰期迁移（单机 Redis 可用；集群 RENAME 跨 slot 会失败）
redis-cli --scan --pattern 'cache:shop:*' | while read k; do
  redis-cli RENAME "$k" "hmdp-$k"
done

# 或者：接受冷缓存，低峰发布 + 提前预热热点 key
```

不要用 `KEYS *` 扫生产。`--scan` 也会占用 CPU，但至少不阻塞。

#### 坑 2：Lua 脚本里硬编码的 key 不会自动加前缀

你的 `src/main/resources/seckill.lua`：

```lua
local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId
...
redis.call('xadd', 'stream.orders', '*', ...)
```

Java 侧如果开始用 `hmdp-seckill:stock:1`，Lua 还在写 `seckill:stock:1`，结果就是：Lua 判断库存永远“不足”，或者 Java 查的库存和 Lua 扣的不是同一个。

正确做法：**让 Java 把完整 key 作为 `KEYS` 传进去，Lua 不再拼 key**。

```lua
-- seckill.lua（参考）
local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]

local stockKey = KEYS[1]
local orderKey = KEYS[2]
local streamKey = KEYS[3]

local stock = redis.call('get', stockKey)
if (stock == false or stock == nil or tonumber(stock) <= 0) then
    return 1
end

if (redis.call('sismember', orderKey, userId) == 1) then
    return 2
end

redis.call('incrby', stockKey, -1)
redis.call('sadd', orderKey, userId)
redis.call('xadd', streamKey, '*', 'userId', userId, 'voucherId', voucherId, 'id', orderId)
return 0
```

```java
// Java 调用（参考）
String stockKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_STOCK, voucherId).getRelKey();
String orderKey = RedisKeyBuild.createRedisKey(RedisKeyManage.SECKILL_ORDER, voucherId).getRelKey();
String streamKey = "stream.orders"; // 见坑 3：流 key 要么统一加前缀，要么统一不加

Long result = redis.execute(
        SECKILL_SCRIPT,
        List.of(stockKey, orderKey, streamKey),
        voucherId.toString(),
        userId.toString(),
        String.valueOf(orderId)
);
```

这也是 Redis Cluster 的要求：Lua 里用到的 key 必须在 `KEYS` 里声明，否则集群无法正确路由。你现在是单机，但改成 `KEYS` 不亏。

#### 坑 3：Stream key 只加了一半前缀

`VoucherOrderServiceImpl` 的消费者写死 `"stream.orders"`，`seckill.lua` 也写死 `'stream.orders'`。如果你只给缓存 key 加前缀，Stream 还是裸的，勉强能跑；如果哪天把 Stream key 也纳入 `RedisKeyBuild`，生产者写 `hmdp-stream.orders`、消费者还读 `stream.orders`，消息就永远堆在新 key 里没人消费。

规则：**Stream/队列这类基础设施 key 要么全部走同一套命名，要么全部保持裸名，不能一半一半。** 建议它们也进 `RedisKeyManage`（无占位符的 key 用 `rawKey` 方法），生产者和消费者引用同一个枚举。

顺手修一个现有 bug：`handlerPendingList()` 里 `XACK` 的流名写成了 `"s1"`，而消息在 `stream.orders`，`XACK` 对不存在的流静默返回 0，孤儿消息永远躺在 PEL。改 key 的时候把它改成同一个常量。

#### 坑 4：`String.format` 遇到 `%`

`RedisKeyBuild.createRedisKey` 内部是 `String.format(manage.getKey(), args)`。如果 key 模板里出现裸 `%`（比如 `cache:shop:100%`），会抛 `UnknownFormatConversionException`。key 模板只允许 `%s`，并且**不要把用户输入拼进模板**，只作为参数传。

`args` 为 `null` 时 `%s` 会输出 `"null"`，不会抛异常，但会产生 `cache:shop:null` 这种脏 key。调用前校验 id 非空。

#### 坑 5：前缀被加了两次

如果枚举 key 写成 `hmdp-cache:shop:%s`，`RedisKeyBuild` 再加 `hmdp-`，最终是 `hmdp-hmdp-cache:shop:1`。约定：**枚举里永远不带环境前缀**。可以在 `setPrefix` 里加一条启动日志，把最终前缀打出来，方便排查。

#### 坑 6：`getRedisKey` 不经过 `format`

plus 的 `RedisKeyBuild.getRedisKey(RedisKeyManage)` 直接返回 `prefix + manage.getKey()`，带 `%s`。它只适合无占位符的 key，拿它去 `delete` 会删一个不存在的 key。本节的 `createRedisKey` 统一走格式化；无占位符的 key 也传空参数即可。

#### 坑 7：集群 hash tag 是另一个决定，不要现在顺手加

plus 的秒杀 key 用 `seckill:stock:{%s}`，`{}` 是 Redis Cluster 的 hash tag，保证同一张券的 stock/order/voucher key 落在同一个 slot，Lua 才能执行。

你现在是单机 Redis，加 `{}` 只会让 key 变成 `hmdp-seckill:stock:{1}`，和旧数据又不一致。**决定要不要集群之后再统一加**，不要一半 key 有 `{}` 一半没有。如果确定未来上集群，就在这次迁移里一次性把秒杀相关 key 和 Lua 全部改成 hash tag，并接受旧 key 失效。

#### 坑 8：监控和清理也要认前缀

`redis-cli --scan --pattern 'cache:shop:*'` 这种运维脚本、Grafana 的 key 统计、定时清理任务，都要同步改成 `hmdp-*`。否则你会以为缓存没了，其实只是看错了前缀。

---

## 4.3 Redisson：从裸 `RLock` 到 `ServiceLock`

### 4.3.1 先把 `RedissonConfig` 的地址统一

**你的文件**：`src/main/java/com/hmdp/config/RedissonConfig.java`

**现在**：

```java
@Configuration
public class RedissonConfig {
    @Bean
    public RedissonClient redissonClient() {
        Config config = new Config();
        config.useSingleServer().setAddress("redis://192.168.100.101:6379");
        return Redisson.create(config);
    }
}
```

四个问题：

1. 地址写死，和 `application.yaml` 里的 `spring.redis.host` 是两份配置。改了一个忘了另一个，Redisson 锁和 Spring Cache 就连到不同 Redis。
2. 没有密码、database、超时配置。
3. 没有 `destroyMethod`，devtools 热重启/应用关闭时 Netty 线程和连接不会优雅释放。
4. Boot 3 的 Redis 配置前缀从 `spring.redis` 变成了 `spring.data.redis`，旧 yaml 不改会静默连 `localhost:6379`。

**改成**：

```java
package com.hmdp.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RedissonConfig {

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient(RedisProperties redisProperties) {
        Config config = new Config();
        config.useSingleServer()
                .setAddress("redis://" + redisProperties.getHost() + ":"
                        + redisProperties.getPort())
                .setDatabase(redisProperties.getDatabase())
                .setPassword(redisProperties.getPassword())
                .setConnectTimeout(2000)
                .setTimeout(3000);
        config.setLockWatchdogTimeout(30_000);
        return Redisson.create(config);
    }
}
```

`application.yaml`（Boot 3）：

```yaml
spring:
  data:
    redis:
      host: 192.168.100.101
      port: 6379
      database: 0
      # password: xxx
      lettuce:
        pool:
          max-active: 10
          max-idle: 10
          min-idle: 1
```

**另一个选择**：直接用 `redisson-spring-boot-starter`（3.52.x），它会读 `spring.data.redis` 自动建 `RedissonClient`，你可以把 `RedissonConfig` 整个删掉。需要自定义线程池时用 `RedissonAutoConfigurationCustomizer`。两种方式二选一，**不要同时存在两个 `RedissonClient` bean**。

你现在的 `pom.xml` 是 `redisson 3.13.6`，Boot 2.6 时代的东西。升 Boot 3 时一起升到 3.52.x；3.13.6 的 Netty/Jackson 依赖和 Boot 3 冲突，别指望它能跑。

**参考 plus 文件**：
`hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-redisson-common-framework/src/main/java/org/javaup/config/RedissonCommonAutoConfiguration.java`。它用 `RedisProperties` 拼地址，思路可用；但它没加 `destroyMethod`，这点别学。

**验证**：

```bash
# 启动后确认 Redisson 连的是同一个 Redis
redis-cli CLIENT LIST | findstr 192.168.100.101
```

把 yaml 里的密码改错，启动应该失败，而不是静默连上。再确认 `spring.redis` 在 yaml 里已经不存在。

---

### 4.3.2 `ServiceLocker` / `ServiceLockTool` / `@ServiceLock`

**你的文件**：

- `src/main/java/com/hmdp/utils/SimpleRedisLock.java`
- `src/main/java/com/hmdp/utils/ILcok.java`（拼写是 `ILcok`，不是 `ILock`）
- `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（220 行、377 行裸 `RLock`）

**现在**：

```java
RLock lock = redissonClient.getLock("lock:order:" + userId);
boolean isLock = lock.tryLock();
if (!isLock) {
    log.error("不允许重复下单");
    return;
}
try {
    proxy.createVoucherOrder(voucherOrder);
} finally {
    lock.unlock();
}
```

问题：

- key 是裸字符串，没有环境前缀，和别的服务可能撞。
- `tryLock()` 无参 = 等待 0、开看门狗。数据库事务如果卡住，锁会一直续期到 JVM 挂掉。
- `finally` 里直接 `unlock()`，没有 `isHeldByCurrentThread()`。如果锁已经过期（GC 停顿/Redis 抖动），`unlock` 会抛 `IllegalMonitorStateException`，把业务异常盖掉。
- 锁的粒度是“用户”，同一用户买两张不同券也被串行化。重复下单的判定应该是 `(userId, voucherId)`。
- `SimpleRedisLock` 是自己实现的 SETNX + Lua 解锁，锁 TTL 固定 5 秒，没有续期；`ILcok` 这个接口只有它在用，拼写还错了。它适合学习，不适合生产。

**改成**：引入四个东西，但先只实现两种锁。

#### 1）锁类型

```java
package com.hmdp.framework.lock;

public enum LockType {
    Reentrant,  // 可重入，最常用
    Fair,       // 公平锁，先到先得
    Read,       // 读写锁的读锁
    Write       // 读写锁的写锁
}
```

| 类型 | Redisson 对象 | 适合 | 不适合 |
|---|---|---|---|
| `Reentrant` | `getLock` | 下单串行化、缓存重建 | 对公平性有严格要求 |
| `Fair` | `getFairLock` | 防重复提交、库存变更 | 高吞吐（排队成本高） |
| `Read` | `getReadWriteLock().readLock()` | 读多写少的配置 | 缓存读取（没必要加锁） |
| `Write` | `getReadWriteLock().writeLock()` | 与 Read 配套的写 | 秒杀热点 |

你第一阶段只需要 `Reentrant` 和 `Fair`。`Read/Write` 先把枚举留着，等真的有“配置中心 + 本地缓存”场景再实现，别为了齐全写四个类。

#### 2）`ServiceLocker` 接口

```java
package com.hmdp.framework.lock;

import org.redisson.api.RLock;

import java.util.concurrent.TimeUnit;

public interface ServiceLocker {

    RLock getLock(String lockKey);

    boolean tryLock(String lockKey, long waitTime, TimeUnit unit);

    boolean tryLock(String lockKey, long waitTime, long leaseTime, TimeUnit unit);

    void unlock(String lockKey);
}
```

> 参数顺序注意：plus 的 `ServiceLocker.tryLock` 是 `(lockKey, TimeUnit, waitTime)`，本节按更常见的 `(lockKey, waitTime, TimeUnit)` 定义。照抄 plus 的实现类时要把参数顺序一起改，别只改接口。

实现（可重入）：

```java
package com.hmdp.framework.lock;

import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.util.concurrent.TimeUnit;

public class RedissonReentrantLocker implements ServiceLocker {

    private final RedissonClient redissonClient;

    public RedissonReentrantLocker(RedissonClient redissonClient) {
        this.redissonClient = redissonClient;
    }

    @Override
    public RLock getLock(String lockKey) {
        return redissonClient.getLock(lockKey);
    }

    @Override
    public boolean tryLock(String lockKey, long waitTime, TimeUnit unit) {
        try {
            return getLock(lockKey).tryLock(waitTime, unit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public boolean tryLock(String lockKey, long waitTime, long leaseTime, TimeUnit unit) {
        try {
            return getLock(lockKey).tryLock(waitTime, leaseTime, unit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public void unlock(String lockKey) {
        RLock lock = getLock(lockKey);
        if (lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }
}
```

`unlock` 里加 `isHeldByCurrentThread()` 是**必须的**。plus 的实现没有这一步，直接在 `finally` 里 `lock.unlock()`，锁过期时会抛异常。

#### 3）`ServiceLockTool`

```java
package com.hmdp.framework.lock;

import com.hmdp.common.enums.BaseCode;
import com.hmdp.common.exception.HmdpFrameException;
import com.hmdp.framework.redis.RedisKeyBuild;
import org.redisson.api.RLock;

import java.util.concurrent.TimeUnit;

public class ServiceLockTool {

    private final ServiceLockFactory factory;

    public ServiceLockTool(ServiceLockFactory factory) {
        this.factory = factory;
    }

    public void execute(TaskRun task, String name, String[] keys, long waitSeconds) {
        String lockName = buildLockName(name, keys);
        ServiceLocker locker = factory.getLock(LockType.Reentrant);
        if (!locker.tryLock(lockName, waitSeconds, TimeUnit.SECONDS)) {
            throw new HmdpFrameException(BaseCode.REQUEST_FREQUENT);
        }
        try {
            task.run();
        } finally {
            locker.unlock(lockName);
        }
    }

    public <T> T submit(TaskCall<T> task, String name, String[] keys, long waitSeconds) {
        String lockName = buildLockName(name, keys);
        ServiceLocker locker = factory.getLock(LockType.Reentrant);
        if (!locker.tryLock(lockName, waitSeconds, TimeUnit.SECONDS)) {
            throw new HmdpFrameException(BaseCode.REQUEST_FREQUENT);
        }
        try {
            return task.call();
        } finally {
            locker.unlock(lockName);
        }
    }

    /**
     * 需要自己控制 tryLock / 双重检查时用这个，别在业务里直接 redissonClient.getLock。
     */
    public RLock getLock(LockType lockType, String name, String[] keys) {
        return factory.getLock(lockType).getLock(buildLockName(name, keys));
    }

    private String buildLockName(String name, String[] keys) {
        return RedisKeyBuild.prefixed("SERVICE_LOCK:" + name + ":" + String.join(":", keys));
    }
}
```

```java
@FunctionalInterface
public interface TaskRun {
    void run();
}

@FunctionalInterface
public interface TaskCall<T> {
    T call();
}
```

工厂：

```java
public class ServiceLockFactory {

    private final ManageLocker manageLocker;

    public ServiceLocker getLock(LockType type) {
        return switch (type) {
            case Fair -> manageLocker.getFairLocker();
            case Read -> manageLocker.getReadLocker();
            case Write -> manageLocker.getWriteLocker();
            default -> manageLocker.getReentrantLocker();
        };
    }
}
```

`ManageLocker` 就是初始化四个 `ServiceLocker` 并存进 `Map`，照 plus 的 `ManageLocker` 写即可。

#### 4）`@ServiceLock` 注解

```java
package com.hmdp.framework.lock;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.concurrent.TimeUnit;

@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface ServiceLock {

    LockType lockType() default LockType.Reentrant;

    String name() default "";

    String[] keys();

    long waitTime() default 1;

    TimeUnit timeUnit() default TimeUnit.SECONDS;
}
```

切面照 plus 的 `ServiceLockAspect`：解析 `keys` 里的 SpEL（`#userId`、`#order.voucherId`），拼锁名，`tryLock`，`finally` 解锁。**不要**把 plus 的 `LockTimeOutStrategy`、`customLockTimeoutStrategy` 全搬，第一阶段统一“拿不到锁就抛 `REQUEST_FREQUENT`”就够了。

SpEL 依赖参数名：

- Spring Boot 父 POM 默认给编译器加 `-parameters`，`#userId` 能用。
- 如果你改过 `maven-compiler-plugin`，确认 `<parameters>true</parameters>`。
- 拿不到参数名时，plus 自己写了一个 `ExtParameterNameDiscoverer` 去读字节码局部变量表；你可以照搬，但优先用 `-parameters`。

锁的业务名统一放常量，别在注解里写裸字符串：

```java
package com.hmdp.common.constant;

public final class DistributedLockConstants {

    private DistributedLockConstants() {
    }

    public static final String CREATE_VOUCHER_ORDER = "create_voucher_order";
    public static final String REBUILD_SHOP_CACHE = "rebuild_shop_cache";
    public static final String CANCEL_VOUCHER_ORDER = "cancel_voucher_order";
}
```

#### 5）before / after：下单锁

**现在**（`VoucherOrderServiceImpl#handleVoucherOrder`）：

```java
Long userId = voucherOrder.getUserId();
RLock lock = redissonClient.getLock("lock:order:" + userId);
boolean isLock = lock.tryLock();
if (!isLock) {
    log.error("不允许重复下单");
    return;
}
try {
    proxy.createVoucherOrder(voucherOrder);
} finally {
    lock.unlock();
}
```

**改成**（编程式）：

```java
Long userId = voucherOrder.getUserId();
Long voucherId = voucherOrder.getVoucherId();

serviceLockTool.execute(
        () -> proxy.createVoucherOrder(voucherOrder),
        DistributedLockConstants.CREATE_VOUCHER_ORDER,
        new String[]{String.valueOf(userId), String.valueOf(voucherId)},
        1
);
```

或者注解式（注意必须通过代理调用，`AopContext.currentProxy()` 或注入自身）：

```java
@ServiceLock(
        name = DistributedLockConstants.CREATE_VOUCHER_ORDER,
        keys = {"#order.userId", "#order.voucherId"},
        waitTime = 1
)
@Transactional
public void createVoucherOrder(VoucherOrder order) {
    ...
}
```

编程式和注解式**二选一**。两个都加不会立刻出错（Reentrant 可重入），但会多一次 Redis 往返；如果哪天把锁类型改成 Fair，重入行为更绕，别给自己找麻烦。

**为什么锁 key 要带 `voucherId`**：重复下单的定义是“同一用户同一张券”。只锁 `userId` 会把“同用户买两张不同券”也串行化，吞吐白白下降。

**但你的数据库现在没有这个唯一索引**：`src/main/resources/db/hmdp.sql` 的 `tb_voucher_order` 只有主键，没有 `(user_id, voucher_id)` 唯一约束。锁只是减少并发冲突，不是最终防线。上线前要先查重、再加唯一索引：

```sql
-- 先确认没有重复数据，否则加索引会失败
SELECT user_id, voucher_id, COUNT(*)
FROM tb_voucher_order
GROUP BY user_id, voucher_id
HAVING COUNT(*) > 1;

ALTER TABLE tb_voucher_order
ADD UNIQUE KEY uk_user_voucher (user_id, voucher_id);
```

有了唯一索引，即使锁过期/Redis 抖动，重复插入也会被数据库拒绝；业务代码捕获 `DuplicateKeyException` 转成“不能重复下单”即可。

**为什么锁要在事务外层**：`@ServiceLock` 切面 `@Order(-10)`，`@Transactional` 默认 order 是 `Ordered.LOWEST_PRECEDENCE`，所以锁先拿、事务后开、事务提交后锁才释放。顺序反了会出现“事务还没提交，锁已经放了，另一个线程读到旧数据”。

**关于 `waitTime`**：plus 的 `ServiceLockTool.execute` 默认等 20 秒。请求线程等 20 秒是不可接受的，网关/前端早超时了。下单路径用 0~1 秒，拿不到就快速失败。后台对账任务可以等久一点。

**关于消费者里的锁失败**：`VoucherOrderServiceImpl` 的 Stream 消费者拿到锁失败时只是 `log.error` 然后返回，外层接着 `XACK`，消息就丢了。改成 `ServiceLockTool` 后，拿不到锁会抛 `HmdpFrameException`，消费者会进 `handlerPendingList()` 重试，这是正确行为。**不要让消费者吞掉锁超时异常。**

**`SimpleRedisLock` / `ILcok` 怎么处理**：

- 生产路径不再 `new SimpleRedisLock(...)`。
- 文件可以保留作为学习对照，标注 `@Deprecated`。
- 第 9 章清理时删除；`ILcok` 拼写错误没有外部引用，删掉不影响。
- `unLock.lua` 可以留着，Redisson 内部有自己的 Lua，不冲突。

**参考 plus 文件**：

- `hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-service-lock-framework/src/main/java/org/javaup/servicelock/ServiceLocker.java`
- `.../servicelock/LockType.java`
- `.../servicelock/annotion/ServiceLock.java`
- `.../servicelock/aspect/ServiceLockAspect.java`
- `.../servicelock/impl/RedissonReentrantLocker.java`
- `.../util/ServiceLockTool.java`
- `.../config/ServiceLockAutoConfiguration.java`
- `hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-redisson-common-framework/src/main/java/org/javaup/core/ManageLocker.java`

**验证**：

```java
// 单测：两个线程抢同一把锁
@ServiceLock(name = "test_lock", keys = {"#id"}, waitTime = 0)
public void doWork(Long id) { ... }
```

期望：一个线程成功，另一个抛“请求过于频繁”；Redis 里能看到 `hmdp-SERVICE_LOCK:test_lock:1`，执行完后 key 消失。

---

### 4.3.3 看门狗：`tryLock()` 到底会不会自动续期

Redisson 的规则：

| 写法 | 等待时间 | 租约 | 看门狗 |
|---|---|---|---|
| `lock.lock()` | 一直等 | 无 | 开 |
| `lock.lock(30, TimeUnit.SECONDS)` | 一直等 | 30 秒 | 关 |
| `lock.tryLock()` | 0 | 无 | 开 |
| `lock.tryLock(1, TimeUnit.SECONDS)` | 1 秒 | 无 | 开 |
| `lock.tryLock(1, 30, TimeUnit.SECONDS)` | 1 秒 | 30 秒 | 关 |

“开看门狗”= Redisson 每 `lockWatchdogTimeout / 3`（默认 10 秒）给锁续期到 30 秒，直到你 `unlock()` 或客户端关闭。

你现在的 `lock.tryLock()` 就是“等待 0 + 看门狗”。对短事务没问题；但有两个风险：

1. **业务卡死，锁永远不释放。** 看门狗只看 JVM 还活着，不看业务是否死循环。数据库连接池耗尽、HTTP 调用没超时，锁会一直续期。解决：给业务设超时，或者用 `tryLock(wait, lease, unit)` 显式租约。
2. **GC 停顿超过 30 秒，锁过期。** 另一个线程进来，两个线程同时改数据。看门狗不是数据库事务，不能替代唯一索引/乐观锁。

建议：

- 下单、缓存重建这类秒级事务：保留看门狗，但业务必须设超时。
- 批处理、对账、远程调用：用显式 `leaseTime`，并且代码里保证幂等。
- 无论哪种，`unlock` 前判断 `isHeldByCurrentThread()`。
- 不要用 `lock.lock()` 无参死等，请求线程必须有 `waitTime`。

**验证**：

```java
RLock lock = redissonClient.getLock("hmdp-test-watchdog");
lock.lock();
try {
    Thread.sleep(60_000); // 60 秒，超过默认 30 秒
} finally {
    lock.unlock();
}
```

执行期间在 Redis 里看 `TTL hmdp-test-watchdog`，应该一直在 20~30 秒之间跳动（续期），而不是掉到 0。执行完后 key 消失。

---

### 4.3.4 重复执行限制：`@RepeatExecuteLimit`

**你的文件**：`src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`、`FollowServiceImpl.java`、`BlogServiceImpl.java`

**现在**：

- 秒杀靠 Lua 的 `sismember` 防重复，够用。
- 但“取消订单”“关注/取关”“发博客”这些接口，用户快速点两下就会执行两次；现在只靠数据库查重或前端按钮禁用。

**改成**：加一个防重复提交注解，语义是“同一业务 key 在 `durationTime` 秒内只允许成功执行一次”。

```java
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface RepeatExecuteLimit {

    String name() default "";

    String[] keys();

    /** 成功后的封禁时长，单位秒；0 表示只防并发，不防重复 */
    long durationTime() default 0L;

    String message() default "提交频繁，请稍后重试";
}
```

切面逻辑（简化）：

```java
@Around("@annotation(repeatLimit)")
public Object around(ProceedingJoinPoint joinPoint, RepeatExecuteLimit repeatLimit) throws Throwable {
    // buildLockName 用 SpEL 解析 keys，和 ServiceLockAspect 共用同一套逻辑
    String lockName = buildLockName(joinPoint, repeatLimit);
    String flagKey = RedisKeyBuild.prefixed("repeat_flag:" + lockName);

    // 1. 先查成功标记
    if ("success".equals(redissonDataHandle.get(flagKey))) {
        throw new HmdpFrameException(repeatLimit.message());
    }

    // 2. 本地锁 + 分布式公平锁，防止同一瞬间多个请求都通过
    ReentrantLock localLock = localLockCache.getLock(lockName, true);
    if (!localLock.tryLock()) {
        throw new HmdpFrameException(repeatLimit.message());
    }
    try {
        ServiceLocker locker = factory.getLock(LockType.Fair);
        if (!locker.tryLock(lockName, 0, TimeUnit.SECONDS)) {
            throw new HmdpFrameException(repeatLimit.message());
        }
        try {
            if ("success".equals(redissonDataHandle.get(flagKey))) {
                throw new HmdpFrameException(repeatLimit.message());
            }
            Object result = joinPoint.proceed();
            if (repeatLimit.durationTime() > 0) {
                redissonDataHandle.set(flagKey, "success",
                        repeatLimit.durationTime(), TimeUnit.SECONDS);
            }
            return result;
        } finally {
            locker.unlock(lockName);
        }
    } finally {
        localLock.unlock();
    }
}
```

> `redissonDataHandle` 就是 `redissonClient.getBucket(key).get()/set()` 的薄封装，`localLockCache` 是 Caffeine 本地锁。不想引入 Caffeine 可以去掉本地锁，只保留 Redis 公平锁；本地锁只是减少跨网络抢锁，不是正确性必需。

使用示例（取消订单）：

```java
@RepeatExecuteLimit(
        name = "cancel_voucher_order",
        keys = {"#userId", "#orderId"},
        durationTime = 10
)
@Transactional
public void cancelOrder(Long userId, Long orderId) {
    // 查订单 -> 校验状态 -> 更新为已取消 -> 回库存
}
```

**为什么不用 `durationTime = 0` 就完事**：

`durationTime = 0` 时切面只加锁、不写成功标记。它能防“同一瞬间两个请求同时进来”，但防不了“第一个执行完、锁释放后，用户 100ms 后又点一次”。要防重复提交，必须 `durationTime > 0`。plus 的注解默认 0，很多人抄完以为生效了，其实只防了并发。

**为什么标记在成功后写**：

业务抛异常时不能写 `success`，否则用户第一次失败、第二次重试也被拦住。放在 `joinPoint.proceed()` 之后、`return` 之前，符合“成功才封禁”。

**坑**：

- 切面加 `@Order(-11)`，保证在事务外层：先拦重复请求，再开事务；事务提交后才释放锁。
- 自调用不生效。`this.cancelOrder(...)` 不会走切面，必须通过代理（`AopContext.currentProxy()` 或单独 bean）。
- `keys` 一定要带业务 id。只写 `#userId` 会让该用户所有取消操作共用一个标记。
- 标记 key 和锁 key 都要带环境前缀，否则多环境共用一个 Redis 时会互相拦。
- `LocalLockCache` 用 Caffeine 存 `ReentrantLock`，key 基数不能无限大；`(userId, orderId)` 这种组合要评估内存，必要时只保留 Redis 锁。
- 这个注解不能替代数据库唯一索引。它只是减少重复请求，最终一致性仍靠 DB 约束/状态机。

**参考 plus 文件**：

- `hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-repeat-execute-limit-framework/src/main/java/org/javaup/repeatexecutelimit/annotion/RepeatExecuteLimit.java`
- `.../aspect/RepeatExecuteLimitAspect.java`
- `hmdp-common/src/main/java/org/javaup/constant/RepeatExecuteLimitConstants.java`
- `hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-redisson-common-framework/src/main/java/org/javaup/locallock/LocalLockCache.java`

**验证**：

```bash
# 1 秒内连点两次取消订单
curl -X POST http://localhost:8081/voucher-order/cancel/1
curl -X POST http://localhost:8081/voucher-order/cancel/1
```

第二次应返回“提交频繁，请稍后重试”；`redis-cli TTL hmdp-repeat_flag:...` 约等于 10 秒；10 秒后再点可以成功（如果订单状态允许）。

---

## 4.4 布隆过滤器：挡住“随机不存在的 id”

### 4.4.1 什么时候需要

空值缓存只能挡住“同一个不存在的 id 反复查”。如果攻击者每次换一个 id（`/shop/1`、`/shop/2`、...、`/shop/99999999`），每个 id 都要查一次数据库，空值缓存命中率是 0。

布隆过滤器的作用：用 O(1) 判断“这个 id **一定不存在**”或“可能存在”。

- 返回“不存在” → 直接拒绝，不查 DB。
- 返回“可能存在” → 查缓存/DB（有 1% 左右的误判率）。

前提：

- **只能加，不能删。** 删除商铺后，id 还在过滤器里，会继续被判“可能存在”，然后走空值缓存/DB。这是可接受的 false positive。
- **绝对不能有 false negative。** 如果数据库里有这个 id，但过滤器没加进去，正常商铺会被判“不存在”。所以所有写入路径都必须 `add`，包括 SQL 手工导入后的重建。
- 数据量太小（几百条）没必要，空值缓存足够；数据量大、随机 id 攻击明显时才值得。

Redisson 的 `RBloomFilter` 用 Redis String 的 bitmap 实现，**不需要 RedisBloom 模块**，普通 Redis 就能用。容量按 `expectedInsertions` 和 `falseProbability` 计算，5 万条、1% 误判大约几十 KB。

### 4.4.2 接入：配置 + Handler + 初始化

**你的文件**：`src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`、`VoucherServiceImpl.java`

**现在**：没有布隆过滤器，查询直接打 DB。

**改成**：

`application.yaml`：

```yaml
hmdp:
  bloom:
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

配置类：

```java
package com.hmdp.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

@Data
@ConfigurationProperties(prefix = "hmdp.bloom")
public class BloomFilterProperties {

    private Map<String, Filter> filters = new LinkedHashMap<>();

    @Data
    public static class Filter {
        private String name;
        private Long expectedInsertions = 20000L;
        private Double falseProbability = 0.01D;
    }
}
```

Handler：

```java
package com.hmdp.framework.bloom;

import com.hmdp.framework.redis.RedisKeyBuild;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;

public class BloomFilterHandler {

    private final RBloomFilter<String> filter;

    public BloomFilterHandler(RedissonClient redissonClient,
                              String name,
                              Long expectedInsertions,
                              Double falseProbability) {
        this.filter = redissonClient.getBloomFilter(RedisKeyBuild.prefixed(name));
        this.filter.tryInit(
                expectedInsertions == null ? 20000L : expectedInsertions,
                falseProbability == null ? 0.01D : falseProbability);
    }

    public boolean add(String value) {
        return filter.add(value);
    }

    public boolean contains(String value) {
        return filter.contains(value);
    }
}
```

**第一阶段别上 plus 的 `BeanDefinitionRegistryPostProcessor`**。plus 的 `BloomFilterHandlerRegistrar` 在 Bean 定义阶段根据 yaml 动态注册多个 handler，适合“过滤器数量不确定”的框架。你现在只有 shop/voucher 两个，直接写两个 `@Bean` 更直观：

```java
import org.redisson.api.RedissonClient;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Objects;

@Configuration
@EnableConfigurationProperties(BloomFilterProperties.class)
public class BloomFilterConfig {

    @Bean
    public BloomFilterHandler shopBloomFilter(RedissonClient redissonClient,
                                               BloomFilterProperties properties) {
        BloomFilterProperties.Filter cfg = Objects.requireNonNull(
                properties.getFilters().get("shop"),
                "缺少 hmdp.bloom.filters.shop 配置");
        return new BloomFilterHandler(redissonClient, cfg.getName(),
                cfg.getExpectedInsertions(), cfg.getFalseProbability());
    }

    @Bean
    public BloomFilterHandler voucherBloomFilter(RedissonClient redissonClient,
                                                  BloomFilterProperties properties) {
        BloomFilterProperties.Filter cfg = Objects.requireNonNull(
                properties.getFilters().get("voucher"),
                "缺少 hmdp.bloom.filters.voucher 配置");
        return new BloomFilterHandler(redissonClient, cfg.getName(),
                cfg.getExpectedInsertions(), cfg.getFalseProbability());
    }
}
```

初始化：

```java
package com.hmdp.init;

import com.hmdp.entity.Shop;
import com.hmdp.framework.bloom.BloomFilterHandler;
import com.hmdp.service.IShopService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Order(1)
@Component
public class BloomFilterDataInit implements ApplicationRunner {

    private final IShopService shopService;
    private final BloomFilterHandler shopBloomFilter;

    public BloomFilterDataInit(IShopService shopService,
                               @Qualifier("shopBloomFilter")
                               BloomFilterHandler shopBloomFilter) {
        this.shopService = shopService;
        this.shopBloomFilter = shopBloomFilter;
    }

    @Override
    public void run(ApplicationArguments args) {
        List<Shop> shops = shopService.list();
        log.info("初始化商铺布隆过滤器，共 {} 条", shops.size());
        for (Shop shop : shops) {
            shopBloomFilter.add(String.valueOf(shop.getId()));
        }
    }
}
```

优惠券同理：再注入 `@Qualifier("voucherBloomFilter") BloomFilterHandler` 和 `ISeckillVoucherService`，遍历 `voucherId` 调 `add`。plus 的 `BloomFilterDataInit` 两段都写了，可以对照。

**为什么用 `ApplicationRunner` 而不是 `@PostConstruct`**：

plus 的 `BloomFilterDataInit` 用 `@PostConstruct` + `@Order(1)`。`@Order` 对 `@PostConstruct` 的跨 bean 执行顺序**不可靠**（它主要影响注入顺序和 AOP 顺序），如果初始化时 MyBatis/Redis 还没完全就绪，容易出问题。`ApplicationRunner` 在容器刷新完成后执行，`@Order` 对多个 Runner 生效，更稳。

**写入路径必须同步 add**：

```java
@Transactional
public Long saveShop(Shop shop) {
    save(shop); // MyBatis-Plus 回填 shop.id（IdType.AUTO 也会回填）
    shopBloomFilter.add(String.valueOf(shop.getId()));
    redisCache.del(RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL_KEY, shop.getId()));
    return shop.getId();
}
```

**不要**为了布隆过滤器把 `Shop.id` 从 `IdType.AUTO` 改成 `IdType.INPUT`。`save(shop)` 之后 MP 会回填自增 id，`shop.getId()` 就能用。只有当你决定全库换雪花 ID 时才改（见 4.5.5）。

### 4.4.3 和空值缓存配合的完整查询流程

顺序很重要：

```text
1. 查 cache:shop:{id}          命中 -> 返回
2. 查布隆过滤器                 不存在 -> 直接拒绝（不打 DB）
3. 查 cache:shop:null:{id}      存在 -> 直接拒绝（挡住布隆的 1% 误判 + 已删除数据）
4. 拿 (id) 的锁
5. 双重检查 cache + null key
6. 查 DB
7. DB 不存在 -> 写 null key（短 TTL）-> 拒绝
8. DB 存在   -> 写 cache（长 TTL）-> 返回
```

代码（`ShopServiceImpl#queryById` 参考）。注意有两个 `BloomFilterHandler` bean，注入时必须按名字：

```java
@Resource(name = "shopBloomFilter")
private BloomFilterHandler shopBloomFilter;

@Override
public Result<Shop> queryById(Long id) {
    RedisKeyBuild cacheKey =
            RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_KEY, id);
    RedisKeyBuild nullKey =
            RedisKeyBuild.createRedisKey(RedisKeyManage.CACHE_SHOP_NULL_KEY, id);

    Shop shop = redisCache.get(cacheKey, Shop.class);
    if (shop != null) {
        return Result.ok(shop);
    }

    if (!shopBloomFilter.contains(String.valueOf(id))) {
        throw new HmdpFrameException(BaseCode.SHOP_NOT_EXIST);
    }

    if (redisCache.hasKey(nullKey)) {
        throw new HmdpFrameException(BaseCode.SHOP_NOT_EXIST);
    }

    RLock lock = serviceLockTool.getLock(
            LockType.Reentrant,
            DistributedLockConstants.REBUILD_SHOP_CACHE,
            new String[]{String.valueOf(id)});
    boolean locked = false;
    try {
        locked = lock.tryLock(1, TimeUnit.SECONDS);
        if (!locked) {
            // 拿不到锁不要阻塞用户：有缓存就返回，没有就快速失败，让下次请求重建
            Shop cached = redisCache.get(cacheKey, Shop.class);
            return cached == null
                    ? Result.fail(BaseCode.REQUEST_FREQUENT)
                    : Result.ok(cached);
        }

        // 双重检查
        shop = redisCache.get(cacheKey, Shop.class);
        if (shop != null) {
            return Result.ok(shop);
        }
        if (redisCache.hasKey(nullKey)) {
            throw new HmdpFrameException(BaseCode.SHOP_NOT_EXIST);
        }

        shop = getById(id);
        if (shop == null) {
            redisCache.set(nullKey, "1", CacheTtl.SHOP_NULL);
            throw new HmdpFrameException(BaseCode.SHOP_NOT_EXIST);
        }
        redisCache.set(cacheKey, shop, CacheTtl.SHOP);
        return Result.ok(shop);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HmdpFrameException(BaseCode.SYSTEM_BUSY);
    } finally {
        if (locked && lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }
}
```

**为什么布隆和空值缓存都要**：

- 布隆挡随机 id：`/shop/99999999` 这种，过滤器直接拒绝，DB 压力为 0。
- 空值缓存挡布隆的 false positive：布隆说“可能存在”但 DB 没有的 id，第一次查完写 null key，后面 5 分钟不再查 DB。
- 空值缓存还挡“已删除”的数据：布隆不能删，删除后 id 仍然“可能存在”，null key 可以短时间挡住。

**更新/删除的缓存一致性**：

```java
// 更新
updateById(shop);
redisCache.del(cacheKey, nullKey);

// 删除
removeById(id);
redisCache.del(cacheKey);
redisCache.set(nullKey, "1", CacheTtl.SHOP_NULL); // 可选：挡住 TTL 内的重复查询
// 布隆过滤器不能删这个 id，保留 false positive；不要尝试 remove
```

### 4.4.4 布隆过滤器的坑

1. **`tryInit` 只在第一次生效。** 过滤器已经存在时，改 `expectedInsertions` / `falseProbability` 不会重建，`tryInit` 返回 `false`。要调整参数，必须删掉所有匹配 `*shop-id-bloom*` 的 key（Redisson 可能把 bitmap 和配置分成两个 key），再重启重建。上线前把容量估够。
2. **Redis 被 flush 后，过滤器空了。** 运行中的应用不会自动重建，所有商铺都会被判“不存在”。要么开 AOF/RDB，要么加一个管理端点/定时任务重建；最坏情况下“布隆 miss 也查一次 DB”（牺牲穿透防护，保正确性）。
3. **所有写入路径都要 add。** 后台 SQL 导入、运营手工插入、别的服务写库，都会绕过 `saveShop`。这类操作之后必须重建过滤器。
4. **多实例同时启动会重复 add，且全表 `list()` 很重。** `RBloomFilter.add` 是幂等的，重复 add 不会错，但 5 万条 × N 个实例会拖慢启动、占内存。数据量大时改成“只有一个实例重建”、分页查询或异步任务。
5. **构造函数里 `tryInit` 会在 Redis 不可用时让应用启动失败。** 如果你希望 Redis 挂了应用还能启动（降级查 DB），把初始化改成懒加载/捕获异常，并加健康检查。plus 是在 Handler 构造器里直接 `tryInit`，Redis 不可用就起不来。
6. **不要用布隆过滤器判断“存在就一定存在”。** 它只有“一定不存在”是可靠的。业务上仍然要处理 DB 查不到的情况。

**参考 plus 文件**：

- `hmdp-redisson-framework/hmdp-redisson-service-framework/hmdp-bloom-filter-framework/src/main/java/org/javaup/handler/BloomFilterHandler.java`
- `.../handler/BloomFilterHandlerFactory.java`
- `.../config/BloomFilterProperties.java`
- `.../config/BloomFilterHandlerRegistrar.java`
- `hmdp-core-service/src/main/java/org/javaup/init/BloomFilterDataInit.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/ShopServiceImpl.java`（`queryByIdV4`）

**验证**：

```bash
# 1. 查一个绝对不存在的 id，重复 100 次
for i in $(seq 1 100); do curl -s http://localhost:8081/shop/99999999 > /dev/null; done

# 2. 看 DB 日志：应该只有第一次（或 0 次，如果布隆直接拒绝）有 select
# 3. 看 Redis：能看到过滤器和配置 key（具体类型随 Redisson 版本）
redis-cli --scan --pattern '*shop-id-bloom*'
```

再新建一个商铺，立刻查询，必须能查到（说明 `saveShop` 里 add 生效，且 null key 被清掉）。

---

## 4.5 雪花 ID：从 `RedisIdWorker` 到 `SnowflakeIdGenerator`

### 4.5.1 你现在的 `RedisIdWorker` 有什么问题

**你的文件**：`src/main/java/com/hmdp/utils/RedisIdWorker.java`

```java
private static final long BEGIN_TIMESTAMP = 1767225600L;
private static final long COUNT_BITS = 32;

public long nextId(String keyPrefix) {
    LocalDateTime now = LocalDateTime.now();
    long second = now.toEpochSecond(ZoneOffset.UTC);
    long timeStep = second - BEGIN_TIMESTAMP;

    String format = now.format(DateTimeFormatter.ofPattern("yyyy:MM::dd"));
    String key = "icr:" + keyPrefix + ":" + format;
    Long count = redis.opsForValue().increment(key);

    return timeStep << COUNT_BITS | count;
}
```

它不是雪花算法，是“秒级时间戳 + Redis 日计数器”。能用，但有几个结构性问题：

1. **序列号 32 位没有上限保护。** Redis `INCR` 可以超过 `2^32-1`，一旦超过就会进位到时间戳位，ID 可能和别的秒撞。一天 42 亿单才可能发生，但结构上不安全。
2. **计数器 key 没有 TTL。** 注释掉的 `expire` 如果哪天打开，key 过期后 count 从 1 开始，同一秒内可能生成重复 ID。不打开则 key 永久增长。
3. **强依赖 Redis。** 每生成一个 ID 一次 `INCR`；秒杀下单路径本来就在 Redis 里，问题不大，但纯 DB 写入路径也绕不开。
4. **没有 workerId 概念。** 好处是所有实例共享同一个计数器，天然全局唯一；坏处是 Redis 数据丢失/回档就断档，且无法做“每节点独立发号”。
5. **`toEpochSecond(ZoneOffset.UTC)` 用的是本地时间的字段按 UTC 解释。** 不影响唯一性，但时间基准会随服务器时区偏移，排查问题时很迷惑。
6. **日期格式 `"yyyy:MM::dd"` 多了一个冒号。** 只是 key 难看，不影响功能。
7. **`Long count` 拆箱可能 NPE。** `increment` 返回 null（极端情况）时 `timeStep << 32 | count` 会 NPE。
8. **生成的 ID 已经超过 JS 安全整数。** 大约 `3e7 << 32 ≈ 1.3e17`，而 JS `Number.MAX_SAFE_INTEGER` 是 `9.007e15`。前端如果把它当 number 解析，早就不准了。这个问题和换不换雪花无关，见 4.5.4。

**结论**：单机 + 单 Redis 的场景，`RedisIdWorker` 够用，不必为了“架构正确”强行换。但如果你要：
- 去掉每单一次 Redis `INCR`；
- 多节点独立发号、不依赖共享计数器；
- 标准化 64 位 ID 结构（时间 + 机器 + 序列）；

那就换 `SnowflakeIdGenerator`。这是一次性切换，不要双写两种 ID。

### 4.5.2 接入 `SnowflakeIdGenerator`

**你的文件**：`src/main/java/com/hmdp/utils/RedisIdWorker.java`、`VoucherOrderServiceImpl.java`、`ChatMessageServiceImpl.java`

**现在**：

```java
long orderId = redisIdWorker.nextId("order");
...
.setId(redisIdWorker.nextId("chat"))
```

**改成**：

```java
package com.hmdp.config;

import com.hmdp.framework.id.SnowflakeIdGenerator;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class IdGeneratorConfig {

    @Bean
    public SnowflakeIdGenerator snowflakeIdGenerator(
            @Value("${hmdp.id.worker-id}") long workerId,
            @Value("${hmdp.id.data-center-id}") long dataCenterId) {
        // 不给默认值：少配一个就启动失败，好过两台机器都默认 0 然后撞 ID
        if (workerId < 0 || workerId > 31 || dataCenterId < 0 || dataCenterId > 31) {
            throw new IllegalStateException("workerId/dataCenterId 必须在 0~31");
        }
        return new SnowflakeIdGenerator(workerId, dataCenterId);
    }
}
```

```yaml
hmdp:
  id:
    worker-id: 1
    data-center-id: 1
```

`@Value` 故意没给默认值：少配一个就启动失败，比“两台机器都默认 0、上线后撞 ID”强。本地开发也要在 `application-local.yaml` 里写清楚。

```java
long orderId = snowflakeIdGenerator.nextId();
```

雪花结构（plus 的 `SnowflakeIdGenerator`）：

| 位 | 含义 | 说明 |
|---|---|---|
| 1 | 符号位 | 固定 0，ID 为正数 |
| 41 | 毫秒时间戳 | 相对 2010-11-04，可用约 69 年 |
| 5 | dataCenterId | 0~31 |
| 5 | workerId | 0~31 |
| 12 | 序列号 | 同一毫秒内 0~4095 |

单节点每毫秒 4096 个，理论 409.6 万/秒；1024 个节点组合。对本项目绰绰有余。

**复制 plus 的 `SnowflakeIdGenerator` 时注意依赖**：

- 它用 `cn.hutool.core.date.SystemClock` 和 `cn.hutool.core.lang.Assert`，你有 hutool，没问题。
- 它用 `org.apache.commons.lang.StringUtils`（commons-lang 2），Boot 3 项目不一定有。改成 `org.springframework.util.StringUtils.hasText(...)` 或 `cn.hutool.core.util.StrUtil.isNotBlank(...)`。
- `BASIS_TIME = 1288834974657L` 是 2010-11-04，不要改成你项目的 2026 起点，否则和历史 ID 的时间基准不一致（虽然不影响唯一性，但排查时对不上）。

### 4.5.3 workerId / dataCenterId 怎么分配

这是雪花算法最容易糊弄过去、上线后最容易撞的部分。三种方案：

| 方案 | 做法 | 优点 | 缺点 |
|---|---|---|---|
| A. 配置写死 | `hmdp.id.worker-id=1`，每个实例部署时改 | 最简单、可预测、无 Redis 依赖 | 扩容要人工分配，忘了就撞 |
| B. K8s ordinal | StatefulSet 的 `hostname` 末尾数字当 workerId | 自动、稳定 | 只适合 K8s；本地开发要默认值 |
| C. Redis 自动分配 | Lua 原子分配 `(workerId, dataCenterId)` | 无需人工 | 不释放会泄漏；脚本写错会重复 |

**这个项目我建议 A**：单机/少量实例，`worker-id` 写配置，启动时校验 0~31。等真的上 K8s 多副本，再换 B。C 看起来高级，但 plus 的 Lua 有 bug。

看 plus 的 `workAndDataCenterId.lua`：

```lua
if (snowflake_work_id == max_worker_id) then
    if (snowflake_data_center_id == max_data_center_id) then
        redis.call('set', snowflake_work_id_key, 0)
        redis.call('set', snowflake_data_center_id_key, 0)
    else
        return_data_center_id = redis.call('incr', snowflake_data_center_id_key)
    end
else
    return_worker_id = redis.call('incr', snowflake_work_id_key)
end
return string.format('{"%s": %d, "%s": %d}',
        'workId', return_worker_id,
        'dataCenterId', return_data_center_id)
```

当 `workId` 没到 31 时，它只 `INCR workId`，`return_data_center_id` 始终是初始值 0。也就是说：

- 第一轮：`(0,0), (1,0), ..., (31,0)`；
- `workId == 31` 时，`dataCenterId` 从 0 增到 1，返回 `(0,1)`；
- 下一次 `workId=0 != 31`，`INCR` 到 1，返回 `(1,0)` —— **和第一轮的 `(1,0)` 重复**。

所以这个脚本只能在第一轮的 32 个 `workerId` 内保证唯一；一旦开始用第二个 `dataCenterId`，组合就会重复。单机开发永远碰不到，但别把它当生产级分配器。

如果你非要用 Redis 分配，至少修成“先读两个当前值，再在 10 位空间里整体加一”：

```lua
local worker = tonumber(redis.call('get', KEYS[1]) or '0')
local dc = tonumber(redis.call('get', KEYS[2]) or '0')
local node = dc * 32 + worker
node = (node + 1) % 1024
local newWorker = node % 32
local newDc = math.floor(node / 32)
redis.call('set', KEYS[1], newWorker)
redis.call('set', KEYS[2], newDc)
return string.format('{"workId":%d,"dataCenterId":%d}', newWorker, newDc)
```

但这仍然**不释放**：每次重启消耗一个编号，1024 次后回绕，可能和还活着的实例撞。要真正可靠，得加租约（key 带 TTL + 定时续期）或依赖部署系统分配。所以再次建议：**少量实例用配置写死**，并在 `IdGeneratorConfig` 里做 0~31 的启动校验（上面已经给了）。

还有一个现实问题：开发环境频繁重启，Redis 分配脚本会很快把 0~31 耗尽，然后开始回绕。你本地开发更不应该用它。

**参考 plus 文件**：

- `hmdp-id-generator-framework/src/main/java/org/javaup/toolkit/SnowflakeIdGenerator.java`
- `.../toolkit/WorkAndDataCenterIdHandler.java`
- `.../toolkit/WorkDataCenterId.java`
- `.../config/IdGeneratorAutoConfig.java`
- `.../src/main/resources/lua/workAndDataCenterId.lua`

### 4.5.4 Long 序列化成字符串

**为什么必须做**：

JS 的 `Number` 安全整数上限是 `2^53 - 1 = 9007199254740991`（约 9e15）。雪花的 ID 约 `2e18`，`RedisIdWorker` 的 ID 约 `1.3e17`，都远超。前端 `JSON.parse` 后：

```js
JSON.parse('{"id": 1234567890123456789}').id
// 1234567890123456800，最后几位已经变了
```

结果就是：详情页 404、订单查不到、WebSocket 发给错的人。你现在只有 `ChatMessageDTO.id` 加了 `@JsonSerialize(using = ToStringSerializer.class)`，`fromId` / `toId` / `Shop.id` / `VoucherOrder.id` 都没加，已经在雷区里。

**三种做法**：

| 做法 | 覆盖范围 | 优点 | 缺点 |
|---|---|---|---|
| 字段加 `@JsonSerialize(using = ToStringSerializer.class)` | 精确到字段 | 不影响其他数字 | 容易漏，新增 DTO 要记得加 |
| 全局 Jackson 定制，只转 `Long/long` | 所有 Long | 一次配置，彻底 | `Result.total` 也变字符串 |
| plus 的 `WRITE_NUMBERS_AS_STRINGS: true` | 所有数字（Integer/Double/Long） | 一行配置 | `status`、`stock` 全变字符串，前端 `=== 1` 全挂 |

**推荐全局定制 Long**：

```java
package com.hmdp.config;

import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import org.springframework.boot.autoconfigure.jackson.Jackson2ObjectMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class JacksonConfig {

    @Bean
    public Jackson2ObjectMapperBuilderCustomizer longToStringCustomizer() {
        return builder -> {
            builder.serializerByType(Long.class, ToStringSerializer.instance);
            builder.serializerByType(Long.TYPE, ToStringSerializer.instance);
        };
    }
}
```

这样 `id`、`userId`、`voucherId`、`total` 都是字符串，`Integer` 的 `status`、`stock` 仍然是数字。前端需要把 `id` 当字符串处理（不要 `parseInt`）。

**plus 的写法为什么不推荐**：

```yaml
spring:
  jackson:
    generator:
      WRITE_NUMBERS_AS_STRINGS: true
```

它会把 `Integer status`、`Double distance`、分页 `current/size` 全部变成 `"1"`、`"1.5"`。前端 `if (shop.status === 1)` 直接 false。除非你确认所有前端代码都做了类型兼容，否则不要开。

**WebSocket 的额外注意**：

Spring 的 STOMP 消息转换器不一定复用你定制的 `ObjectMapper`。`ChatMessageDTO` 已经给 `id` 加了注解，但 `fromId` / `toId` 没有。最稳的做法是给 WS 里传输的 DTO 字段都加 `@JsonSerialize(using = ToStringSerializer.class)`，或者确认 `MappingJackson2MessageConverter` 用的是同一个 builder。不要只依赖全局配置。

**兼容性**：

- 前端如果原来把 id 当 number，现在变 string，`===` 比较、排序、`localStorage` 里的旧值都要检查。
- 后端 `@RequestParam Long id` 接收字符串没问题，Spring 会自动转换。
- `Result.total` 变字符串后，分页组件如果做 `total / size` 运算会隐式转换，通常没事；但 TypeScript 类型定义要改成 `string`。

### 4.5.5 迁移注意：别把全库主键都换了

**只换“需要在插入前拿到 ID”的场景**：

- `VoucherOrder.id`：秒杀 Lua 里要先把 `orderId` 写进 Stream，必须提前生成 → 用雪花。
- `ChatMessage.id`：WebSocket 发送前要带 id，且消息可能先推后落库 → 用雪花。
- `Shop` / `Voucher` / `Blog` / `User`：可以用数据库自增，`save()` 后 MP 回填 id。**不要为了统一而全部改成雪花**，那要改 `@TableId(type = IdType.INPUT)`、确认 DB 列不是 `AUTO_INCREMENT` 依赖、迁移历史数据，收益很低。

如果你确实要把 `Shop` 改成雪花：

```java
@TableId(value = "id", type = IdType.INPUT)
private Long id;
```

```java
shop.setId(snowflakeIdGenerator.nextId());
save(shop);
```

MySQL 的 `AUTO_INCREMENT` 列允许显式插入值，所以 DB 结构不一定要改；但 MP 必须用 `INPUT` 才会把 id 写进 INSERT。用 `AUTO` 时你 set 的 id 会被忽略。

**存量数据**：

- 旧 `RedisIdWorker` 生成的 ID 约 `1e17`，新雪花约 `2e18`，都小于 `Long.MAX_VALUE`，BIGINT 存得下。
- 新旧 ID 混在一张表里没问题，只要业务不假设“ID 连续”。按 ID 倒序分页时，新数据天然排在旧数据前面（因为更大），时间顺序是对的。
- 不要重写历史 ID。外键、日志、前端缓存都会对不上。
- 切换后停掉 `RedisIdWorker`，观察几天再删 `icr:*` key。不要一边雪花一边 Redis 计数器双写，双写下唯一性反而难保证。

**聊天分页的兼容**：

`ChatMessageServiceImpl.listHistory` 用 `lastId` 做游标。旧消息 ID 小、新消息 ID 大，`id < lastId` 的分页逻辑在切换后仍然成立；但如果前端把 `lastId` 当 number 丢了精度，分页会错。4.5.4 的字符串序列化必须先上。

### 4.5.6 验证

```java
@Test
void snowflakeIsUnique() {
    Set<Long> ids = new HashSet<>();
    for (int i = 0; i < 100_000; i++) {
        assertTrue(ids.add(generator.nextId()));
    }
}
```

并发测试：10 个线程各生成 1 万个，全部唯一；ID 随时间递增（同一毫秒内不保证严格递增，但整体趋势向上）。

接口验证：

```bash
curl -s http://localhost:8081/shop/1 | jq '.data.id'
# 期望输出带引号的字符串："1" 或 "1234567890123456789"
```

数据库验证：

```sql
SELECT id, LENGTH(id) FROM tb_voucher_order ORDER BY create_time DESC LIMIT 5;
```

ID 应该是 19 位左右，且没有被截断。

---

## 4.6 延迟队列：`RDelayedQueue` 适合什么、不适合什么

### 4.6.1 原理和边界

Redisson 的延迟队列由两部分组成：

- `RBlockingQueue<String>`：目标队列，消费者 `take()` 阻塞取。
- `RDelayedQueue<String>`：延迟队列，生产者 `offer(value, delay, unit)` 先把消息放进一个 ZSet（score = 到期时间）；Redisson 内部定时把到期的消息搬到目标队列。

消费端只面对 `RBlockingQueue`，生产者只面对 `RDelayedQueue`。

**适合**：

- 优惠券开抢前 10 分钟提醒；
- 订单创建后 15 分钟未支付自动取消；
- 订阅到期前提醒；
- 延迟刷新缓存/延迟发通知。

**不适合**：

- 秒杀订单创建（要用 Kafka/Redis Stream，要求吞吐和可回放）；
- 任何“绝对不能丢”的资金/订单主链路（社区版 `RDelayedQueue` 没有 ack，消费者 `take()` 后崩溃消息就没了）；
- 亚秒级精确定时；
- 需要广播给所有实例的任务（它是竞争消费，一条消息只有一个消费者拿到）。

plus 用 `RDelayedQueue` 做优惠券提醒，同时用 Kafka/Stream 做订单，分工是对的。你不要把订单主链路塞进延迟队列。

### 4.6.2 最小接入（比 plus 少一半代码）

plus 的延迟队列框架有 `DelayQueueContext`、`DelayQueueBasePart`、`DelayProduceCombine`、`IsolationRegionSelector`、`DelayConsumerQueue`、`DelayQueueInitHandler`，支持多 topic、多分区、线程池。你第一阶段不需要这么多。

**配置**：

```java
package com.hmdp.config;

import org.redisson.api.RBlockingQueue;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DelayQueueConfig {

    public static final String ORDER_CANCEL_QUEUE = "hmdp:delay:order:cancel";

    @Bean
    public RBlockingQueue<String> orderCancelQueue(RedissonClient redissonClient) {
        // 用 StringCodec，redis-cli 里能直接看到 JSON，方便排查
        return redissonClient.getBlockingQueue(ORDER_CANCEL_QUEUE, StringCodec.INSTANCE);
    }

    @Bean
    public RDelayedQueue<String> orderCancelDelayedQueue(
            RedissonClient redissonClient,
            @Qualifier("orderCancelQueue") RBlockingQueue<String> orderCancelQueue) {
        return redissonClient.getDelayedQueue(orderCancelQueue);
    }
}
```

优惠券提醒再加一组 `voucherReminderQueue` / `voucherReminderDelayedQueue` bean，名字和 `@Resource` 对上即可。每个 topic 一套，别共用一个队列然后靠消息体区分业务。

**生产者**：

```java
@Service
public class VoucherOrderServiceImpl {

    @Resource(name = "orderCancelDelayedQueue")
    private RDelayedQueue<String> orderCancelDelayedQueue;

    private void scheduleCancel(VoucherOrder order) {
        OrderCancelMessage message = new OrderCancelMessage(
                order.getId(), order.getUserId());
        orderCancelDelayedQueue.offer(
                JSONUtil.toJsonStr(message), 15, TimeUnit.MINUTES);
    }
}
```

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderCancelMessage {
    private Long orderId;
    private Long userId;
}
```

> 不要用 `record` 做消息体。Hutool 5.x 的 JSON 反序列化对 record 的 accessor（`orderId()` 而不是 `getOrderId()`）支持不稳，容易反序列化成空对象。普通 Lombok POJO 最稳。

**消费者**：

```java
package com.hmdp.delay;

import cn.hutool.json.JSONUtil;
import com.hmdp.delay.message.OrderCancelMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBlockingQueue;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class OrderCancelDelayConsumer implements ApplicationRunner {

    private final RBlockingQueue<String> queue;
    private final IVoucherOrderService voucherOrderService;

    public OrderCancelDelayConsumer(
            @Qualifier("orderCancelQueue") RBlockingQueue<String> queue,
            IVoucherOrderService voucherOrderService) {
        this.queue = queue;
        this.voucherOrderService = voucherOrderService;
    }

    @Override
    public void run(ApplicationArguments args) {
        Thread thread = new Thread(this::loop, "delay-order-cancel");
        thread.setDaemon(true);
        thread.start();
    }

    private void loop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                String payload = queue.take();
                OrderCancelMessage message =
                        JSONUtil.toBean(payload, OrderCancelMessage.class);
                voucherOrderService.cancelIfUnpaid(message.orderId());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.error("延迟取消订单失败", e);
            }
        }
    }
}
```

**消费逻辑必须幂等**：

```java
@Transactional
public void cancelIfUnpaid(Long orderId) {
    VoucherOrder order = getById(orderId);
    if (order == null || !Integer.valueOf(1).equals(order.getStatus())) {
        return; // 已支付/已取消/不存在，直接忽略
    }
    // 条件更新，防止并发重复取消
    boolean updated = update()
            .eq("id", orderId)
            .eq("status", 1)
            .set("status", 4)
            .update();
    if (!updated) {
        return;
    }
    // 回库存 + 回 Redis 标记，顺序和幂等要单独设计
    seckillVoucherService.update()
            .setSql("stock = stock + 1")
            .eq("voucher_id", order.getVoucherId())
            .update();
    // redis 回补：incr stockKey, srem orderKey userId
}
```

`status` 的数字以你的 `VoucherOrder` 注释为准（1 未支付，4 已取消）。如果第 6 章定义了枚举，换成枚举常量。

### 4.6.3 两个业务例子

**例子 1：优惠券开抢提醒**

```java
@Resource(name = "voucherReminderDelayedQueue")
private RDelayedQueue<String> voucherReminderDelayedQueue;

long delaySeconds = Duration.between(LocalDateTime.now(), beginTime)
        .getSeconds() - 600; // 提前 10 分钟
if (delaySeconds <= 0) {
    return; // 已经开始或太近，不调度
}
voucherReminderDelayedQueue.offer(
        JSONUtil.toJsonStr(new VoucherReminderMessage(voucherId, beginTime)),
        delaySeconds, TimeUnit.SECONDS);
```

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class VoucherReminderMessage {
    private Long voucherId;
    private LocalDateTime beginTime;
}
```

如果你按 plus 那样封装了 `DelayQueueContext`，等价写法是 `delayQueueContext.sendMessage(topic, content, delaySeconds, TimeUnit.SECONDS)`。两种都行，别在业务里直接 `redissonClient.getDelayedQueue(...)`。

plus 的 `VoucherServiceImpl#delayVoucherReminder` 就是这么做的，额外加了 `reminderAheadSeconds` 配置和“已开始不调度”的判断，可以对照。

**例子 2：订单 15 分钟未支付取消**

上面已经给了。关键是**不要在事务提交前发消息**：

```java
// 错误：事务还没提交，消费者可能读到旧状态
save(order);
delayedQueue.offer(orderId, 15, TimeUnit.MINUTES);
```

对于 15 分钟的延迟，实际很难在提交前被消费，但正确做法是 `afterCommit`：

```java
TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                scheduleCancel(order);
            }
        });
```

或者用 `@TransactionalEventListener(phase = AFTER_COMMIT)`。发送失败要记录日志，靠 DB 扫描兜底。

### 4.6.4 延迟队列的坑

1. **没有 ack，消费者崩溃会丢消息。** 社区版 `RDelayedQueue` 只保证“到期搬到队列”，`take()` 之后没有确认机制。订单取消这种场景，必须有兜底扫描：`SELECT * FROM tb_voucher_order WHERE status=1 AND create_time < NOW() - INTERVAL 15 MINUTE`，每分钟跑一次。延迟队列只是“加速”，数据库才是事实来源。
2. **Redis 重启/主从切换可能丢延迟消息。** 开 AOF `everysec` 也会丢最多 1 秒；没有持久化就直接没。重要任务不要只依赖它。
3. **分区数必须生产者/消费者一致。** plus 的 `isolationRegionCount=5` 会建 `topic-0` 到 `topic-4` 五个队列，消费者也启动 5 个。你如果改成 3 个生产者、2 个消费者，剩下 1 个队列永远没人消费。自己封装时把分区数放在配置里，两边读同一个值。
4. **Codec 默认不是 String。** 不指定 `StringCodec` 时，Redisson 用默认 codec（Kryo），`redis-cli` 看到的是二进制，出问题没法手工修。用 `StringCodec.INSTANCE` 存 JSON，排查成本低。
5. **延迟精度是秒级。** Redisson 内部定时搬运，实际触发可能比预期晚 1 秒左右。不要拿它做“整点秒杀开始”的精确触发器。
6. **消息体要带业务幂等键。** 只传 `orderId` 不够，最好带 `messageId`、`executeAt`、`version`；消费者先查状态再执行，重复投递不会重复取消。
7. **不要在 `RDelayedQueue` 上配 `destroyMethod` 手动销毁。** 交给 `RedissonClient.shutdown()`；手动 `destroy()` 可能影响还在途的延迟消息。共享的队列 bean 不要被某个业务关闭。
8. **多实例是竞争消费，不是广播。** 一条消息只会被一个实例拿到。如果你需要“所有实例都收到”，用 Redis Pub/Sub 或 Kafka，不要用队列。
9. **长延迟 + 大量消息会占 Redis 内存。** 所有未到期消息都在 ZSet 里，按业务量估算内存；不要给每个用户排几条几个月的任务。

**参考 plus 文件**：

- `hmdp-redisson-framework/hmdp-service-delay-queue-framework/src/main/java/org/javaup/core/DelayProduceQueue.java`
- `.../core/DelayConsumerQueue.java`
- `.../core/DelayBaseQueue.java`
- `.../core/ConsumerTask.java`
- `.../context/DelayQueueContext.java`
- `.../context/DelayQueueProduceCombine.java`
- `.../event/DelayQueueInitHandler.java`
- `.../config/DelayQueueAutoConfig.java`
- `hmdp-core-service/src/main/java/org/javaup/delay/consumer/ConsumerDelayedVoucherReminder.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java`（`delayVoucherReminder`）

**验证**：

```java
// 1. 发一条 10 秒后到期的消息
orderCancelDelayedQueue.offer("{\"orderId\":123}", 10, TimeUnit.SECONDS);

// 2. 看 Redisson 内部的延迟 ZSet 和目标队列（不同版本内部 key 可能不同，先 scan）
redis-cli --scan --pattern '*delay_queue*'
redis-cli ZCARD redisson_delay_queue_timeout:hmdp:delay:order:cancel
redis-cli LLEN hmdp:delay:order:cancel

// 3. 10 秒后看应用日志，消费者应该打印/执行
```

再做两个故障演练：

- 发消息后 5 秒重启应用：消息还在 Redis，重启后消费者应继续收到（前提是 Redis 没 flush）。
- 消费者 `take()` 后立刻 `kill -9`：消息丢失；确认 DB 扫描兜底能在 1 分钟内把订单取消。这是判断“能不能上生产”的关键测试。

---

## 4.7 常见错误速查

| 现象 | 最可能的原因 | 处理 |
|---|---|---|
| `cannot find symbol: javax.annotation.Resource` | Boot 3 换 Jakarta | 全项目 `javax.*` → `jakarta.*` |
| Redis 连到 `localhost:6379`，配置不生效 | 还在用 `spring.redis.*` | 改成 `spring.data.redis.*` |
| 上线后缓存全部 miss，DB 压力暴涨 | 新 key 带了 `hmdp-`，旧数据没迁移 | 低峰 flush/`RENAME`/预热，见 4.2.2 |
| 秒杀一直“库存不足”，但 Redis 里明明有库存 | Lua 硬编码 `seckill:stock:`，Java 读的是 `hmdp-seckill:stock:` | Lua 用 `KEYS` 接收完整 key |
| 业务异常返回的 `errorMsg` 是 `null` | 照抄了 plus 的 `HmdpFrameException`，`@Data` 的 `message` 字段覆盖了 `getMessage()` | 删掉子类 `message` 字段，用父类 message |
| `Result.fail(null)` 编译报 ambiguous | `fail(String)` / `fail(BaseCode)` / `fail(T)` 重载 | 不要传裸 `null`，明确类型 |
| `expected single matching bean but found 2: shopBloomFilter,voucherBloomFilter` | 两个同类型 `BloomFilterHandler` | `@Qualifier("shopBloomFilter")` 或 `@Resource(name=...)` |
| 测试里 key 没有 `hmdp-` 前缀 | `@SpringBootTest` 不执行 main 里的 initializer | 测试挂 initializer 或手动 `setPrefix` |
| `unlock` 抛 `IllegalMonitorStateException` | 锁已过期/不是当前线程持有 | `isHeldByCurrentThread()` 判断后再 unlock |
| 锁一直不释放，接口全卡住 | 看门狗 + 业务死循环/远程调用无超时 | 业务超时 + 显式 leaseTime |
| 两台机器生成相同雪花 ID | `workerId` 都用了默认 0 | 每实例唯一 workerId，启动校验 |
| 前端拿到的 id 最后几位变了 | Long 没转字符串，JS 精度丢失 | 全局 Long → String，或字段 `@JsonSerialize` |
| 改了布隆参数但不生效 | 旧过滤器 key 还在，`tryInit` 返回 false | 删所有 `*shop-id-bloom*` key 后重建 |
| 延迟消息一直不消费 | 生产/消费队列名不一致，或 codec 不一致 | 统一队列名 + `StringCodec` |
| `@ServiceLock` / `@RepeatExecuteLimit` 不生效 | 自调用，没走代理 | `AopContext.currentProxy()` 或拆 bean |
| 防重复提交只防住了并发，没防住连点 | `durationTime = 0` | 设置大于 0 的封禁时间 |

---

## 4.8 本章落地 checklist

按顺序做，每步都能单独提交：

| # | 动作 | 命令/检查 | 通过标准 |
|---|---|---|---|
| 1 | `Result` 泛型化 + `BaseCode` | `mvn -q -DskipTests compile` | 老调用零修改编译通过 |
| 2 | 异常体系 + advice | `curl /shop/999999` | 返回业务文案，不是“服务器异常” |
| 3 | `RedisKeyManage` / `RedisKeyBuild` | `redis-cli --scan --pattern 'hmdp-*'` | key 带前缀，旧 key 有迁移/清理方案 |
| 4 | `RedisCache` 替换 `CacheClient` 主路径 | `grep -r "cacheClient" src/main/java` | `ShopServiceImpl` 不再依赖 `CacheClient` |
| 5 | Lua key 改为 `KEYS` 传入 | 秒杀下单 + 查库存 | Lua 扣的 key 和 Java 读的 key 一致 |
| 6 | Redisson 配置统一 | 启动日志 / `CLIENT LIST` | 只连一个 Redis，无硬编码 IP |
| 7 | `ServiceLockTool` 替换裸 `RLock` | `grep -rn "redissonClient.getLock" src/main/java` | 业务代码不再直接 `redissonClient.getLock` |
| 8 | 看门狗/租约评估 | 60 秒长任务 TTL 观察 | 锁不会提前过期，也不会永久占用 |
| 9 | 布隆过滤器 + 空值缓存 | 随机 id 压测 | DB 查询次数显著下降，正常 id 不误杀 |
| 10 | 雪花 ID + Long 转 String | `curl` 看 JSON | id 是带引号的字符串，前端不丢精度 |
| 11 | 延迟队列 | 10 秒延迟 + kill 演练 | 正常触发；崩溃场景有 DB 兜底 |
| 12 | 清理 | `grep -r "SimpleRedisLock\|ILcok\|RedisIdWorker"` | 生产路径无 `new`/无注入（import 也清掉），旧类标 `@Deprecated` |

最后提醒一句：**不要在第 4 章就把 `src/` 全量重构完**。先把“新代码走新封装、老代码保持能跑”这条边界守住，第 5~8 章的业务改造才能稳步推进。plus 的代码是参考答案，不是标准答案；凡是涉及 key 前缀、Lua、主键类型、序列化格式的地方，都要按你现有的数据和前端契约重新验证一遍。
