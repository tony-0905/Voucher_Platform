# hm-dianping 原地升级为 hmdp-plus：策略与代码

> 适用：`D:\java-project\xaingmu\hm-dianping`，Spring Boot 2.6.2 / JDK8 / 单模块 / 包名 `com.hmdp`。
>
> 参考：`D:\java-project\xaingmu\hmdp-plus`，Spring Boot 3.5.4 / JDK17 / 多模块。**只读参考，不复制代码。**
>
> 原则：保留你的项目、你的包名、你的聊天；按功能一步步升级；每步可编译、可验证、可回滚。

## 目录

- [1. 现状与目标架构](#1-现状与目标架构)
- [2. 技术栈升级](#2-技术栈升级)
- [3. 最小多模块改造](#3-最小多模块改造)
- [4. 公共层 + Redis + Redisson + ID](#4-公共层--redis--redisson--id)
- [5. 用户/登录 + 商铺缓存](#5-用户登录--商铺缓存)
- [6. 券 + 秒杀 + 订单](#6-券--秒杀--订单)
- [7. Kafka/MQ 深潜](#7-kafkamq-深潜从-redis-stream-到-kafka)
- [8. 订阅/延迟/对账/聊天](#8-订阅--延迟--对账--聊天)
- [9. 测试/上线/回滚](#9-测试上线回滚)
- [10. 附录](#10-附录)

> **路径与包名约定（先读，避免白忙）**
>
> 第 1–3 章记录的是“从单模块升级到 4 模块”的过程，里面的 `src/main/java/...` 是升级前的路径，不要再照它找文件。
>
> 从第 4 章开始，项目已经是 4 模块，文件和包的落位固定如下：
>
> | 内容 | 模块 | 模块内路径 |
> |---|---|---|
> | `dto`、`enums`、`exception`、`constant` | `hm-dianping-common` | `hm-dianping-common/src/main/java/com/hmdp/...` |
> | Redis 封装、锁、Snowflake、Redisson 配置 | `hm-dianping-framework` | `hm-dianping-framework/src/main/java/com/hmdp/...` |
> | `entity`、`mapper`、`service` | `hm-dianping-service` | `hm-dianping-service/src/main/java/com/hmdp/...` |
> | `controller`、`config`、`ws`、启动类 | `hm-dianping-web` | `hm-dianping-web/src/main/java/com/hmdp/...` |
> | `application.yaml`、`db/hmdp.sql` | `hm-dianping-web` | `hm-dianping-web/src/main/resources/...` |
> | `mapper/*.xml`、`seckill.lua` | `hm-dianping-service` | `hm-dianping-service/src/main/resources/...` |
> | `unLock.lua` | `hm-dianping-framework` | `hm-dianping-framework/src/main/resources/...` |
>
> **包名约定：模块名不进包名。** 统一 `com.hmdp.*`：
>
> - `com.hmdp.dto`、`com.hmdp.enums`、`com.hmdp.exception`、`com.hmdp.constant`
> - `com.hmdp.redis`、`com.hmdp.lock`、`com.hmdp.config`（framework/web 各自持有同名包）
> - `com.hmdp.entity`、`com.hmdp.mapper`、`com.hmdp.service`
> - `com.hmdp.controller`、`com.hmdp.ws`
>
> 文档里如果还看到 `com.hmdp.common.*` 或 `com.hmdp.framework.*`，是历史写法，按上面的包名替换。

## 0. 先看路线

升级分四段，**不要跳**：

| 阶段 | 目标 | 不做什么 |
|---|---|---|
| 1 | 单模块升到 JDK17 + Boot3 + Jakarta，原功能编译通过 | 不引入 Kafka/分片 |
| 2 | 拆最小多模块，代码先原样搬，编译通过 | 不重写业务 |
| 3 | 逐个能力升级：Redis/Redisson/ID → 用户/商铺 → 秒杀/Kafka → 订阅/对账 | 不一次性全改 |
| 4 | 聊天适配、测试、上线、回滚 | 不把聊天改成 plus 风格 |

为什么先单模块再拆：

- Boot3 升级本身就会带来大量 `javax`/依赖问题，先把变量控制住；
- 单模块能跑，再拆模块，出问题能定位是“升级”还是“拆模块”；
- 拆模块时先原样搬代码，不重写逻辑，保证编译通过。

### 每一步的固定动作

1. 看本章“你的文件”；
2. 按“改成”写代码；
3. 跑“验证”命令；
4. 失败先看本章“常见错误”；
5. 通过后提交一个 commit，再进下一章。

---

以下从第 1 章开始。

---

# 1. 现状与目标架构

> 对象：`D:\java-project\xaingmu\hm-dianping`。只谈后端。
>
> 参考：`D:\java-project\xaingmu\hmdp-plus` 只读，只借版本选型和依赖方向，不复制模块、不复制包名。
>
> 原则：每一阶段都能单独编译、启动、回滚；不在一次提交里同时做“升 Boot3”和“拆模块”。

## 1.1 现状：一个单模块扛所有层

**你的文件**：`pom.xml`、`src/main/java/com/hmdp/`、`src/main/resources/`、`src/test/java/com/hmdp/`。

**现在**：

```text
hm-dianping/
├─ pom.xml                          Spring Boot 2.6.2 / JDK 8 / 单模块
├─ src/main/java/com/hmdp/
│  ├─ HmDianPingApplication.java    启动类
│  ├─ config/                       6 个配置类
│  ├─ controller/                   10 个 Controller
│  ├─ dto/                          8 个 DTO
│  ├─ entity/                       12 个实体
│  ├─ mapper/                       11 个 Mapper
│  ├─ service/                      11 个接口 + 11 个实现
│  ├─ utils/                        13 个工具/拦截器/常量
│  └─ ws/                           7 个 WebSocket/STOMP 类
├─ src/main/resources/
│  ├─ application.yaml
│  ├─ seckill.lua / unLock.lua
│  ├─ mapper/VoucherMapper.xml
│  └─ db/hmdp.sql
└─ src/test/java/com/hmdp/          4 个测试类
```

- 启动类 `src/main/java/com/hmdp/HmDianPingApplication.java`：`@MapperScan("com.hmdp.mapper")` + `@SpringBootApplication` + `@EnableAspectJAutoProxy(exposeProxy = true)`。`exposeProxy` 是给 `VoucherOrderServiceImpl` 里的 `AopContext.currentProxy()` 用的，升级时不能丢。
- 依赖：`spring-boot-starter-web`、`spring-boot-starter-data-redis`、`spring-boot-starter-websocket`、`commons-pool2`、`aspectjweaver`、`mysql:mysql-connector-java:5.1.47`、`mybatis-plus-boot-starter:3.4.3`、`hutool-all:5.7.17`、`redisson:3.13.6`、Lombok、`spring-boot-starter-test`。
- 配置：`application.yaml` 里端口 8081；数据源和 Redis 都指向 `192.168.100.101`；Redis 仍用 Boot2 的 `spring.redis.*` 前缀；`RedissonConfig` 把地址写死在代码里；`SystemConstants.IMAGE_UPLOAD_DIR` 写死 Windows 路径。
- 请求链路：`RefreshTokenInterceptor` 从 Redis Hash 取 token 用户并写入 `UserHolder`，`LoginInterceptor` 做登录校验；秒杀在 `VoucherOrderServiceImpl` 里用 Lua + Redis Stream + Redisson；聊天在 `ws/` 里用 STOMP，握手时用 Redis token 鉴权。
- 测试：`HmDianPingApplicationTests`、`ShopServiceImplTest`、`RedisIdWorkerTest` 都是 `@SpringBootTest`，需要真实 MySQL/Redis；`OnlineUserRegistryTest` 是纯单测。

**改成**：阶段 1 先保持单模块，只升 JDK17 + Boot3；阶段 2 再按 1.5 拆 4 个模块。本文不先动包结构。

**为什么**：先记录可回退的基线。后面拆模块时，任何一个接口行为变化都能拿这个基线对比；否则“编译不过”无法判断是 Boot3 还是模块拆分导致的。

**验证**：

```powershell
mvn -q clean package -DskipTests
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
# 另开窗口，记录当前行为
curl http://localhost:8081/shop-type/list
curl http://localhost:8081/shop/1
```

升级前把这些接口的响应、登录流程、聊天握手各跑一遍，存成对比样本。需要中间件时先启动 MySQL/Redis；测试不通过不代表代码坏，先确认中间件和库表。

## 1.2 结构性问题：拆模块的直接理由

| 你的文件 | 现在 | 改成 | 为什么 | 验证 |
|---|---|---|---|---|
| `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java` | `import com.hmdp.ws.ChatException;`（升级前），业务层直接依赖 WebSocket 包 | 把 `ChatException` 上移到 `hm-dianping-common`，包名改为 `com.hmdp.exception` | 拆模块后 `service → web` 是反向依赖，会直接编译失败；异常本来就不属于 Web 层 | `grep -R "com.hmdp.ws" hm-dianping-service/src/main/java` 为空 |
| `src/main/java/com/hmdp/service/IUserService.java`、`service/impl/UserServiceImpl.java`、`controller/UserController.java` | Service 接口带 `javax.servlet.http.HttpSession` 参数；实现里 `session` 实际没用到 | 去掉 `HttpSession` 参数，Service 只接收手机号/登录表单 | Service 不应该依赖 Servlet API；否则拆出的 service 模块被迫引入 `jakarta.servlet-api` | Service 模块 `grep -R "jakarta.servlet"` 为空；登录接口仍可用 |
| `src/main/java/com/hmdp/utils/CacheClient.java`、`utils/RedisData.java`、`entity/RedisData.java` | 缓存工具在 `utils`；`RedisData` 有两个副本，`CacheClient` 用的是 `utils` 那份，`entity` 那份没人引用 | `CacheClient` 和 `utils/RedisData` 放 `hm-dianping-framework`；删除 `entity/RedisData.java` | `framework` 不能反过来依赖 `service` 的 `entity`；重复类会让 IDE/编译选择不确定 | `grep -R "class RedisData" src` 只剩一个；`mvn clean compile` 通过 |
| `src/main/java/com/hmdp/config/GetHttpSessionConfig.java` | 继承 `javax.websocket.server.ServerEndpointConfig.Configurator`，全项目没有引用 | 删除 | 死代码；当前聊天用的是 Spring STOMP，不是原生 `@ServerEndpoint`，留着只会多一个 `javax.websocket` 迁移点 | `grep -R "GetHttpSessionConfig" src` 无引用后删除 |
| `src/main/java/com/hmdp/utils/` | 公共常量、用户上下文、Redis 工具、锁、拦截器混在一起 | 按职责拆到 common / framework / web | 一个 `utils` 包同时被四层使用，无法判断依赖方向 | 每个模块的 `mvn dependency:tree` 不再出现向上依赖 |
| `pom.xml` | 所有代码一个 artifact，改一行依赖全项目重编 | 根 pom 加 4 个 module；common/framework/service/web 分开 | 先有物理边界，才能谈“哪些代码不该依赖 Redis/Web” | 根目录 `mvn clean package` 能按模块顺序构建 |
| `config/RedissonConfig.java`、`utils/SystemConstants.java`、`application.yaml` | Redis 地址、上传目录、数据源地址硬编码 | 阶段 3 外置为配置项；阶段 1/2 先不改，避免升级和配置重构混在一起 | 配置重构不是 Boot3 的前置条件；混在一起会扩大回滚范围 | 阶段 3 用环境变量/配置文件覆盖，不重新打包 |

**结论**：拆模块不是“为了看起来像 plus”，而是因为现在已经存在 `service → ws`、`service → servlet` 两处方向问题；如果直接把 `CacheClient` 搬进 framework，又会制造 `framework → entity`。先把它们修掉，模块才拆得干净。

## 1.3 目标：三阶段，不跳步

| 阶段 | 交付物 | 明确不做 | 通过标准 |
|---|---|---|---|
| 1. 单模块 Boot3 | JDK17、Boot 3.5.x、Jakarta、MP boot3、Redisson 3.52、MySQL 8+ 驱动 | 不拆模块、不引入 Kafka/ShardingSphere、不重写业务 | `mvn clean package` 通过；原接口可访问；聊天可握手 |
| 2. 最小多模块 | `common / framework / service / web` 四个模块；代码先原样搬 | 不改业务逻辑、不换 Redis Stream、不引入新中间件 | 根目录构建通过；jar 可启动；接口行为与阶段 1 一致 |
| 3. 能力升级 | Redis 封装、锁、雪花 ID、缓存、秒杀、订单、订阅、对账、聊天适配 | 不一次性全改；Kafka/分片放到第 7 章之后 | 每章独立提交、独立验证、可单独回滚 |

阶段 1 和阶段 2 是“结构升级”，阶段 3 才是“能力升级”。先把结构和依赖理顺，再谈高并发。

## 1.4 阶段 1：单模块先升 Boot3

**你的文件**：`pom.xml`、`src/main/java/com/hmdp/**`、`src/main/resources/application.yaml`。

**现在**：Spring Boot 2.6.2、JDK8、`javax.*`、MyBatis-Plus 3.4.3、Redisson 3.13.6、MySQL 驱动 5.1.47。

**改成**：

1. 新建分支：`git switch -c upgrade/boot3-single`。
2. 根 `pom.xml` 改 Boot 3.5.4、`java.version=17`，替换 MP/Redisson/MySQL 坐标（完整片段见 `02-tech-stack.md`）。
3. 全项目 `javax.*` → `jakarta.*`；删除 `config/GetHttpSessionConfig.java`；Service 的 `HttpSession` 参数暂时保留也能编译，但建议在阶段 2 一开始就删掉。
4. `application.yaml` 的 `spring.redis.*` 改成 `spring.data.redis.*`，驱动类改成 `com.mysql.cj.jdbc.Driver`。
5. 不拆模块，不引入 Kafka、ShardingSphere、Actuator。

**为什么**：Boot3 升级是横切改动，几乎每个类都要动 import、每个依赖都要换坐标；模块拆分也是横切改动，几乎每个文件都要搬家。两件事一起做，编译错误会混在一起，无法定位。先让单模块在 Boot3 下跑通，得到一条“已知可用”的基线。

**验证**：

```powershell
mvn -v                                  # 必须是 JDK 17
mvn -q clean package -DskipTests
mvn dependency:tree -Dincludes=com.baomidou:*,org.redisson:*,com.mysql:*
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
```

再跑 1.1 记录的三类接口。通过后打 tag：`git tag boot3-single-ok`。失败就回退到该分支起点，不要带着错误进入阶段 2。

## 1.5 阶段 2：最小多模块

**你的文件**：根 `pom.xml`，新增 `hm-dianping-common/`、`hm-dianping-framework/`、`hm-dianping-service/`、`hm-dianping-web/`；原 `src/` 下的代码按 `03-modules.md` 的映射表搬走。

**现在**：一个 artifact，包结构是 `com.hmdp.config/controller/dto/entity/mapper/service/utils/ws`。

**改成**：

```text
hm-dianping/
├─ pom.xml                          聚合 + dependencyManagement
├─ hm-dianping-common/              Result、DTO、异常、常量、通用工具
├─ hm-dianping-framework/           Redis、Redisson、缓存、ID、锁
├─ hm-dianping-service/             entity、mapper、service、service.impl
└─ hm-dianping-web/                 controller、config、interceptor、ws、启动类
```

模块职责与边界：

| 模块 | 放什么 | 依赖谁 | 禁止放什么 |
|---|---|---|---|
| `hm-dianping-common` | `Result`、`UserDTO`/`LoginFormDTO`/`Chat*DTO`、`ChatException`、`RedisConstants`/`SystemConstants`、`UserHolder`、`RegexUtils` | 只依赖 Lombok、Hutool、Jackson（databind） | Spring Web、MyBatis、Redis、Servlet |
| `hm-dianping-framework` | `CacheClient`、`RedisData`、`RedisIdWorker`、`SimpleRedisLock`/`ILock`、`RedissonConfig`、`unLock.lua` | common + spring-data-redis + Redisson + Hutool | Controller、Service、Entity、Servlet |
| `hm-dianping-service` | `entity`、`mapper`、`service`、`service.impl`、`VoucherMapper.xml`、`seckill.lua` | common + framework + MyBatis-Plus + MySQL 驱动 + Redis | Controller、WebSocket、Servlet、启动类 |
| `hm-dianping-web` | `HmDianPingApplication`、`controller`、`config`（含 `MybatisConfig`）、`interceptor`、`ws`、`application.yaml` | common + service + Web/WebSocket/Redis starter + MP | 业务实现、Mapper、Entity |

依赖方向只有一条：

```text
web ──> service ──> framework ──> common
 │                                  ^
 └──────────────────────────────────┘
```

`web` 可以直接用 `common` 的 DTO/`UserHolder`，但 `common` 不能反向依赖任何模块；`framework` 不依赖 `service`；`service` 不依赖 `web`。

最终包结构（包根仍是 `com.hmdp`）：

```text
com.hmdp
├─ dto / exception / utils                 common
├─ framework.redis / lock / id / config    framework
├─ entity / mapper / service / service.impl    service
└─ controller / config / interceptor / ws / HmDianPingApplication
                                               web
```

迁移顺序（详细命令见 `03-modules.md`）：

1. 根 pom 改成 `packaging=pom`，加 4 个 module 和 `dependencyManagement`。
2. 建 4 个模块目录和子 pom。
3. **机械搬迁**：只移动文件/资源，包名先不变，保证 import 不改。
4. 根目录 `mvn clean package -DskipTests`，修到通过。
5. 启动 `hm-dianping-web` 的 jar，做接口回归。
6. 再做包名/依赖清理：`ChatException` 上移、`HttpSession` 移除、framework 包重命名、`RedisData` 去重、拦截器归位。
7. 每一步单独提交；全部通过后打 tag `modules-ok`。

**为什么**：这 4 个模块是“最小可分边界”，不是 plus 的 8 个一级模块。`common` 单独存在，是为了让 `web` 不必为了一个 `Result` 去依赖 Redis/Redisson；`framework` 单独存在，是为了让 `service` 只依赖接口化的基础设施，而不是到处 `new RedissonClient`。先机械搬、再重构，是为了让“搬错文件”和“改错逻辑”分开暴露。

**验证**：

```powershell
mvn -q clean package -DskipTests
java -jar hm-dianping-web/target/hm-dianping.jar

# 依赖方向检查
mvn -pl hm-dianping-common dependency:tree
mvn -pl hm-dianping-framework dependency:tree
grep -R "com.hmdp.ws\|com.hmdp.controller\|jakarta.servlet" hm-dianping-service/src/main/java

# 版本唯一性
mvn dependency:tree -Dincludes=com.baomidou:*,org.redisson:*
```

`grep` 必须为空；`dependency:tree` 里 MyBatis-Plus、Redisson 只能各有一个版本。接口回归与 1.1 的记录逐项对比。

## 1.6 阶段 3：能力升级

**你的文件**：`hm-dianping-framework/` 新增 Redis/锁/ID 封装；`hm-dianping-service/` 改用户、商铺、券、订单；`hm-dianping-web/` 改 Controller/聊天适配。

**现在**：业务类直接注入 `StringRedisTemplate`；ID 用 `RedisIdWorker`；锁用 `SimpleRedisLock`/裸 `RLock`；秒杀用 Redis Stream；聊天用 STOMP + Redis token。

**改成**（按章推进，不一次全改）：

1. `04-foundation.md`：`RedisCache`/统一 key、`ServiceLock`、雪花 ID、布隆过滤器；业务层不再直接拼 Redis key。
2. `05-user-shop.md`：登录/用户拆分、商铺缓存穿透/击穿/雪崩。
3. `06-seckill.md`：访问令牌、限流、Lua、订单路由、对账；Redis Stream 先保留，Kafka 第 7 章再换。
4. `07-kafka.md`：Kafka 生产/消费可靠性、重试/DLQ、从 Redis Stream 迁移。
5. `08-extras.md`：订阅、延迟提醒、Top 买家、对账补偿、聊天保留并适配。

**为什么**：能力升级依赖阶段 2 的模块边界。比如 `ServiceLock` 放 framework，业务只依赖接口；如果还在单模块里，锁、缓存、业务相互引用，改一处会牵动全项目。

**验证**：每章自己的验证命令 + 一个端到端回归：登录 → 商铺 → 领券 → 秒杀 → 订单查询 → 聊天。任何一章不通过，只回滚该章，不回滚模块结构。

## 1.7 为什么不直接抄 plus 多模块

**你的文件**：`pom.xml`、`src/main/java/com/hmdp/**`；参考 `D:\java-project\xaingmu\hmdp-plus\pom.xml`、`hmdp-plus\hmdp-core-service\pom.xml`。

**现在**：plus 是 8 个一级模块加多层嵌套子模块（`hmdp-redisson-framework`、`hmdp-redis-tool-framework`、`hmdp-mq-framework` 下面还有子模块）；`hmdp-core-service` 依赖十几个内部框架，还带 Kafka、Actuator、Micrometer、ShardingSphere 相关模块。它的包名是 `org.javaup`，自动装配大量使用 `spring.factories`/`AutoConfiguration.imports`。

**改成**：本章的 4 模块路线，plus 只作为参考实现：

- 版本选型：Boot 3.5.4、MP 3.5.7 boot3、Redisson 3.52.0、Hutool 5.8.25。
- 依赖方向：基础设施在下，业务在上；不跨层。
- 具体算法/封装思路：缓存、锁、ID、MQ；看它怎么拆接口，不抄它的模块树。
- 聊天、好友、你的业务代码保留在自己的 `com.hmdp` 下。

**为什么**：

1. **变量太多**：Boot3 升级 + 模块拆分 + 引入 Kafka/分片 + 包名替换，四个变量一起动，编译错误无法归因。
2. **依赖不匹配**：plus 的 `core-service` 需要 Kafka/ShardingSphere/Actuator 等本阶段不需要的依赖；先抄进来，启动配置、中间件、SQL 都要跟着改。
3. **包名成本**：`org.javaup` → `com.hmdp` 的全量重命名会污染 diff，代码历史不可读。
4. **模块边界是结果，不是起点**：plus 的模块是按它已完成的能力拆的；你的项目还没这些能力，先拆这么细只会增加空模块和 POM 维护成本。
5. **学习目标**：这份文档要你理解“为什么这么拆”，不是把 plus 的文件树复制一遍。

**验证**：阶段 2 完成后，`mvn dependency:tree` 里不应出现 `org.javaup:*`、`spring-kafka`、`shardingsphere-*`；`rg -n "org\.javaup" .` 为空；应用只依赖 MySQL/Redis 就能启动。等第 7 章真正需要 Kafka 时，再单独加依赖、单独验证。

## 1.8 阶段门禁

| 门禁 | 必须通过 | 失败时 |
|---|---|---|
| 进入阶段 2 前 | 单模块 Boot3 `mvn clean package` + 启动 + 接口回归 | 回到 `boot3-single` 分支修，不带病拆模块 |
| 进入阶段 3 前 | 4 模块根构建 + jar 启动 + 依赖方向检查 + 聊天握手 | 回到 `modules-ok` 前一个提交，先修模块，不改业务 |
| 每章能力升级 | 本章验证 + 登录/商铺/秒杀/订单/聊天回归 | 只回滚本章提交；模块结构不动 |

架构改造的完成标准不是“看起来像 plus”，而是：**依赖方向可检查、每层可单独编译、出问题能定位到某一层**。

---

# 2. 技术栈升级

> 目标：在**单模块**内把 JDK8 / Boot 2.6.2 升到 JDK17 / Boot 3.5.x，代码先编译、再启动。
>
> 本章不引入 Kafka、ShardingSphere、Sa-Token、Actuator；这些留到第 7 章及以后。
>
> 版本基线对齐参考项目 `hmdp-plus`：Boot 3.5.4、MyBatis-Plus 3.5.7、Redisson 3.52.0、Hutool 5.8.25。补丁版可以换，但一次只动一个变量。

## 2.1 版本总表

**你的文件**：`pom.xml`。

**现在**：Boot 2.6.2 / JDK8；MyBatis-Plus 3.4.3；Redisson 3.13.6；MySQL 驱动 5.1.47；Hutool 5.7.17。

**改成**：

| 组件 | 现在 | 目标 | 说明 |
|---|---|---|---|
| JDK | 1.8 | **17** | Boot3 最低要求；LTS |
| Spring Boot | 2.6.2 | **3.5.4**（3.5.x） | 对齐 plus；补丁版可换，不混用 |
| Spring Framework | 5.3.x | 6.2.x | 由 Boot 管理，不手写 |
| Servlet / EE | `javax.*` | `jakarta.*` | Tomcat 10.1 |
| MyBatis-Plus | 3.4.3 | **3.5.7** | 必须用 `mybatis-plus-spring-boot3-starter` |
| Redisson | 3.13.6 | **3.52.0** | 继续用 plain `redisson` + 手写配置 |
| MySQL 驱动 | `mysql:mysql-connector-java:5.1.47` | **`com.mysql:mysql-connector-j`** | 版本交给 Boot；3.5.x 为 9.x 线 |
| Hutool | 5.7.17 | **5.8.25** | API 基本不变 |
| Lombok | Boot 管理 | Boot 管理（1.18.3x/4x） | 不手写版本 |
| Tomcat | 9.x | 10.1.x | 由 Boot 管理 |

**为什么**：JDK17 是 Boot3 的硬门槛；Jakarta 是 Boot3/Tomcat10 的命名空间；MyBatis-Plus 必须换 boot3 starter，否则启动期会报 `Invalid value type` 或自动配置不生效；Redisson 升到 3.52 是为了避开旧版 Netty/Jackson 与 Boot3 依赖的冲突，plain 依赖本身不参与 Spring 自动配置。

**验证**：

```powershell
mvn -v
mvn help:evaluate -Dexpression=project.parent.version -q -DforceStdout
mvn dependency:tree -Dincludes=org.springframework.boot:*,com.baomidou:*,org.redisson:*,com.mysql:*
```

## 2.2 JDK 17

**你的文件**：`pom.xml`、IDE 的 Project SDK、CI 的 `JAVA_HOME`。

**现在**：

```xml
<properties>
    <java.version>1.8</java.version>
</properties>
```

**改成**：

```xml
<properties>
    <java.version>17</java.version>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
</properties>
```

用 `spring-boot-starter-parent` 时不需要再手写 `maven-compiler-plugin` 的 source/target；父 POM 会按 `java.version` 配。IDE 里把 Project SDK、Modules SDK、Maven Runner 的 JRE 都改成 17。

**为什么**：Boot 3.5 要求 Java 17+；只改 pom 不改 IDE/CI，会出现 `invalid target release: 17` 或编译到一半找不到 `javac`。项目当前代码没有必须改写的 Java 8 语法，先升 JDK 不会强迫你重写业务。

**验证**：

```powershell
mvn -v
# 输出里必须是 Java 17
mvn -q clean compile
javap -verbose target/classes/com/hmdp/HmDianPingApplication.class | findstr "major version"
# 期望 major version: 61
```

## 2.3 根 pom 改造

**你的文件**：`D:\java-project\xaingmu\hm-dianping\pom.xml`。

**现在**：`spring-boot-starter-parent:2.6.2`、`java.version=1.8`、旧 MP/Redisson/MySQL 坐标。

**改成**（阶段 1 的单模块版本；模块化版本见 `03-modules.md`）：

```xml
<parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>3.5.4</version>
    <relativePath/>
</parent>

<groupId>com.hmdp</groupId>
<artifactId>hm-dianping</artifactId>
<version>0.0.1-SNAPSHOT</version>
<name>hm-dianping</name>

<properties>
    <java.version>17</java.version>
    <mybatis-plus.version>3.5.7</mybatis-plus.version>
    <redisson.version>3.52.0</redisson.version>
    <hutool.version>5.8.25</hutool.version>
</properties>

<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-websocket</artifactId>
    </dependency>
    <dependency>
        <groupId>org.apache.commons</groupId>
        <artifactId>commons-pool2</artifactId>
    </dependency>
    <dependency>
        <groupId>org.aspectj</groupId>
        <artifactId>aspectjweaver</artifactId>
    </dependency>

    <dependency>
        <groupId>com.mysql</groupId>
        <artifactId>mysql-connector-j</artifactId>
        <scope>runtime</scope>
    </dependency>
    <dependency>
        <groupId>com.baomidou</groupId>
        <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
        <version>${mybatis-plus.version}</version>
    </dependency>
    <dependency>
        <groupId>cn.hutool</groupId>
        <artifactId>hutool-all</artifactId>
        <version>${hutool.version}</version>
    </dependency>
    <dependency>
        <groupId>org.redisson</groupId>
        <artifactId>redisson</artifactId>
        <version>${redisson.version}</version>
    </dependency>

    <dependency>
        <groupId>org.projectlombok</groupId>
        <artifactId>lombok</artifactId>
        <optional>true</optional>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-test</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>

<build>
    <plugins>
        <plugin>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-maven-plugin</artifactId>
            <configuration>
                <excludes>
                    <exclude>
                        <groupId>org.projectlombok</groupId>
                        <artifactId>lombok</artifactId>
                    </exclude>
                </excludes>
            </configuration>
        </plugin>
    </plugins>
</build>
```

要点：

- 上面只列 `pom.xml` 的关键片段，保留原文件的 `<project>`、`<modelVersion>` 和外层 `<build>` 结构。
- `mysql-connector-j`、`commons-pool2`、`aspectjweaver`、Lombok 不写版本，交给 Boot 3.5.4 的依赖管理。
- MP/Redisson/Hutool 不归 Boot 管，必须显式写版本。
- 不要同时保留 `mybatis-plus-boot-starter` 和 `mybatis-plus-spring-boot3-starter`。
- 不要加 `spring-boot-starter-jdbc`；MP boot3 starter 会带 JDBC。
- 本篇用 3.5.4 对齐 plus；如果本地只有 3.5.16，可以把 parent 换成 3.5.16，但不要 3.5.4 的 parent 配 3.5.16 的 BOM。

**为什么**：Boot3 的 parent 统一管理 Spring/Jackson/Tomcat/MySQL/Lombok 版本；手写这些版本最容易出现“依赖仲裁到旧版”。MP/Redisson/Hutool 需要独立升级，所以单独提 property，方便以后只改一处。

**验证**：

```powershell
mvn -q clean package -DskipTests
mvn dependency:tree -Dincludes=com.baomidou:*,org.redisson:*,com.mysql:*
```

## 2.4 `javax.*` → `jakarta.*`

**你的文件**：`src/main/java/com/hmdp/**` 和 `src/test/java/com/hmdp/**`，重点是 `config/`、`controller/`、`service/`、`utils/`、`test/`。

**现在**：`javax.annotation.Resource`、`javax.annotation.PostConstruct`、`javax.servlet.http.*`、`javax.websocket.*`（`GetHttpSessionConfig`）。

**改成**：

| 旧 import | 新 import | 主要文件 |
|---|---|---|
| `javax.annotation.Resource` | `jakarta.annotation.Resource` | 所有 `@Resource` 注入类（Controller/Service/Utils/WS） |
| `javax.annotation.PostConstruct` | `jakarta.annotation.PostConstruct` | `service/impl/VoucherOrderServiceImpl.java` |
| `javax.servlet.http.HttpServletRequest` / `HttpServletResponse` | `jakarta.servlet.http.*` | `utils/LoginInterceptor.java`、`utils/RefreshTokenInterceptor.java` |
| `javax.servlet.http.HttpSession` | `jakarta.servlet.http.HttpSession` | `controller/UserController.java`、`service/IUserService.java`、`service/impl/UserServiceImpl.java` |
| `javax.websocket.*` | `jakarta.websocket.*` | `config/GetHttpSessionConfig.java`；**该类无引用，直接删** |

代码示例：

```java
import jakarta.annotation.PostConstruct;
import jakarta.annotation.Resource;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
```

注意：

- `@Resource` 用 `jakarta.annotation.Resource`，不要用 `jakarta.inject.Resource`。
- `@PostConstruct` 也是 `jakarta.annotation.PostConstruct`。
- 测试类 `src/test/java/com/hmdp/**` 里也有 `javax.annotation.Resource`；`mvn package -DskipTests` 仍会编译测试，别漏。`-DskipTests` 只跳过执行，不跳过测试编译。
- `HttpSession` 只改 import 能先编译；更干净的做法是阶段 2 把 Service 的 `HttpSession` 参数删掉（见 `03-modules.md`）。
- 不要为了兼容再引入 `javax.annotation-api`/`javax.servlet-api`；那只是把旧命名空间带回来，和 Boot3 的 Tomcat 10 不匹配。
- 当前聊天是 Spring STOMP，不是原生 `@ServerEndpoint`；`GetHttpSessionConfig` 是死代码，删掉比迁移更省事。

**为什么**：Jakarta EE 9 之后包名从 `javax.*` 改为 `jakarta.*`，Boot3 的 Tomcat 10 只提供 `jakarta.servlet`。旧类不会在 classpath 上，编译期就是“程序包不存在”。

**验证**：

```powershell
rg -n "javax\." src/main/java src/test/java
# 无输出
mvn -q clean compile
```

## 2.5 MyBatis-Plus 3.4.3 → 3.5.7 boot3

**你的文件**：`pom.xml`、`src/main/java/com/hmdp/config/MybatisConfig.java`、`application.yaml`。

**现在**：

```xml
<dependency>
    <groupId>com.baomidou</groupId>
    <artifactId>mybatis-plus-boot-starter</artifactId>
    <version>3.4.3</version>
</dependency>
```

**改成**：

```xml
<dependency>
    <groupId>com.baomidou</groupId>
    <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
    <version>3.5.7</version>
</dependency>
```

配置类基本不用改：

```java
// src/main/java/com/hmdp/config/MybatisConfig.java
@Configuration
public class MybatisConfig {
    @Bean
    public MybatisPlusInterceptor mybatisPlusInterceptor() {
        MybatisPlusInterceptor interceptor = new MybatisPlusInterceptor();
        interceptor.addInnerInterceptor(new PaginationInnerInterceptor(DbType.MYSQL));
        return interceptor;
    }
}
```

`@MapperScan("com.hmdp.mapper")`、`mybatis-plus.type-aliases-package: com.hmdp.entity`、`resources/mapper/VoucherMapper.xml` 都不用改。

**为什么**：`mybatis-plus-boot-starter` 是 Boot2 的 starter，底层 `mybatis-spring` 2.x 与 Spring 6 不兼容。只把 3.4.3 改成 3.5.7、坐标不变，仍会在启动时遇到 `Invalid value type for attribute 'factoryBeanObjectType'` 或 MyBatis-Plus 自动配置不生效。必须换 artifact。

**验证**：

```powershell
mvn -q clean package -DskipTests
mvn dependency:tree -Dincludes=com.baomidou:*
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
curl http://localhost:8081/shop-type/list
curl http://localhost:8081/shop/1
```

`dependency:tree` 里只能有一个 `mybatis-plus-spring-boot3-starter`，以及一份 `mybatis-spring` 3.x。

## 2.6 Redisson 3.13.6 → 3.52.0

**你的文件**：`pom.xml`、`src/main/java/com/hmdp/config/RedissonConfig.java`、`service/impl/VoucherOrderServiceImpl.java`。

**现在**：

```xml
<dependency>
    <groupId>org.redisson</groupId>
    <artifactId>redisson</artifactId>
    <version>3.13.6</version>
</dependency>
```

**改成**：

```xml
<dependency>
    <groupId>org.redisson</groupId>
    <artifactId>redisson</artifactId>
    <version>3.52.0</version>
</dependency>
```

`RedissonConfig` 的 API 不变：

```java
Config config = new Config();
config.useSingleServer().setAddress("redis://192.168.100.101:6379");
return Redisson.create(config);
```

**为什么**：继续用 plain `redisson`，不换 `redisson-spring-boot-starter`。原因是当前项目已经有手写 `RedissonConfig`；再加 starter 会出现两个 `RedissonClient` 配置来源，还要处理 starter 与 Spring Data Redis 的版本匹配。plain 依赖不掺和 Spring 自动配置，升级变量最少。地址硬编码的问题留到阶段 3 外置，不在这次升级里解决。

**验证**：

```powershell
mvn dependency:tree -Dincludes=org.redisson:*
# 只有一个 3.52.0
```

启动后跑一次秒杀链路（或写个临时测试注入 `RedissonClient`，执行 `getLock("test").tryLock()`），能拿到锁并释放即可。不要只看“编译通过”。

## 2.7 MySQL 驱动 5.1.47 → `com.mysql:mysql-connector-j`

**你的文件**：`pom.xml`、`src/main/resources/application.yaml`。

**现在**：

```xml
<dependency>
    <groupId>mysql</groupId>
    <artifactId>mysql-connector-java</artifactId>
    <version>5.1.47</version>
    <scope>runtime</scope>
</dependency>
```

```yaml
driver-class-name: com.mysql.jdbc.Driver
url: jdbc:mysql://192.168.100.101:3306/hmdp?useSSL=false&serverTimezone=UTC&useUnicode=true&characterEncoding=utf-8
```

**改成**：

```xml
<dependency>
    <groupId>com.mysql</groupId>
    <artifactId>mysql-connector-j</artifactId>
    <scope>runtime</scope>
</dependency>
```

```yaml
driver-class-name: com.mysql.cj.jdbc.Driver
url: "jdbc:mysql://192.168.100.101:3306/hmdp?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&useUnicode=true&characterEncoding=utf8"
```

说明：

- 版本不写，Boot 3.5.x 管理；3.5.x 当前是 9.x 线。如果数据库是 MySQL 5.7 且 9.x 驱动连接异常，显式降到 `8.4.0`（8.x 最后一个稳定线），不要回到 5.1.47。
- 新版驱动类固定 `com.mysql.cj.jdbc.Driver`；`com.mysql.jdbc.Driver` 已废弃/移除。
- MySQL 8 的 `caching_sha2_password` 在非 SSL 连接下需要 `allowPublicKeyRetrieval=true`；开发环境可以，生产环境应配 SSL。
- `serverTimezone=Asia/Shanghai` 比 `UTC` 更符合当前业务时间字段；如果数据库存的是 UTC，按实际改。

**为什么**：5.1.47 的驱动类在 Boot3 下会报 `Cannot load driver class: com.mysql.jdbc.Driver`；新坐标 `com.mysql:mysql-connector-j` 是 MySQL 官方现在的坐标，Boot 直接管理版本，避免手写过期版本。

**验证**：

```powershell
mvn dependency:tree -Dincludes=com.mysql:*
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
```

启动日志里数据源初始化成功；调 `/shop/1` 能读到库里的数据。只启动不查询不算验证。

## 2.8 `application.yaml`：Redis 前缀也要迁

**你的文件**：`src/main/resources/application.yaml`。

**现在**：`spring.redis.*`、旧驱动类；其他配置不变。

**改成**：

```yaml
server:
  port: 8081

spring:
  application:
    name: hmdp
  datasource:
    driver-class-name: com.mysql.cj.jdbc.Driver
    url: "jdbc:mysql://192.168.100.101:3306/hmdp?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&useUnicode=true&characterEncoding=utf8"
    username: root
    password: Atguigu.123
  data:
    redis:
      host: 192.168.100.101
      port: 6379
      lettuce:
        pool:
          max-active: 10
          max-idle: 10
          min-idle: 1
          time-between-eviction-runs: 8s
  jackson:
    default-property-inclusion: non_null

mybatis-plus:
  type-aliases-package: com.hmdp.entity

logging:
  level:
    com.hmdp: debug
```

关键变化：

- `spring.redis.*` → `spring.data.redis.*`（Boot 3.0 起迁移）。
- `driver-class-name` 改 `com.mysql.cj.jdbc.Driver`。
- `application.yaml` 里的密码是明文；阶段 3 再考虑环境变量/配置中心，不在这次升级里做。

**为什么**：Boot3 不会再把 `spring.redis` 绑定到 Redis 自动配置。配置不改，应用会用默认 `localhost:6379`，但启动不一定报错，最容易出现“本地能跑、服务器连错 Redis”的隐性故障。

**验证**：

```powershell
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
# 看启动日志里的 Lettuce/Redis 地址，必须是 192.168.100.101:6379
# 调登录验证码接口，确认 Redis 写入成功
curl -X POST "http://localhost:8081/user/code?phone=13800000000"
```

如果日志里出现 `localhost:6379`，说明还在用旧前缀或没重新打包。

## 2.9 Hutool 与 Lombok

| 你的文件 | 现在 | 改成 | 为什么 | 验证 |
|---|---|---|---|---|
| `pom.xml` | `hutool-all:5.7.17` | `hutool-all:5.8.25` | 5.8.x 对 JDK17 更稳，`JSONUtil`/`BeanUtil` API 兼容 | `mvn clean compile`；登录/商铺/聊天用到 Hutool 的路径回归 |
| `pom.xml` | Lombok 由 Boot 2.6.2 管理 | 不写版本，由 Boot 3.5.x 管理 | Boot 管理的 Lombok 与 JDK17 匹配；手写旧版会出 `JCTree` 错误 | IDE 开启 annotation processing；`mvn clean compile` 通过 |

Lombok 补充：

- IntelliJ：`Settings → Build → Compiler → Annotation Processors → Enable annotation processing`。
- 如果报 `java.lang.NoSuchFieldError: Class com.sun.tools.javac.tree.JCTree$JCImport...`，说明 Lombok 太旧；删掉显式版本，让 Boot 管，或升到 1.18.30+。
- 不要给每个模块重复写 Lombok 版本；阶段 2 会把它放到父 pom。

## 2.10 常见编译/启动错误

| 错误 | 原因 | 处理 |
|---|---|---|
| `程序包javax.annotation不存在` | 还在用旧命名空间 | 全量替换为 `jakarta.annotation`；不要加 `javax.annotation-api` |
| `程序包javax.servlet.http不存在` | Boot3 用 Jakarta Servlet | 改 `jakarta.servlet.http`；Service 层顺手删掉 `HttpSession` |
| `程序包javax.websocket不存在` | `GetHttpSessionConfig` 是死代码 | 删除该类；当前聊天用 Spring STOMP |
| `Invalid value type for attribute 'factoryBeanObjectType'` | MyBatis-Plus Boot2 starter 配 Spring 6 | 换 `mybatis-plus-spring-boot3-starter:3.5.7`，删旧 starter |
| `java.lang.NoSuchFieldError: ... JCTree$JCImport` | Lombok 版本过旧 | 删显式版本，使用 Boot 管理版本；IDE 开注解处理 |
| `Cannot load driver class: com.mysql.jdbc.Driver` | yaml 还是旧驱动类 | 改 `com.mysql.cj.jdbc.Driver`，依赖换 `com.mysql:mysql-connector-j` |
| `No suitable driver found for jdbc:mysql://...` | 缺 MySQL runtime 依赖，或模块没继承到 | `mvn dependency:tree` 确认 connector-j 在 runtime；模块 pom 补依赖 |
| Redis 连到了 `localhost:6379` | 还在用 `spring.redis` | 改 `spring.data.redis`，重新打包启动 |
| `No qualifying bean of type 'StringRedisTemplate'` | 模块缺 `spring-boot-starter-data-redis` | 哪个模块直接用 Redis，就在哪个模块显式加 starter，不要靠猜传递依赖 |
| `Unable to find main class` | `spring-boot-maven-plugin` 配在了非 web 模块，或没配 mainClass | 阶段 2 只在 `hm-dianping-web` 配 repackage 和 `mainClass` |
| `java: 无效的源发行版: 17` | Maven 实际用 JDK8 跑 | 改 `JAVA_HOME`/IDE Runner JRE，确认 `mvn -v` |
| `NoSuchMethodError` 出现在 Redisson/Spring Data | 混用了 starter 和 plain redisson，或版本不匹配 | 保留 plain `redisson:3.52.0` + 手写配置，移除 starter |

## 2.11 验证清单

**你的文件**：`pom.xml`、`application.yaml`、`src/main/java`。

**现在**：旧栈。

**改成**：完成 2.2–2.9 后按下面顺序验。

**为什么**：升级不是“编译过了就算完”，运行期属性、驱动、Redis 版本都可能埋雷。

**验证**：

```powershell
mvn -v
mvn -q clean package -DskipTests
mvn dependency:tree -Dincludes=com.baomidou:*,org.redisson:*,com.mysql:*
rg -n "javax\." src/main/java src/test/java

java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar

curl http://localhost:8081/shop-type/list
curl http://localhost:8081/shop/1
curl -X POST "http://localhost:8081/user/code?phone=13800000000"
```

逐项确认：

- [ ] JDK 17，Maven 编译产物 major version 61。
- [ ] 只有一个 Spring Boot 3.5.x。
- [ ] 没有 `javax.*` 残留。
- [ ] 只有 `mybatis-plus-spring-boot3-starter`，没有旧 starter。
- [ ] Redisson 3.52.0，且没有 `redisson-spring-boot-starter` 混用。
- [ ] MySQL 驱动是 `com.mysql:mysql-connector-j`，驱动类 `com.mysql.cj.jdbc.Driver`。
- [ ] Redis 配置在 `spring.data.redis`，启动后连的是配置地址。
- [ ] 应用能启动，商铺、登录验证码接口能通。
- [ ] 聊天 WebSocket 能握手（需要 Redis token）。
- [ ] 没有引入 Kafka/ShardingSphere。

全通过后再打 tag `boot3-single-ok`，进入 `03-modules.md`。

---

# 3. 最小多模块改造

> 前提：`02-tech-stack.md` 的单模块 Boot3 已经 `mvn clean package` 通过，接口能跑。
>
> 目标：拆成 4 个模块，包根仍是 `com.hmdp`。先“原样搬代码 + 编译通过”，再逐个修依赖方向。不引入 Kafka/ShardingSphere。
>
> 每一步一个 commit；机械搬迁和逻辑重构分开提交，出问题能只回滚其中一类。

## 3.1 模块划分：4 个，不是 8 个

**你的文件**：`pom.xml`、`src/main/java/com/hmdp/**`。

**现在**：一个模块，`config/controller/dto/entity/mapper/service/utils/ws` 全在一起。

**改成**：

| 模块 | 职责 | 放什么 | 依赖 | 禁止 |
|---|---|---|---|---|
| `hm-dianping-common` | 跨层共享、无基础设施 | `dto/`、`ChatException`、`RedisConstants`、`SystemConstants`、`UserHolder`、`Regex*` | Lombok、Hutool、Jackson（databind） | Spring Web、MyBatis、Redis、Servlet |
| `hm-dianping-framework` | 基础设施封装 | `CacheClient`、`RedisData`、`RedisIdWorker`、`SimpleRedisLock`/`ILock`、`RedissonConfig`、`unLock.lua` | common、spring-data-redis、Redisson、Hutool | Controller、Service、Entity、Servlet |
| `hm-dianping-service` | 领域与持久化 | `entity`、`mapper`、`service`、`service.impl`、`VoucherMapper.xml`、`seckill.lua` | common、framework、MP、MySQL、Redis | Controller、WebSocket、Servlet、启动类 |
| `hm-dianping-web` | 交付层 | 启动类、`controller`、`config`（含 `MybatisConfig`）、`interceptor`、`ws`、`application.yaml` | common、service、Web/WebSocket/Redis starter、MP | Mapper、Entity、业务实现 |

依赖方向：

```text
hm-dianping-web
   ├── hm-dianping-service
   │      ├── hm-dianping-framework
   │      │      └── hm-dianping-common
   │      └── hm-dianping-common
   └── hm-dianping-common
```

最终包结构：

```text
com.hmdp
├─ dto / exception / utils                     common
├─ framework.redis / lock / id / config        framework
├─ entity / mapper / service / service.impl    service
└─ controller / config / interceptor / ws / HmDianPingApplication
                                               web
```

为什么不是 3 个（把 common 并进 framework）：

- `web` 只需要 `Result`/`UserHolder`，不应该为了一个 DTO 把 Redis/Redisson 拖进来。
- `common` 可以做成纯 Java 依赖，编译快、测试简单；合并后它会变成“什么都有的杂物间”。
- 4 个模块已经是最小清晰边界；再拆 `api`/`parameter`/`mq` 就是 plus 的规模，当前不需要。

**为什么**：先用物理模块把“谁能依赖谁”固定下来，后面改缓存、锁、秒杀时，编译器会帮你挡住反向依赖。

**验证**：

```powershell
mvn -q clean package -DskipTests
mvn -pl hm-dianping-common dependency:tree
mvn -pl hm-dianping-framework dependency:tree
```

## 3.2 父 pom：聚合 + 版本管理

**你的文件**：`D:\java-project\xaingmu\hm-dianping\pom.xml`。

**现在**：单模块 `pom.xml`，`packaging` 默认 jar，依赖直接写在根上。

**改成**：

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.4</version>
        <relativePath/>
    </parent>

    <groupId>com.hmdp</groupId>
    <artifactId>hm-dianping</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <packaging>pom</packaging>

    <modules>
        <module>hm-dianping-common</module>
        <module>hm-dianping-framework</module>
        <module>hm-dianping-service</module>
        <module>hm-dianping-web</module>
    </modules>

    <properties>
        <java.version>17</java.version>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <mybatis-plus.version>3.5.7</mybatis-plus.version>
        <redisson.version>3.52.0</redisson.version>
        <hutool.version>5.8.25</hutool.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>com.hmdp</groupId>
                <artifactId>hm-dianping-common</artifactId>
                <version>${project.version}</version>
            </dependency>
            <dependency>
                <groupId>com.hmdp</groupId>
                <artifactId>hm-dianping-framework</artifactId>
                <version>${project.version}</version>
            </dependency>
            <dependency>
                <groupId>com.hmdp</groupId>
                <artifactId>hm-dianping-service</artifactId>
                <version>${project.version}</version>
            </dependency>

            <dependency>
                <groupId>com.baomidou</groupId>
                <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
                <version>${mybatis-plus.version}</version>
            </dependency>
            <dependency>
                <groupId>org.redisson</groupId>
                <artifactId>redisson</artifactId>
                <version>${redisson.version}</version>
            </dependency>
            <dependency>
                <groupId>cn.hutool</groupId>
                <artifactId>hutool-all</artifactId>
                <version>${hutool.version}</version>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <dependencies>
        <!-- 所有子模块共用 Lombok；optional 不向下游传递 -->
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>
</project>
```

说明：

- 父 POM 继续用 `spring-boot-starter-parent`，Boot 依赖（Jackson/Tomcat/MySQL/Lombok）全部由它管理；只有 MP/Redisson/Hutool 需要自己写版本。
- 内部模块版本用 `${project.version}`，不要在每个子 pom 重复写 `0.0.1-SNAPSHOT`。
- 不使用 plus 的 `flatten-maven-plugin` / `${revision}`；当前 4 个模块不需要 CI-friendly 版本。
- `packaging` 必须是 `pom`，否则根目录不能聚合。

下面子模块的 pom 只列关键片段；实际文件要有 `<project>` 根、`<modelVersion>`，`<parent>` 必须写在 `<artifactId>` 前面。

**为什么**：版本只在一个地方改；子模块不会各自漂移。父 POM 管依赖版本，子 POM 只声明“我需要什么”。

**验证**：

```powershell
mvn help:effective-pom -Doutput=target/effective-pom.xml
mvn -q validate
```

## 3.3 `hm-dianping-common`

**你的文件**：原 `src/main/java/com/hmdp/dto/`、`utils/UserHolder.java`、`utils/RedisConstants.java`、`utils/SystemConstants.java`、`utils/RegexPatterns.java`、`utils/RegexUtils.java`、`ws/ChatException.java`。

**现在**：这些类混在单模块里；`ChatException` 在 `ws` 包，Service 直接 import。

**改成**：

```text
hm-dianping-common/src/main/java/com/hmdp/
├─ dto/            Result、UserDTO、LoginFormDTO、ScrollResult、Chat*DTO
├─ exception/      ChatException
└─ utils/          UserHolder、RedisConstants、SystemConstants、RegexPatterns、RegexUtils
```

```xml
<parent>
    <groupId>com.hmdp</groupId>
    <artifactId>hm-dianping</artifactId>
    <version>0.0.1-SNAPSHOT</version>
</parent>
<artifactId>hm-dianping-common</artifactId>

<dependencies>
    <dependency>
        <groupId>cn.hutool</groupId>
        <artifactId>hutool-all</artifactId>
    </dependency>
    <dependency>
        <groupId>com.fasterxml.jackson.core</groupId>
        <artifactId>jackson-databind</artifactId>
    </dependency>
</dependencies>
```

- `jackson-databind` 是给 `ChatMessageDTO` 的 `@JsonSerialize(using = ToStringSerializer.class)` 用的；不引 Web。
- `PasswordEncoder` 全项目无引用，删除；否则 common 还要为了 `DigestUtils` 引入 `spring-core`，不值得。
- 不要在这里放 `CacheClient`/`RedisIdWorker`/拦截器；它们属于 framework/web。
- 包名说明：本章机械搬迁保留 `com.hmdp.dto` / `com.hmdp.exception`；第 4 章直接在这些包下新增 `com.hmdp.enums`、`com.hmdp.constant`，不再加一层 `com.hmdp.common`。包名调整单独提交，不要和业务改造混在一起。

**为什么**：common 是唯一一个可以被所有模块依赖的模块，必须保持“无业务、无中间件”。它一旦依赖 Redis，`web` 想用 `Result` 就得先有 Redis 配置，模块边界就废了。

**验证**：

```powershell
mvn -q -pl hm-dianping-common -am clean package
mvn -pl hm-dianping-common dependency:tree
# 不应出现 spring-boot-starter-web / data-redis / mybatis-plus / redisson / servlet
```

## 3.4 `hm-dianping-framework`

**你的文件**：原 `utils/CacheClient.java`、`utils/RedisData.java`、`utils/RedisIdWorker.java`、`utils/SimpleRedisLock.java`、`utils/ILcok.java`、`config/RedissonConfig.java`、`resources/unLock.lua`。

**现在**：这些类都在单模块的 `utils`/`config` 里，Service 直接 new/注入。

**改成**：

```text
hm-dianping-framework/src/main/java/com/hmdp/framework/
├─ redis/     CacheClient、RedisData
├─ id/        RedisIdWorker
├─ lock/      ILock、SimpleRedisLock
└─ config/    RedissonConfig

hm-dianping-framework/src/main/resources/
└─ unLock.lua
```

```xml
<parent>
    <groupId>com.hmdp</groupId>
    <artifactId>hm-dianping</artifactId>
    <version>0.0.1-SNAPSHOT</version>
</parent>
<artifactId>hm-dianping-framework</artifactId>

<dependencies>
    <dependency>
        <groupId>com.hmdp</groupId>
        <artifactId>hm-dianping-common</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    <dependency>
        <groupId>org.apache.commons</groupId>
        <artifactId>commons-pool2</artifactId>
    </dependency>
    <dependency>
        <groupId>org.redisson</groupId>
        <artifactId>redisson</artifactId>
    </dependency>
    <dependency>
        <groupId>cn.hutool</groupId>
        <artifactId>hutool-all</artifactId>
    </dependency>
</dependencies>
```

要点：

- `unLock.lua` 必须跟 `SimpleRedisLock` 在同一个模块的 resources 下，否则 framework 独立测试/复用时找不到脚本。
- `RedissonConfig` 放 `com.hmdp.config`；它只被 Spring 扫描，不需要别人 import。第 4 章的示例如果仍按旧路径 `com.hmdp.config.RedissonConfig` 写，执行时只改 package 和文件位置，代码内容不变；两种放法都能跑，但只能有一个 `RedissonClient` bean。
- 不要依赖 `spring-boot-starter-web`；framework 不碰 Servlet。
- `ILcok` 是拼写错误，阶段 2 清理时改成 `ILock`（只影响 `SimpleRedisLock`，没有其他引用）。

**为什么**：framework 是“可被业务复用、但不需要知道业务实体”的层。把 Redis/Redisson/ID/锁放这里，Service 只依赖接口；以后换雪花 ID、换锁实现，不动业务代码。

**验证**：

```powershell
mvn -q -pl hm-dianping-framework -am clean package
mvn -pl hm-dianping-framework dependency:tree
# 不应出现 spring-boot-starter-web / jakarta.servlet / mybatis-plus
```

## 3.5 `hm-dianping-service`

**你的文件**：原 `entity/`、`mapper/`、`service/`、`service/impl/`、`resources/mapper/VoucherMapper.xml`、`resources/seckill.lua`。

**现在**：业务、实体、Mapper、Lua 全在单模块。

**改成**：

```text
hm-dianping-service/src/main/java/com/hmdp/
├─ entity/
├─ mapper/
├─ service/
└─ service/impl/

hm-dianping-service/src/main/resources/
├─ mapper/VoucherMapper.xml
└─ seckill.lua
```

```xml
<parent>
    <groupId>com.hmdp</groupId>
    <artifactId>hm-dianping</artifactId>
    <version>0.0.1-SNAPSHOT</version>
</parent>
<artifactId>hm-dianping-service</artifactId>

<dependencies>
    <dependency>
        <groupId>com.hmdp</groupId>
        <artifactId>hm-dianping-common</artifactId>
    </dependency>
    <dependency>
        <groupId>com.hmdp</groupId>
        <artifactId>hm-dianping-framework</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    <dependency>
        <groupId>com.baomidou</groupId>
        <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
    </dependency>
    <dependency>
        <groupId>com.mysql</groupId>
        <artifactId>mysql-connector-j</artifactId>
        <scope>runtime</scope>
    </dependency>
    <dependency>
        <groupId>cn.hutool</groupId>
        <artifactId>hutool-all</artifactId>
    </dependency>
</dependencies>
```

要点：

- `seckill.lua` 放 service：`VoucherOrderServiceImpl` 用 `ClassPathResource("seckill.lua")` 加载；放 web 会导致 service 单独测试时找不到。
- `VoucherMapper.xml` 放 service：namespace 是 `com.hmdp.mapper.VoucherMapper`，跟 Mapper 接口同模块最稳。
- `MybatisConfig` 不在这里，按附录放 web 的 `com.hmdp.config`；service 只保留 entity/mapper/service 和资源。
- `UserServiceImpl`/`IUserService` 的 `HttpSession` 参数在机械搬迁阶段可以先保留，但 service pom 必须临时加 `jakarta.servlet:jakarta.servlet-api`（`provided`）；不想污染依赖就先做 3.8.2。推荐先删。
- `ChatMessageServiceImpl` 现在 import `com.hmdp.exception.ChatException`；`ChatException` 已经在 common，service 不再依赖 `ws`。
- `VoucherOrderServiceImpl` 目前直接注入 `RedissonClient`/`RLock`；framework 已带 redisson，能编译。阶段 3 换成 `ServiceLock` 后再删掉这层直接依赖，别在拆模块时顺手重写秒杀。

**为什么**：service 是业务与持久化层，应该只依赖“基础设施接口”和“公共模型”。它不应该知道 Controller、WebSocket、Servlet，也不应该自己创建 HTTP 会话。

**验证**：

```powershell
mvn -q -pl hm-dianping-service -am clean package
mvn -pl hm-dianping-service dependency:tree
rg -n "com\.hmdp\.(ws|controller)" hm-dianping-service/src/main/java
rg -n "jakarta\.servlet" hm-dianping-service/src/main/java
# 后两条应为空
```

## 3.6 `hm-dianping-web`

**你的文件**：原 `HmDianPingApplication.java`、`controller/`、`config/MvcConfig.java`、`config/MybatisConfig.java`、`config/WebExceptionAdvice.java`、`config/WebsocketConfig.java`、`ws/`、`utils/LoginInterceptor.java`、`utils/RefreshTokenInterceptor.java`、`resources/application.yaml`、`src/test/`。

**现在**：这些都在单模块。

**改成**：

```text
hm-dianping-web/src/main/java/com/hmdp/
├─ HmDianPingApplication.java
├─ controller/
├─ config/          MvcConfig、MybatisConfig、WebExceptionAdvice、WebsocketConfig
├─ interceptor/     LoginInterceptor、RefreshTokenInterceptor
└─ ws/              STOMP/WebSocket 相关（ChatException 已移到 common）

hm-dianping-web/src/main/resources/
└─ application.yaml

hm-dianping-web/src/test/java/com/hmdp/
└─ 现有 4 个测试类
```

```xml
<parent>
    <groupId>com.hmdp</groupId>
    <artifactId>hm-dianping</artifactId>
    <version>0.0.1-SNAPSHOT</version>
</parent>
<artifactId>hm-dianping-web</artifactId>

<dependencies>
    <dependency>
        <groupId>com.hmdp</groupId>
        <artifactId>hm-dianping-common</artifactId>
    </dependency>
    <dependency>
        <groupId>com.hmdp</groupId>
        <artifactId>hm-dianping-service</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-websocket</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    <dependency>
        <groupId>com.baomidou</groupId>
        <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
    </dependency>
    <dependency>
        <groupId>org.aspectj</groupId>
        <artifactId>aspectjweaver</artifactId>
    </dependency>
    <dependency>
        <groupId>cn.hutool</groupId>
        <artifactId>hutool-all</artifactId>
    </dependency>

    <!-- 仅测试用：ShopServiceImplTest/RedisIdWorkerTest 直接使用 framework 类 -->
    <dependency>
        <groupId>com.hmdp</groupId>
        <artifactId>hm-dianping-framework</artifactId>
        <scope>test</scope>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-test</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>

<build>
    <finalName>hm-dianping</finalName>
    <plugins>
        <plugin>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-maven-plugin</artifactId>
            <configuration>
                <mainClass>com.hmdp.HmDianPingApplication</mainClass>
            </configuration>
            <executions>
                <execution>
                    <id>repackage</id>
                    <goals>
                        <goal>repackage</goal>
                    </goals>
                </execution>
            </executions>
        </plugin>
    </plugins>
</build>
```

要点：

- 只有 web 配 `spring-boot-maven-plugin` 的 repackage 和 `mainClass`；其他模块是普通 jar。
- `MybatisConfig` 放 web 的 `com.hmdp.config`，启动类保留 `@MapperScan("com.hmdp.mapper")`；web 直接用 MP 注解，所以 web 必须显式声明 `mybatis-plus-spring-boot3-starter`，不要靠 service 传递。
- `finalName` 让产物固定为 `hm-dianping-web/target/hm-dianping.jar`，部署脚本不用记版本号。
- 启动类仍在 `com.hmdp` 根包，`@SpringBootApplication` 才能扫到四个模块里的 `com.hmdp.*`。
- 拦截器放 web，不放 framework：它们实现 `HandlerInterceptor`，依赖 `jakarta.servlet`；framework 不应该引 Servlet。

**为什么**：web 是唯一可执行模块；它负责 HTTP/WebSocket/配置装配，不写业务实现。把启动类和 `application.yaml` 放这里，`java -jar` 才有意义。

**验证**：

```powershell
mvn -q clean install -DskipTests
java -jar hm-dianping-web/target/hm-dianping.jar

curl http://localhost:8081/shop-type/list
curl http://localhost:8081/shop/1
```

## 3.7 先原样搬：机械迁移

**你的文件**：整个 `src/`。

**现在**：单模块源码。

**改成**：按下面映射搬。机械阶段的原则是“**能不改 import 就不改**”；包名暂时重复没关系，Java classpath 允许同一个包分布在多个 jar，先让编译通过。

| 现在 | 搬到 | 机械阶段包名 | 清理后包名 |
|---|---|---|---|
| `src/main/java/com/hmdp/dto/*` | common | `com.hmdp.dto` | 同左 |
| `utils/UserHolder.java`、`RedisConstants.java`、`SystemConstants.java`、`RegexPatterns.java`、`RegexUtils.java` | common | `com.hmdp.utils` | 同左 |
| `ws/ChatException.java` | common | `com.hmdp.ws`（临时） | `com.hmdp.exception` |
| `utils/CacheClient.java`、`utils/RedisData.java` | framework | `com.hmdp.utils`（临时） | `com.hmdp.redis` |
| `utils/RedisIdWorker.java` | framework | `com.hmdp.utils`（临时） | `com.hmdp.id` |
| `utils/SimpleRedisLock.java`、`utils/ILcok.java` | framework | `com.hmdp.utils`（临时） | `com.hmdp.lock` |
| `config/RedissonConfig.java` | framework | `com.hmdp.config` | 同左 |
| `resources/unLock.lua` | framework resources | `unLock.lua` | 同左 |
| `entity/*`（除 `RedisData.java`） | service | `com.hmdp.entity` | 同左 |
| `mapper/*` | service | `com.hmdp.mapper` | 同左 |
| `service/*`、`service/impl/*` | service | `com.hmdp.service` | 同左 |
| `config/MybatisConfig.java` | web | `com.hmdp.config` | 同左 |
| `resources/mapper/VoucherMapper.xml` | service resources | `mapper/VoucherMapper.xml` | 同左 |
| `resources/seckill.lua` | service resources | `seckill.lua` | 同左 |
| `HmDianPingApplication.java` | web | `com.hmdp` | 同左 |
| `controller/*` | web | `com.hmdp.controller` | 同左 |
| `config/MvcConfig.java`、`WebExceptionAdvice.java`、`WebsocketConfig.java` | web | `com.hmdp.config` | 同左 |
| `ws/*`（除 `ChatException.java`） | web | `com.hmdp.ws` | 同左 |
| `utils/LoginInterceptor.java`、`RefreshTokenInterceptor.java` | web | `com.hmdp.utils`（临时） | `com.hmdp.interceptor` |
| `resources/application.yaml` | web resources | `application.yaml` | 同左 |
| `src/test/java/com/hmdp/**` | web test | 原包名 | 同左 |
| `resources/db/hmdp.sql` | 项目根 `sql/`（不参与构建） | — | — |

删除（先 `rg` 确认无引用）：

- `config/GetHttpSessionConfig.java`：无引用，且是唯一的 `javax.websocket` 点。
- `entity/RedisData.java`：和 `utils/RedisData.java` 重复，没人用。
- `utils/PasswordEncoder.java`：无引用。

机械迁移步骤：

```powershell
git switch -c upgrade/modules

# 1. 建模块目录和 4 个子 pom（内容见 3.3–3.6）
# 2. 整目录搬迁，保留历史
git mv src/main/java/com/hmdp/dto hm-dianping-common/src/main/java/com/hmdp/dto
git mv src/main/java/com/hmdp/entity hm-dianping-service/src/main/java/com/hmdp/entity
# entity 整目录搬完后，删掉 service 里的 entity/RedisData.java
git mv src/main/java/com/hmdp/service hm-dianping-service/src/main/java/com/hmdp/service
git mv src/main/java/com/hmdp/controller hm-dianping-web/src/main/java/com/hmdp/controller

# 3. utils/ws 是混装目录，按 3.7 表逐个文件 git mv；config 按表拆到 web/framework
# 4. 资源文件按表移动；application.yaml 留在 web
# 5. 先编低层模块，再编全量
mvn -q -pl hm-dianping-common,hm-dianping-framework,hm-dianping-service -am clean install -DskipTests
mvn -q clean package -DskipTests
```

机械阶段允许的“临时脏”：

- `com.hmdp.utils` 同时存在于 common/framework/web；`com.hmdp.ws` 同时存在于 common/web。这是为了让 import 不变，**只允许存在于本阶段**。
- 不要建 `module-info.java`；一旦 JPMS 化，split package 会直接报错。
- IDE 如果报“package exists in another module”，先 Maven reimport；只要 `mvn` 能过就继续。

**为什么**：机械搬迁把“文件放错模块”和“代码逻辑改错”分开。这个阶段编译失败，基本只有两种原因：子 pom 少依赖，或资源放错模块；不会牵扯业务。

**验证**：

```powershell
mvn -q clean package -DskipTests
java -jar hm-dianping-web/target/hm-dianping.jar
# 接口回归：/shop-type/list、/shop/1、登录验证码、聊天握手
git diff --stat
```

`git diff --stat` 应该以 rename 和 pom 为主；如果出现大量业务代码修改，说明机械阶段混入了重构，拆回下一个 commit。

## 3.8 再逐个重构

**你的文件**：模块边界上的问题类。

**现在**：机械搬迁后能编译，但还有反向依赖和临时包名。

**改成**：按下面顺序做，每次一个 commit。

### 3.8.1 `ChatException` 上移 common

**你的文件**：`hm-dianping-common/src/main/java/com/hmdp/ws/ChatException.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`、`hm-dianping-web/src/main/java/com/hmdp/ws/ChatWsController.java`。

**现在**：机械搬迁后，`ChatException` 在 common 里，但包名仍是 `com.hmdp.ws`；`ChatMessageServiceImpl` 也在 import 这个 WebSocket 命名空间，语义上还是 service 依赖 Web 包。

**改成**：

```java
// hm-dianping-common/src/main/java/com/hmdp/exception/ChatException.java
package com.hmdp.exception;

public class ChatException extends RuntimeException {
    public ChatException(String message) {
        super(message);
    }
}
```

两个使用处改 import：

```java
import com.hmdp.exception.ChatException;
```

**为什么**：异常是跨层契约，不属于 WebSocket 层。放在 common 后，service 不再依赖 web，`ChatWsController` 仍能捕获它。

**验证**：

```powershell
rg -n "com\.hmdp\.ws" hm-dianping-service/src/main/java
# 无输出
mvn -q -pl hm-dianping-service -am clean package
```

### 3.8.2 去掉 Service 的 `HttpSession`

**你的文件**：`service/IUserService.java`、`service/impl/UserServiceImpl.java`、`controller/UserController.java`。

**现在**：`sendCode(String phone, HttpSession session)`、`login(LoginFormDTO, HttpSession)`；实现里 `session` 没用到（相关行已注释）。

**改成**：

```java
// IUserService.java
Result sendCode(String phone);
Result login(LoginFormDTO loginForm);
```

```java
// UserServiceImpl.java
@Override
public Result sendCode(String phone) { ... }

@Override
public Result login(LoginFormDTO loginForm) { ... }
```

`UserController` 调用时不再传 `session`；如果 Controller 方法上的 `HttpSession` 也没用，一起删掉。

**为什么**：Service 层不应该出现 Servlet API。去掉后，service 模块不需要 `jakarta.servlet-api`，依赖方向才干净。

**验证**：

```powershell
rg -n "jakarta\.servlet|javax\.servlet" hm-dianping-service/src/main/java
# 无输出
mvn -q clean package -DskipTests
# 登录接口回归：/user/code、/user/login
```

### 3.8.3 framework 包重命名

**你的文件**：`utils/CacheClient.java`、`utils/RedisData.java`、`utils/RedisIdWorker.java`、`utils/SimpleRedisLock.java`、`utils/ILcok.java`；使用它们的 `ShopServiceImpl`、`ChatMessageServiceImpl`、`VoucherOrderServiceImpl`、测试类。

**现在**：机械阶段还在 `com.hmdp.utils`，和 common 的工具混在一起。

**改成**：

| 旧包/类 | 新包/类 |
|---|---|
| `com.hmdp.utils.CacheClient` | `com.hmdp.redis.CacheClient` |
| `com.hmdp.utils.RedisData` | `com.hmdp.redis.RedisData` |
| `com.hmdp.utils.RedisIdWorker` | `com.hmdp.id.RedisIdWorker` |
| `com.hmdp.utils.SimpleRedisLock` | `com.hmdp.lock.SimpleRedisLock` |
| `com.hmdp.utils.ILcok` | `com.hmdp.lock.ILock`（顺手修拼写） |
| `com.hmdp.config.RedissonConfig`（机械阶段若暂留） | `com.hmdp.config.RedissonConfig` |

更新 import；`VoucherOrderServiceImpl` 里 `SimpleRedisLock` 只出现在注释代码中，import 可以直接删。

**为什么**：让 common 的 `utils` 只剩纯工具，framework 的基础设施有明确命名空间；以后在 IDE 里看包名就知道能不能依赖。

**验证**：

```powershell
mvn -q clean package -DskipTests
rg -n "com\.hmdp\.utils\.(CacheClient|RedisData|RedisIdWorker|SimpleRedisLock|ILcok)" .
# 无输出
```

### 3.8.4 `RedisData` 去重

**你的文件**：`entity/RedisData.java`、`utils/RedisData.java`、`utils/CacheClient.java`。

**现在**：两个 `RedisData`，`CacheClient` 用 `utils` 那份，`entity` 那份没人引用。

**改成**：删除 `entity/RedisData.java`；保留 `com.hmdp.redis.RedisData`；`CacheClient` 与它同包，不需要额外 import，只改包声明。

**为什么**：重复类会让“到底用哪个”变成隐式约定；放在 framework 后，`CacheClient` 不再依赖 service 的 `entity` 包。

**验证**：

```powershell
rg -n "class RedisData" .
# 只剩 framework 一份
mvn -q clean package -DskipTests
```

### 3.8.5 拦截器归位 web

**你的文件**：`utils/LoginInterceptor.java`、`utils/RefreshTokenInterceptor.java`、`config/MvcConfig.java`。

**现在**：机械阶段临时在 `com.hmdp.utils`。

**改成**：移到 `com.hmdp.interceptor`；`MvcConfig` 的 import 改成新包。

**为什么**：它们实现 `HandlerInterceptor`、依赖 `jakarta.servlet`，属于 Web 层；放 framework 会逼 framework 依赖 Servlet，放 common 更不可能。

**验证**：

```powershell
mvn -q clean package -DskipTests
# 登录拦截、401、token 刷新回归
```

### 3.8.6 `MybatisConfig` 留在 web

**你的文件**：`hm-dianping-web/src/main/java/com/hmdp/config/MybatisConfig.java`、`hm-dianping-web/src/main/java/com/hmdp/HmDianPingApplication.java`、`hm-dianping-web/pom.xml`。

**现在**：按 3.7，`MybatisConfig` 已在 `hm-dianping-web` 的 `com.hmdp.config`，启动类保留 `@MapperScan("com.hmdp.mapper")`；web pom 已加 MP starter。

**改成**：保持现状，不要为了“层次纯净”再把分页插件和 Mapper 扫描拆到 service。配置类仍是：

```java
package com.hmdp.config;

import com.baomidou.mybatisplus.annotation.DbType;
import com.baomidou.mybatisplus.extension.plugins.MybatisPlusInterceptor;
import com.baomidou.mybatisplus.extension.plugins.inner.PaginationInnerInterceptor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MybatisConfig {

    @Bean
    public MybatisPlusInterceptor mybatisPlusInterceptor() {
        MybatisPlusInterceptor interceptor = new MybatisPlusInterceptor();
        interceptor.addInnerInterceptor(new PaginationInnerInterceptor(DbType.MYSQL));
        return interceptor;
    }
}
```

启动类保持：

```java
@SpringBootApplication
@MapperScan("com.hmdp.mapper")
@EnableAspectJAutoProxy(exposeProxy = true)
public class HmDianPingApplication { ... }
```

**为什么**：这是应用装配配置，放 web 与附录、现有启动类一致；`@MapperScan` 扫的是 service 里的 `com.hmdp.mapper`，跨模块扫描没问题。代价是 web 要显式声明 MP starter；这比让 web 通过 service 的传递依赖“碰巧能编译”更诚实。

**验证**：

```powershell
mvn -q clean package -DskipTests
rg -n "mybatis-plus-spring-boot3-starter|MapperScan" hm-dianping-web/pom.xml hm-dianping-web/src/main/java
# 应有 MP starter 和 @MapperScan；启动后分页查询正常
```

### 3.8.7 删除死代码

**你的文件**：`config/GetHttpSessionConfig.java`、`utils/PasswordEncoder.java`。

**现在**：两个类都没有引用。

**改成**：删除。删除前先确认：

```powershell
rg -n "GetHttpSessionConfig|PasswordEncoder" src hm-dianping-*/src
```

**为什么**：少一个 `javax.websocket` 迁移点，少一个误导后来人的“密码工具”。

**验证**：

```powershell
mvn -q clean package -DskipTests
rg -n "GetHttpSessionConfig|PasswordEncoder" .
```

## 3.9 迁移检查清单

**结构**

- [ ] 根 `pom.xml` 是 `packaging=pom`，4 个 `<module>`。
- [ ] 4 个子 pom 的 `<parent>` 都指向 `com.hmdp:hm-dianping:0.0.1-SNAPSHOT`。
- [ ] 根目录不再有业务的 `src/main/java`（资源按 3.7 表归位）。
- [ ] 只有 `hm-dianping-web` 配 `spring-boot-maven-plugin` 和 `mainClass`。
- [ ] 启动类仍在 `com.hmdp` 根包。

**依赖**

- [ ] `hm-dianping-common` 没有 Spring Web/MyBatis/Redis/Servlet。
- [ ] `hm-dianping-framework` 没有 `spring-boot-starter-web`/Servlet。
- [ ] `hm-dianping-service` 没有 Controller/WebSocket/Servlet。
- [ ] `hm-dianping-web` 依赖 common + service；测试可用 framework；web 显式声明 MP starter。
- [ ] MyBatis-Plus 只有 `mybatis-plus-spring-boot3-starter:3.5.7` 一份。
- [ ] Redisson 只有 `redisson:3.52.0` 一份，没有 starter 混用。

**代码方向**

- [ ] `ChatException` 在 common 的 `com.hmdp.exception`。
- [ ] Service 层没有 `HttpSession`。
- [ ] `RedisData` 只有 framework 一份。
- [ ] 拦截器在 web 的 `com.hmdp.interceptor`。
- [ ] `MybatisConfig`/`@MapperScan` 在 web（或 service 显式声明 MP 依赖）。
- [ ] 死代码已删：`GetHttpSessionConfig`、`PasswordEncoder`、`entity/RedisData`。

**资源**

- [ ] `application.yaml` 在 web。
- [ ] `VoucherMapper.xml`、`seckill.lua` 在 service。
- [ ] `unLock.lua` 在 framework。
- [ ] `db/hmdp.sql` 在项目根 `sql/`，不参与打包。
- [ ] 资源路径大小写和代码里的 `ClassPathResource` 一致（Windows 不敏感，Linux 敏感）。

**运行与测试**

- [ ] `mvn -q clean package -DskipTests` 通过。
- [ ] `java -jar hm-dianping-web/target/hm-dianping.jar` 启动。
- [ ] `/shop-type/list`、`/shop/1`、登录验证码、聊天握手回归通过。
- [ ] 测试已迁到 web；`@SpringBootTest` 能找到启动类。
- [ ] 有 MySQL/Redis 时 `mvn test` 通过；没有中间件时明确记录“只验证编译/启动”，不要假装测试通过。

**Git**

- [ ] 用 `git mv` 保留历史。
- [ ] 机械搬迁一个 commit，重构一个或多个 commit。
- [ ] 全通过后打 tag：`git tag modules-ok`。

## 3.10 常见坑

| 现象 | 原因 | 处理 |
|---|---|---|
| service 编译报 `ChatException` 找不到 | 移动到 common 后包名/import 没改，或放错模块 | 机械阶段放 common 临时包，3.8.1 再改 `com.hmdp.exception` |
| `Unable to find main class` | repackage 配在 common/service/framework | 只在 web 配 `spring-boot-maven-plugin`，并写 `mainClass` |
| `ClassPathResource` 找不到 `seckill.lua` | Lua 留在 web resources | 移到 service resources；`unLock.lua` 移到 framework |
| Mapper XML 找不到 | XML 留在 web，或路径不在 `classpath*:/mapper/**` | 放 service 的 `resources/mapper/`，namespace 对齐接口 |
| `No qualifying bean of type StringRedisTemplate` | 模块直接用 Redis，但没声明 starter | 哪个模块用就在哪个模块加 `spring-boot-starter-data-redis` |
| 启动类扫不到 Service | 类被移到 `com.hmdp` 之外，或启动类不在根包 | 保持包根 `com.hmdp`；启动类放 `com.hmdp` |
| `mvn -pl hm-dianping-web spring-boot:run` 找不到兄弟模块 | 兄弟模块没 install 到本地仓库 | 先 `mvn -q clean install -DskipTests`，或直接 `java -jar` |
| IDE 报 split package / duplicate class | `com.hmdp.utils`、`com.hmdp.ws` 还在多个模块 | 这是机械阶段临时状态；按 3.8 清理，不要长期保留 |
| Redis 又连到 localhost | web 的 `application.yaml` 还是 `spring.redis` | 改 `spring.data.redis`，见 2.8 |
| 测试启动失败 | 测试还在根 `src/test`，或 web 没加 test 依赖 | 测试迁到 web；加 `spring-boot-starter-test`，需要时加 framework test 依赖 |

最后再跑一次全量：

```powershell
mvn -q clean package -DskipTests
mvn dependency:tree -Dincludes=com.baomidou:*,org.redisson:*
java -jar hm-dianping-web/target/hm-dianping.jar
```

通过后进入第 4 章，开始动 framework 里的 Redis/锁/ID，不再动模块结构。

---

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

### 4.0.1 本章文件落位表（先看再动手）

| 文件 | 模块 | 包 / 完整路径 |
|---|---|---|
| `Result` | common | `com.hmdp.dto` → `hm-dianping-common/src/main/java/com/hmdp/dto/Result.java` |
| `BaseCode` | common | `com.hmdp.enums` → `hm-dianping-common/src/main/java/com/hmdp/enums/BaseCode.java` |
| `ChatMessageStatus` | common | `com.hmdp.enums` → `hm-dianping-common/src/main/java/com/hmdp/enums/ChatMessageStatus.java` |
| `BaseException`、`HmdpFrameException`、`ArgumentException`、`ArgumentError` | common | `com.hmdp.exception` → `hm-dianping-common/src/main/java/com/hmdp/exception/` |
| `ChatException`（已存在，别新建） | common | `com.hmdp.exception` → `hm-dianping-common/src/main/java/com/hmdp/exception/ChatException.java` |
| `WebExceptionAdvice` | web | `com.hmdp.config` → `hm-dianping-web/src/main/java/com/hmdp/config/WebExceptionAdvice.java` |
| `RedisKeyManage`、`CacheTtl` | common | `com.hmdp.constant` → `hm-dianping-common/src/main/java/com/hmdp/constant/` |
| `RedisKeyBuild`、`RedisCache` | framework | `com.hmdp.redis` → `hm-dianping-framework/src/main/java/com/hmdp/redis/` |
| `LockType`、`ServiceLocker`、`RedissonReentrantLocker`、`ServiceLockTool`、`@ServiceLock` | framework | `com.hmdp.lock` → `hm-dianping-framework/src/main/java/com/hmdp/lock/` |
| `RedissonConfig`（已存在） | framework | `com.hmdp.config` → `hm-dianping-framework/src/main/java/com/hmdp/config/RedissonConfig.java` |
| `BloomFilterProperties`、`BloomFilterConfig` | framework | `com.hmdp.config` → `hm-dianping-framework/src/main/java/com/hmdp/config/` |
| `BloomFilterHandler`、`BloomFilterHandlerFactory` | framework | `com.hmdp.bloom` → `hm-dianping-framework/src/main/java/com/hmdp/bloom/` |
| `BloomFilterDataInit` | framework | `com.hmdp.init` → `hm-dianping-framework/src/main/java/com/hmdp/init/` |
| `SnowflakeIdGenerator`、`IdGeneratorConfig` | framework | `com.hmdp.id` / `com.hmdp.config` → `hm-dianping-framework/src/main/java/com/hmdp/` |
| `DelayQueueConfig`、延迟队列封装 | framework | `com.hmdp.config` / `com.hmdp.delay` → `hm-dianping-framework/src/main/java/com/hmdp/` |

本章后面写 `src/main/java/...` 时，先按这张表判断模块；`service/entity/mapper` 在 service，`controller/config/ws` 在 web。

> 注意：`config` 包在 framework 和 web 各有一份，按类名区分——`RedissonConfig`、`BloomFilter*`、`IdGeneratorConfig`、`DelayQueueConfig` 在 framework；`MvcConfig`、`MybatisConfig`、`WebsocketConfig`、`WebExceptionAdvice` 在 web。

---

## 4.1 公共层：Result、异常、枚举、常量

### 4.1.1 `Result` 泛型化，但不改前端契约

**你的文件**：`hm-dianping-common/src/main/java/com/hmdp/dto/Result.java`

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

import com.hmdp.enums.BaseCode;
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

**保留 `com.hmdp.dto.Result` 这个包名**，只改泛型和静态方法。当前项目已经拆完模块，`common` 模块就是它的最终位置，**不要再 rename 到 `com.hmdp.common.result`**；包名和模块名解耦，统一用 `com.hmdp.*`。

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

- `hm-dianping-web/src/main/java/com/hmdp/config/WebExceptionAdvice.java`
- `ChatException` 已经在 `hm-dianping-common/src/main/java/com/hmdp/exception/ChatException.java`，**不要新建，也不要再放回 `ws`**
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/*.java` 里的 `return Result.fail("...")`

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
package com.hmdp.exception;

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
package com.hmdp.exception;

import com.hmdp.enums.BaseCode;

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
package com.hmdp.exception;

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
package com.hmdp.exception;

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

import com.hmdp.enums.BaseCode;
import com.hmdp.exception.ArgumentException;
import com.hmdp.exception.ArgumentError;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.dto.Result;
import com.hmdp.exception.ChatException;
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

- `hm-dianping-service/src/main/java/com/hmdp/entity/VoucherOrder.java`（status 1~6 只有注释）
- `hm-dianping-service/src/main/java/com/hmdp/entity/ChatMessage.java`（status 0/1）
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（“库存不足/不能重复下单”散落）
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`（`setStatus(0)` 魔法值）

**现在**：状态是 `Integer`，业务错误是字符串，靠注释沟通。

**改成**：只建三个枚举，别把 plus 的 `BaseCode` 全量搬。

```java
package com.hmdp.enums;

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
package com.hmdp.enums;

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

**你的文件**：`hm-dianping-common/src/main/java/com/hmdp/utils/RedisConstants.java`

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
package com.hmdp.constant;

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
package com.hmdp.constant;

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

**4.2.1 先新建这些文件**：

| 文件 | 模块 | 说明 |
|---|---|---|
| `hm-dianping-framework/src/main/java/com/hmdp/redis/RedisKeyBuild.java` | framework | key 模板 + 参数 + 环境前缀 |
| `hm-dianping-framework/src/main/java/com/hmdp/redis/RedisCache.java` | framework | 缓存接口，先只定义用得到的方法 |
| `hm-dianping-framework/src/main/java/com/hmdp/redis/RedisCacheImpl.java` | framework | 基于 `StringRedisTemplate` + Hutool 的实现 |
| `hm-dianping-framework/src/main/java/com/hmdp/config/RedisConfig.java` | framework | 注册 `RedisCache` bean |
| `hm-dianping-web/src/main/java/com/hmdp/config/RedisPrefixInitializer.java` | web | 启动时读取 `hmdp.redis.prefix` |

**4.2.1 要改的现有文件**：

- `hm-dianping-web/src/main/java/com/hmdp/HmDianPingApplication.java`：`main()` 里 `app.addInitializers(new RedisPrefixInitializer())`
- `hm-dianping-web/src/main/resources/application.yaml`：加 `hmdp.redis.prefix: hmdp`

> 下面“你的文件”列的是**迁移完成后**要改的调用方；4.2.1 先别动它们，等 `RedisCache` 能跑通再迁。

**你的文件**：`hm-dianping-framework/src/main/java/com/hmdp/utils/CacheClient.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`、`UserServiceImpl.java`、`BlogServiceImpl.java`、`FollowServiceImpl.java`、`VoucherServiceImpl.java`、`ShopTypeServiceImpl.java`、`hm-dianping-web/src/main/java/com/hmdp/utils/RefreshTokenInterceptor.java`、`hm-dianping-web/src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`

**现在**：每个 Service/拦截器自己注入 `StringRedisTemplate`，自己拼 key、自己 `JSONUtil.toJsonStr`。登录 token 的 key 在 `UserServiceImpl` 写、在 `RefreshTokenInterceptor` 和 `AuthHandshakeInterceptor` 读，改前缀时三处必须同步。

**改成**：新增 `com.hmdp.redis` 包，业务只依赖 `RedisCache`。

#### 1）`RedisKeyBuild`

```java
package com.hmdp.redis;

import cn.hutool.core.util.StrUtil;
import com.hmdp.constant.RedisKeyManage;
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

import com.hmdp.redis.RedisKeyBuild;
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
package com.hmdp.redis;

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
package com.hmdp.redis;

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

import com.hmdp.redis.RedisCache;
import com.hmdp.redis.RedisCacheImpl;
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

**你的文件**：`hm-dianping-framework/src/main/java/com/hmdp/config/RedissonConfig.java`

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

- `hm-dianping-framework/src/main/java/com/hmdp/utils/SimpleRedisLock.java`
- `hm-dianping-framework/src/main/java/com/hmdp/utils/ILcok.java`（拼写是 `ILcok`，不是 `ILock`）
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（220 行、377 行裸 `RLock`）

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
package com.hmdp.lock;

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
package com.hmdp.lock;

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
package com.hmdp.lock;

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
package com.hmdp.lock;

import com.hmdp.enums.BaseCode;
import com.hmdp.exception.HmdpFrameException;
import com.hmdp.redis.RedisKeyBuild;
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
package com.hmdp.lock;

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
package com.hmdp.constant;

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

**你的文件**：`hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/FollowServiceImpl.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/BlogServiceImpl.java`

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

**你的文件**：`hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`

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
package com.hmdp.bloom;

import com.hmdp.redis.RedisKeyBuild;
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
import com.hmdp.bloom.BloomFilterHandler;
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

**你的文件**：`hm-dianping-framework/src/main/java/com/hmdp/utils/RedisIdWorker.java`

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

**你的文件**：`hm-dianping-framework/src/main/java/com/hmdp/utils/RedisIdWorker.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`

**现在**：

```java
long orderId = redisIdWorker.nextId("order");
...
.setId(redisIdWorker.nextId("chat"))
```

**改成**：

```java
package com.hmdp.config;

import com.hmdp.id.SnowflakeIdGenerator;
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

---

# 5. 用户/登录 + 商铺缓存

> **本项目实际环境已启用 2 库 4 表分片（hmdp_0 / hmdp_1）。**
> 如果按分片版推进，5.1.1 的建表 SQL 已由分片库完成，不要重复在 hmdp 单库执行；实体、登录、注册逻辑仍按本章改，但查询必须带分片键。
> 分片配置、依赖版本、迁移范围和坑，见 [sharding-implementation-notes.md](./sharding-implementation-notes.md)。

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

- `hm-dianping-service/src/main/java/com/hmdp/entity/User.java`
- `hm-dianping-service/src/main/java/com/hmdp/entity/UserInfo.java`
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

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（第 95 行）
- `hm-dianping-service/src/main/java/com/hmdp/service/IUserService.java`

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

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（第 192~200 行 `createNewUser`）
- `hm-dianping-framework/src/main/java/com/hmdp/utils/RedisIdWorker.java`（如果还在用）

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

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（第 47、113、141~148 行）
- `hm-dianping-web/src/main/java/com/hmdp/controller/UserController.java`（第 64~68 行）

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

- `hm-dianping-web/src/main/java/com/hmdp/controller/UserController.java`（第 77~89 行）
- `hm-dianping-service/src/main/java/com/hmdp/service/IUserInfoService.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/UserInfoServiceImpl.java`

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

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`（第 46~61 行）
- `hm-dianping-framework/src/main/java/com/hmdp/utils/CacheClient.java`
- `hm-dianping-common/src/main/java/com/hmdp/utils/RedisConstants.java`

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

- `hm-dianping-framework/src/main/java/com/hmdp/utils/CacheClient.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`
- 新增 `hm-dianping-framework/src/main/java/com/hmdp/config/BloomFilterConfig.java`（或第 4 章的 `BloomFilterHandlerFactory`）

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

- `hm-dianping-framework/src/main/java/com/hmdp/utils/CacheClient.java`（第 127~174 行）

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

- `hm-dianping-framework/src/main/java/com/hmdp/utils/CacheClient.java`（第 81~124 行）
- `hm-dianping-framework/src/main/java/com/hmdp/utils/RedisData.java`（**注意：`entity/RedisData.java` 是没人用的重复类，删掉它**）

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

- `hm-dianping-common/src/main/java/com/hmdp/utils/RedisConstants.java`
- `hm-dianping-framework/src/main/java/com/hmdp/utils/CacheClient.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`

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

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`（第 67~80 行）
- `hm-dianping-common/src/main/java/com/hmdp/utils/RedisConstants.java`
- `hm-dianping-web/src/main/java/com/hmdp/controller/ShopController.java`（第 49~55 行）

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

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ShopServiceImpl.java`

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

---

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
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java` | 发券、写秒杀库存到 Redis | 中 |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` | Lua 扣减 + Redis Stream 生产/消费 + 落库 | **高** |
| `src/main/resources/seckill.lua` | 扣库存、一人一单、XADD | **高** |
| `hm-dianping-web/src/main/java/com/hmdp/controller/VoucherController.java` | 发券、券列表 | 低 |
| `hm-dianping-web/src/main/java/com/hmdp/controller/VoucherOrderController.java` | 只有一个秒杀接口 | 中 |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/SeckillVoucherServiceImpl.java` | 空壳 `ServiceImpl` | 低 |
| `hm-dianping-service/src/main/java/com/hmdp/entity/SeckillVoucher.java` | 主键是 `voucher_id`，没有 `init_stock` | 中 |
| `hm-dianping-service/src/main/java/com/hmdp/entity/VoucherOrder.java` | 没有 `reconciliation_status` | 中 |
| `hm-dianping-framework/src/main/java/com/hmdp/utils/RedisIdWorker.java` | 基于 Redis 自增的订单 ID | 低（可换雪花） |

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

> **你的文件**：`hm-dianping-service/src/main/java/com/hmdp/entity/SeckillVoucher.java`、`VoucherOrder.java`、`mapper/SeckillVoucherMapper.java`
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

> **你的文件**：`hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`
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

> **你的文件**：`hm-dianping-web/src/main/java/com/hmdp/controller/VoucherOrderController.java`、新增 `service/SeckillAccessTokenService`、新增 `service/SeckillRateLimitService`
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

> **你的文件**：`src/main/resources/seckill.lua`、`hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`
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
| `hm-dianping-service/src/main/java/com/hmdp/lua/SeckillVoucherOperate.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/lua/SeckillVoucherDomain.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` | 重写：删 Stream，改 Kafka 生产；`createVoucherOrder` 改消息入参 + 抛异常 + 路由/流水 |
| `hm-dianping-service/src/main/java/com/hmdp/service/IVoucherOrderService.java` | 删 `createVoucherOrder(VoucherOrder)`/`handleVoucherOrder`，加 `createVoucherOrder(SeckillVoucherMessage)`、查询、取消 |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java` | `addSeckillVoucher` 改 afterCommit + TTL；`addVoucher` 走统一入口 |
| `hm-dianping-service/src/main/java/com/hmdp/service/ISeckillVoucherService.java` | 加 `loadVoucherStock`、`queryByVoucherId`、`rollbackStock` |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/SeckillVoucherServiceImpl.java` | 实现上面三个方法 |
| `hm-dianping-service/src/main/java/com/hmdp/mapper/SeckillVoucherMapper.java` | 加 `@Update("UPDATE ... SET stock = stock + 1 WHERE voucher_id = #{voucherId} AND stock < init_stock")` |
| `hm-dianping-web/src/main/java/com/hmdp/controller/VoucherOrderController.java` | 加令牌、限流、查询、取消 |
| `hm-dianping-web/src/main/java/com/hmdp/controller/VoucherController.java` | `addVoucher` 走 Service，不直接 `save` |
| `hm-dianping-service/src/main/java/com/hmdp/mq/SeckillVoucherProducer.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/mq/SeckillVoucherConsumer.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/mq/message/SeckillVoucherMessage.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/service/SeckillRollbackService.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderRouterServiceImpl.java` | 新增（按 orderId 查路由） |
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherReconcileLogServiceImpl.java` | 新增（写/查对账流水） |
| `hm-dianping-service/src/main/java/com/hmdp/entity/VoucherOrderRouter.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/entity/VoucherReconcileLog.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/entity/RollbackFailureLog.java` + `service/RollbackFailureLogService.java` | 新增（补偿失败落库） |
| `hm-dianping-common/src/main/java/com/hmdp/enums/{LogType,BusinessType,OrderStatus,ReconciliationStatus}.java` | 新增 |
| `hm-dianping-service/src/main/java/com/hmdp/task/ReconciliationTask.java` | 新增 |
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

---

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
| `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` | `@PostConstruct` 启动 `VoucherOrderHandler`，`XREADGROUP`/`XACK`/`handlerPendingList` | 删除消费线程；生产改发 Kafka；新增 `createVoucherOrderV2` |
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

---

# 8. 订阅 / 延迟 / 对账 / 聊天

> 前置：第 4 章（Redis、Redisson、雪花 ID）、第 6 章（券、秒杀、订单）、第 7 章（Kafka）已经完成。
>
> 本章仍然遵守三条硬约束：包名保持 `com.hmdp`；只写后端；不把 `hmdp-plus` 的模块和代码整块复制过来。
>
> 路径约定：下面写 `hm-dianping-service/...`、`hm-dianping-web/...` 时，指的是第 3 章拆出来的模块；如果你还在阶段 1 的单模块，把同样的包放进 `src/main/java/com/hmdp/` 即可。

## 8.0 本章新增文件、表和实施顺序

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/entity/SeckillVoucher.java`、`VoucherOrder.java`、`UserInfo.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`、`VoucherOrderServiceImpl.java`
- `hm-dianping-web/src/main/java/com/hmdp/controller/VoucherController.java`、`VoucherOrderController.java`
- `src/main/resources/seckill.lua`
- 新增：`com.hmdp.enums.SubscribeStatus`、`LogType`、`BusinessType`、`ReconciliationStatus`
- 新增：`VoucherOrderRouter`、`VoucherReconcileLog`、`RollbackFailureLog` 三套 entity/mapper/service
- 新增：`com.hmdp.delay` 下的延迟队列封装
- 新增：`com.hmdp.service.delay.ConsumerDelayedVoucherReminder`、`DelayedVoucherReminderMessage`
- 新增：`com.hmdp.service.reconcile.ReconciliationTaskService` 及其实现和定时任务
- 聊天：`ChatController`、`ChatWsController`、`ws/*`、`config/WebsocketConfig.java`

**现在**

- 只有 `tb_voucher`、`tb_seckill_voucher`、`tb_voucher_order`，没有订阅、延迟提醒、Top 买家、订单路由、对账日志。
- 秒杀链路的 Redis 只有 `seckill:stock:` 和 `seckill:order:`，`seckill.lua` 只做库存、去重、XADD。
- `UserInfo.level` 是 `Boolean`，语义上只能表示“是不是会员”，不能表示 0~9 级。
- 聊天已经是 STOMP，但整块代码还在单模块里，`javax.annotation`、`javax.websocket` 需要 Jakarta 化；`ChatMessageServiceImpl` 直接 import 了 `com.hmdp.exception.ChatException`，拆模块后会形成 service → web 的反向依赖。

**改成**

按下面的顺序做，每做完一组先编译：

1. 枚举和三张表（8.4.1）：`VoucherOrderRouter`、`VoucherReconcileLog`、`RollbackFailureLog`，以及 `tb_voucher_order.reconciliation_status`。
2. Lua 与订单路由（8.4.2、8.4.3）：先让秒杀写 trace log、订单写 router，再谈对账。
3. 对账任务（8.4.4）：先手动执行，再加 `@Scheduled`。
4. 订阅与自动发券（8.1）：依赖 2、3 的 trace log 和路由。
5. 等级与 Top 买家（8.3）：依赖订单成功后的统计。
6. 延迟队列（8.2）：最后接入，因为它只影响提醒，不影响下单主链路。
7. 聊天适配（8.5）：放在所有后端改造之后，单独验证。

**为什么**

- 对账的三张表是后面所有能力的“事实来源”：订阅自动发券、取消回流、Top 买家统计都要能追溯。
- 先把“扣减 → 消息 → 落库 → 对账”闭环跑通，再加订阅和提醒，否则出了问题分不清是秒杀还是提醒。
- 聊天是现成功能，最后动它，回归范围最小。

**参考 plus**

- `hmdp-common/src/main/java/org/javaup/enums/SubscribeStatus.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherOrderRouter.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherReconcileLog.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/RollbackFailureLog.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/ReconciliationTaskServiceImpl.java`

**验证**

```bash
mvn -q -DskipTests compile
```

数据库迁移后：

```sql
desc tb_voucher_order;
desc tb_voucher_reconcile_log;
desc tb_voucher_order_router;
desc tb_rollback_failure_log;
show columns from tb_seckill_voucher like '%level%';
```

## 8.1 订阅与到券提醒

### 8.1.1 订阅的三套 Redis 结构与状态

**你的文件**

- `hm-dianping-common/src/main/java/com/hmdp/utils/RedisConstants.java`（或新建 `com.hmdp.constant.SeckillRedisKeys`）
- 新增 `com.hmdp.enums.SubscribeStatus`
- `hm-dianping-service/src/main/java/com/hmdp/entity/SeckillVoucher.java`
- `src/main/resources/seckill.lua`

**现在**

- 秒杀只认两个 key：`seckill:stock:{voucherId}` 和 `seckill:order:{voucherId}`。
- 没有“用户想买但没抢到，等回流”的概念；库存增加或取消订单后，库存不会自动分配给等待的人。
- `seckill:order:` 这个 key 名和 plus 的 `seckill:user:` 不一致，升级时必须二选一，不能两套并存。

**改成**

统一使用下面 4 组 key。`{voucherId}` 保留大括号，确保 Redis Cluster 下同一张券的 key 在同一个槽位，Lua 才能一次操作多个 key。

> 下面的 key 都是相对名；如果第 4 章的 `RedisKeyBuild` 加了环境前缀（例如 `hmdp-`），实际 key 前面会多一段，`redis-cli` 和 Lua 都要用最终 key。不要一半按相对名、一半按带前缀名排查。

| key | 类型 | member / field | value / score | TTL | 用途 |
|---|---|---|---|---|---|
| `seckill:subscribe:user:{voucherId}` | SET | `userId` | 无 | 到券结束 | 订阅用户集合，负责幂等 |
| `seckill:subscribe:zset:{voucherId}` | ZSET | `userId` | 订阅时间戳（毫秒） | 到券结束 | 先到先得队列 |
| `seckill:subscribe:status:{voucherId}` | HASH | `userId` | `0/1/2` | 到券结束 + 1 天 | 前端查询订阅状态 |
| `seckill:user:{voucherId}` | SET | `userId` | 无 | 到券结束 + 1 天 | 已购集合，Lua 用它做一人一单 |

状态枚举：

```java
public enum SubscribeStatus {
    UNSUBSCRIBED(0, "已取消订阅或未订阅"),
    SUBSCRIBED(1, "已订阅，在等待队列中"),
    SUCCESS(2, "自动发券成功，已创建订单");
    // code / msg / getRc / getMsg 省略
}
```

关键约定：

- `SUCCESS` 只能由“订单创建成功”或“已购集合命中”写入，任何取消订阅都不能把 `SUCCESS` 降级成 `SUBSCRIBED`。
- `SECKILL_USER_TAG_KEY` 从 `seckill:order:` 改名为 `seckill:user:` 后，Lua、取消、对账、测试脚本必须同步改。上线窗口先保留旧 key 以支持回滚；新版本稳定后再定向清理旧 `seckill:order:*`，避免两套已购集合长期并存。
- 库存 key 也从 `seckill:stock:{voucherId}` 统一带 HashTag；当前项目 `seckill.lua` 是自己拼 key，升级后改成由 Java 传 `KEYS`，不要再在 Lua 里拼。
- `seckill:user:{voucherId}` 和 trace log 的 TTL 要在 `loadVoucherStock`/Lua 里显式设置。plus 只给 trace 设了 TTL，已购集合可能长期残留；升级时不要照抄这一点。
- TTL 取“当前时间到 `endTime` 的秒数”，最小 1 秒；状态 Hash 建议多留 1 天，方便结束后还能查到“自动发券成功”。
- trace log 的 TTL 另算，见 8.4.2，通常也是“到结束 + 1 天”。

**为什么**

- SET 做幂等：重复点订阅不会产生第二条队列记录。
- ZSET 用订阅时间做 score，库存回流时能按“谁先订阅”顺序发券，而不是随机抢。
- HASH 做状态查询，避免每次都去判断“已购集合 + 订阅集合”两个 key。
- 大括号 HashTag 是 Redis Cluster 下 Lua 多 key 的前提，不是装饰。

**参考 plus**

- `hmdp-redis-tool-framework/hmdp-redis-framework/src/main/java/org/javaup/core/RedisKeyManage.java` 第 62~74 行。
- `hmdp-common/src/main/java/org/javaup/enums/SubscribeStatus.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 252~418 行。

**验证**

```bash
redis-cli SISMEMBER "seckill:subscribe:user:{1}" 1001
redis-cli ZSCORE "seckill:subscribe:zset:{1}" 1001
redis-cli HGETALL "seckill:subscribe:status:{1}"
redis-cli TTL "seckill:subscribe:zset:{1}"
```

### 8.1.2 订阅、取消订阅、状态查询接口

**你的文件**

- `hm-dianping-web/src/main/java/com/hmdp/controller/VoucherController.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/IVoucherService.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`
- 新增 DTO：`VoucherSubscribeDto`、`VoucherSubscribeBatchDto`、`GetSubscribeStatusVo`

**现在**

- `VoucherController` 只有 `queryVoucherOfShop` 和 `addSeckillVoucher`。
- 没有订阅接口，也没有“这张券我有没有订阅/有没有买到”的查询。

**改成**

新增 4 个接口，保持 `/voucher` 前缀：

| 方法 | 路径 | 请求体 | 返回 |
|---|---|---|---|
| POST | `/voucher/subscribe` | `{"voucherId":1}` | `Result<Void>` |
| POST | `/voucher/unsubscribe` | `{"voucherId":1}` | `Result<Void>` |
| POST | `/voucher/get/subscribe/status` | `{"voucherId":1}` | `Result<Integer>` |
| POST | `/voucher/get/subscribe/status/batch` | `{"voucherIdList":[1,2]}` | `Result<List<GetSubscribeStatusVo>>` |

`subscribe` 的核心逻辑：

```java
Long userId = UserHolder.getUser().getId();
String uid = String.valueOf(userId);

// key 统一定义，避免 Lua/Java 各拼一套
RedisKeyBuild purchasedKey = create(SECKILL_USER_TAG_KEY, voucherId);
RedisKeyBuild subscribeUserKey = create(SECKILL_SUBSCRIBE_USER_TAG_KEY, voucherId);
RedisKeyBuild subscribeZsetKey = create(SECKILL_SUBSCRIBE_ZSET_TAG_KEY, voucherId);
RedisKeyBuild statusKey = create(SECKILL_SUBSCRIBE_STATUS_TAG_KEY, voucherId);

// 1. 券必须存在，且未结束
SeckillVoucherFullModel v = seckillVoucherService.queryByVoucherId(voucherId);
if (v == null || v.getEndTime() == null || v.getEndTime().isBefore(LocalDateTime.now())) {
    throw new HmdpFrameException("优惠券不存在或已结束");
}

// 2. TTL 到券结束，最小 1 秒；状态多留 1 天，方便结束后查询
long ttl = Math.max(Duration.between(LocalDateTime.now(), v.getEndTime()).getSeconds(), 1);
long statusTtl = ttl + Duration.ofDays(1).getSeconds();

// 3. 已购直接标 SUCCESS，不再入队
if (Boolean.TRUE.equals(redisCache.isMemberForSet(purchasedKey, uid))) {
    redisCache.putHash(statusKey, uid, SubscribeStatus.SUCCESS.getCode(), statusTtl, TimeUnit.SECONDS);
    return;
}

// 4. SET 负责幂等；只有第一次加入才写 ZSET 的 score
Long added = redisCache.addForSet(subscribeUserKey, uid);
redisCache.expire(subscribeUserKey, ttl, TimeUnit.SECONDS);
if (added != null && added > 0) {
    redisCache.addForSortedSet(subscribeZsetKey, uid, (double) System.currentTimeMillis(), ttl, TimeUnit.SECONDS);
} else {
    redisCache.expire(subscribeZsetKey, ttl, TimeUnit.SECONDS);
}

// 5. 不允许 SUCCESS 降级
Integer prev = redisCache.getForHash(statusKey, uid, Integer.class);
if (!SubscribeStatus.SUCCESS.getCode().equals(prev)) {
    redisCache.putHash(statusKey, uid, SubscribeStatus.SUBSCRIBED.getCode(), statusTtl, TimeUnit.SECONDS);
}
```

> 并发提示：上面是 SET/ZSET/HASH 三个 key 的顺序写。要严格原子，给 `subscribe` 加 `@ServiceLock`（key 用 `voucherId`）或把这段写成 Lua；不要既不锁也不原子，然后指望 Redis 单线程“看起来没问题”。
>
> 自愈提示：如果 `SADD` 返回 0（SET 里已有）但 `ZSCORE` 为空（ZSET 丢失/过期），要补一次 `ZADD`，否则用户永远在集合里但排不到队。plus 这段没有处理这个半写状态。

`unsubscribe` 的逻辑：

1. `SREM` 订阅 SET；
2. `ZREM` 订阅 ZSET；
3. 如果 `SISMEMBER seckill:user:{voucherId}` 为真，状态维持 `SUCCESS`；否则写 `UNSUBSCRIBED`；
4. 重新设置状态 Hash 的 TTL。

`getSubscribeStatus` 的顺序必须是：

1. `HGET` 状态，有就直接返回；
2. 没有状态时查已购集合，命中补 `SUCCESS`；
3. 再查订阅 SET，命中返回 `SUBSCRIBED`；
4. 都没有返回 `UNSUBSCRIBED`。

批量接口不要循环 100 次单查；用 `HMGET` 一次拿多个 field，再对缺失的逐个用集合补判。

**为什么**

- 订阅状态是“读多写少”，Hash 放状态最合适。
- 已购集合是最终事实：即使状态 Hash 丢了，也能从 `seckill:user:` 恢复成 `SUCCESS`。
- 取消订阅不是删除订单，所以不能把已购用户降级。
- 批量接口是列表页用的，N 次 Redis 往返会把页面拖慢。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/controller/VoucherController.java` 第 79~98 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 252~418 行。
- `hmdp-parameter/src/main/java/org/javaup/dto/VoucherSubscribeDto.java`
- `hmdp-parameter/src/main/java/org/javaup/vo/GetSubscribeStatusVo.java`

**验证**

```bash
# 登录拿 token 后
curl -X POST "http://localhost:8081/voucher/subscribe" \
  -H "authorization: $TOKEN" -H "Content-Type: application/json" \
  -d '{"voucherId":1}'

curl -X POST "http://localhost:8081/voucher/get/subscribe/status" \
  -H "authorization: $TOKEN" -H "Content-Type: application/json" \
  -d '{"voucherId":1}'
```

断言：

- 连续订阅两次，`SCARD` 不变、`ZCARD` 不变；
- 已购用户订阅返回 `2`；
- 取消订阅后状态是 `0`，已购用户仍是 `2`；
- 批量接口返回顺序和请求顺序一致。

### 8.1.3 库存回流时自动发券

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`（改库存）
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（取消订单、自动发券）
- `hm-dianping-service/src/main/java/com/hmdp/entity/SeckillVoucher.java`
- 新增 `SeckillVoucherFullModel`（券 + 秒杀信息 + shopId，或复用现有查询结果）

**现在**

- 没有“增加库存”接口，也没有取消订单接口。
- 就算手动把 Redis 库存加回去，也没有人知道该把资格给谁。
- 当前 `VoucherOrderServiceImpl` 只有 Redis Stream 下单，没有 `autoIssue` 概念。

**改成**

先给 `tb_seckill_voucher` 补三列：

```sql
ALTER TABLE tb_seckill_voucher
  ADD COLUMN init_stock INT NULL COMMENT '初始库存' AFTER stock,
  ADD COLUMN allowed_levels VARCHAR(512) NULL COMMENT '允许的会员等级，逗号分隔' AFTER end_time,
  ADD COLUMN min_level INT NULL COMMENT '最低会员等级' AFTER allowed_levels;
```

触发自动发券的两个入口：

1. **增加库存**：`updateSeckillVoucherStock` 把 `init_stock` 和 `stock` 一起加，Redis 库存同步加，然后异步调用 `autoIssueVoucherToEarliestSubscriber(voucherId, null)`。
2. **取消订单**：订单状态改 `CANCEL`、DB 库存 +1、写 RESTORE 对账日志、回滚 Redis、删除该用户订阅状态，然后异步调用 `autoIssueVoucherToEarliestSubscriber(voucherId, canceledUserId)`，把刚空出来的资格给队列里的下一个人。

自动发券算法：

```java
// 1. 券必须存在、未结束
SeckillVoucherFullModel v = seckillVoucherService.queryByVoucherId(voucherId);
if (v == null || v.getEndTime() == null || v.getEndTime().isBefore(now)) return false;

// 2. 确保 Redis 库存已加载（key 不存在时从 DB 重建）
seckillVoucherService.loadVoucherStock(voucherId);

// 3. 从 ZSET 按 score 从小到大取候选人
long offset = 0;
while (offset < MAX_SCAN) {
    String candidate = zrangeByScore(zsetKey, "-inf", "+inf", offset, 1);
    if (candidate == null) return false;
    offset++;
    if (candidate.equals(excludeUserId)) continue;
    if (sismember(purchasedSetKey, candidate)) continue;
    if (!levelAllowed(v, candidate)) continue;

    // 4. 复用秒杀 Lua：扣库存 + 写已购 + 写 trace log
    SeckillVoucherDomain d = seckillVoucherOperate.execute(keys, argsFor(candidate));
    if (d.code == STOCK_EMPTY) return false;
    if (d.code == DUPLICATE) continue;

    // 5. 发 Kafka，autoIssue=true
    producer.send(..., new SeckillVoucherMessage(..., autoIssue = true));
    return true;
}
return false;
```

必须加锁：

```java
@ServiceLock(lockType = LockType.Write, name = "AUTO_ISSUE_VOUCHER", keys = {"#voucherId"})
public boolean autoIssueVoucherToEarliestSubscriber(Long voucherId, Long excludeUserId) { ... }
```

> 注意：在 `VoucherOrderServiceImpl.cancel` 里如果直接 `this.autoIssue...`，Spring AOP 不生效，锁是假的。要么注入自己的代理，要么把自动发券拆到独立 Bean（推荐），保证调用经过代理。

原因：增加库存和取消订单可能同时发生；两个线程都取到同一个候选人时，Lua 的 `SISMEMBER` 会让其中一个失败，但失败方如果不继续扫下一个，就会白白丢掉一次发券机会。

消费者成功后的清理：

- 从 `seckill:subscribe:zset:{voucherId}` 删除该用户；
- 把 `seckill:subscribe:status:{voucherId}` 的该用户改成 `SUCCESS`（plus 只删了 ZSET，状态会停在 1，这是要修的坑）；
- 增加 Top 买家分数（见 8.3.2）；
- 如果是 `autoIssue=true`，发自动发券通知（见 8.1.4）。

边界：

- 队列空、库存为 0、券已结束：直接返回 `false`，不报错。
- 候选人等级不够：跳过，**不要**把他从队列删除；以后升级了还可能符合。
- 扫描上限 `MAX_SCAN`（例如 200）防止队列里全是已购用户时无限循环。
- 自动发券失败不能影响取消订单的主流程；用 `try/catch` 包住，记日志，靠对账任务补。

**为什么**

- 订阅的本质是“排队等回流”，只有在库存增加/取消时才需要发券，平时不消耗资源。
- ZSET 按时间排序，保证先订阅的人先拿，符合“先到先得”。
- 复用同一套 Lua，保证自动发券和用户自己抢的库存、去重、trace log 语义完全一致。
- 加锁是防止两个回流入口同时抢同一个候选人。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 556~724 行（取消、自动发券）。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 192~249 行（改库存触发自动发券）。
- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 174~219 行（消费成功后清理 ZSET、Top 买家 +1）。

**验证**

1. 建一张库存 1 的秒杀券，用户 A 订阅；
2. 用户 B 抢到并创建订单；
3. 取消 B 的订单；
4. 不调用任何抢券接口，等 1~2 秒，查 A 的订单和 Kafka 消息；
5. 断言：A 有订单、`autoIssue=true`、A 的状态是 `2`、ZSET 里没有 A、DB 库存回到 0。

```sql
select id,user_id,voucher_id,status from tb_voucher_order where voucher_id=1;
select * from tb_voucher_reconcile_log where voucher_id=1 order by create_time;
```

### 8.1.4 自动发券通知与去重

**你的文件**

- 新增 `com.hmdp.service.IAutoIssueNotifyService` 及实现
- `SeckillVoucherConsumer.afterConsumeSuccess`（或你升级后的消费者）

**现在**

- 没有通知服务；用户只能自己刷新订单页。
- 如果消费者重试，同一个“发券成功”事件可能被处理多次。

**改成**

定义一个可替换的通知接口：

```java
public interface IAutoIssueNotifyService {
    void sendAutoIssueNotify(Long voucherId, Long userId, Long orderId);
}
```

第一版只打日志，不接短信/推送：

```java
if (!shouldNotify(voucherId, userId)) return;
log.info("[AUTOISSUE] voucherId={} userId={} orderId={}", voucherId, userId, orderId);
```

去重 key：

```text
seckill:autoissue:notify:dedup:{voucherId}:{userId}  ->  "1"  NX EX 300
```

调用点：消费者 `afterConsumeSuccess` 里，只有 `autoIssue=true` 才调用；通知失败只记日志，不回滚订单。

**为什么**

- 自动发券是系统替用户下单，必须告诉用户“你已经买到了”，否则用户不知道。
- 消费者可能重试，通知必须幂等；用 `SET NX EX` 比在数据库里记状态轻。
- 通知是旁路，失败不能影响订单主链路。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/AutoIssueNotifyServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 190~197 行。

**验证**

- 触发一次自动发券，日志只出现一次 `[AUTOISSUE]`；
- 手动重放同一条 Kafka 消息，去重 key 存在，日志不再出现；
- 删除去重 key 后重放，日志再次出现（证明去重生效）。

## 8.2 Redisson 延迟队列

### 8.2.1 延迟队列框架层

**你的文件**

- 新增 `hm-dianping-framework/src/main/java/com/hmdp/framework/delay/`：
  - `DelayQueueProperties`
  - `DelayQueueBasePart`
  - `DelayQueuePart`
  - `DelayQueueContext`
  - `DelayQueueProduceCombine`
  - `DelayProduceQueue`
  - `DelayBaseQueue`
  - `DelayConsumerQueue`
  - `DelayQueueInitHandler`
  - `ConsumerTask`
- `pom.xml`：Redisson 3.52.x

**现在**

- 项目只有 Redis Stream（`stream.orders`）做订单异步，不是延迟队列。
- 没有“到点才执行”的能力；开抢提醒只能靠定时任务轮询。

**改成**

类职责：

| 类 | 作用 |
|---|---|
| `ConsumerTask` | 业务消费者接口：`void execute(String content)`、`String topic()` |
| `DelayQueueProperties` | `delay.queue.*` 配置：核心/最大线程、队列长度、隔离分区数 |
| `DelayQueueBasePart` | 持有 `RedissonClient` 和配置 |
| `DelayQueuePart` | 一个 topic + 一个 `ConsumerTask` |
| `DelayQueueContext` | 发送入口，按 topic 缓存 `DelayQueueProduceCombine` |
| `DelayQueueProduceCombine` | 按 `isolationRegionCount` 取模，选一个分区发送 |
| `DelayProduceQueue` | 包装 `RDelayedQueue.offer(content, delay, unit)` |
| `DelayBaseQueue` | 包装 `RBlockingQueue` |
| `DelayConsumerQueue` | `take()` 循环 + 线程池执行 `ConsumerTask` |
| `DelayQueueInitHandler` | 监听 `ApplicationStartedEvent`，为每个 `ConsumerTask` 启动所有分区的消费者 |

> 第 4.6 节给过“一个业务一个 `RDelayedQueue`”的最小接法；如果你已经那样做了，本节不用推倒重来，保留它的 sender/consumer 语义即可。只有当你需要多个 topic、线程池隔离、分区隔离时，才需要下面这套完整封装。两种方案都遵守同一条：**发送和消费的 topic/分区数必须一致**。

配置：

```yaml
delay:
  queue:
    core-pool-size: 4
    maximum-pool-size: 4
    keep-alive-time: 30
    unit: SECONDS
    work-queue-size: 256
    isolation-region-count: 5
```

硬约束：

- 发送端和消费端的 `isolation-region-count` 必须一致，否则消息会落在没人监听的分区。
- topic 名必须完全一致。plus 用 `SpringUtil.getPrefixDistinctionName() + "-" + 常量`，这是多环境共用一个 Redis 时的隔离手段；你如果只有一个环境，直接用一个常量，别一边加前缀一边不加。
- `RDelayedQueue` 是 Redisson 社区版能力，内部是“延迟 ZSET + 目标 List + Pub/Sub”的封装；它**不是**可靠队列：消费者 `take()` 之后、业务执行之前进程崩溃，消息就丢了。开抢提醒可以接受；订单不能用它，订单继续走 Kafka。
- `RReliableQueue` 是 Redisson Pro 功能，社区版调用会抛“不支持”，不要为了“可靠”两个字踩这个坑。

**为什么**

- 延迟提醒的量不大，但要求“到点执行”，Redisson 延迟队列比“每分钟扫全表”更准时、更省数据库。
- 按 topic 分区可以隔离不同业务，避免一个慢消费者拖住所有提醒。
- 用 `ApplicationStartedEvent` 注册消费者，保证 Spring 容器和 Redisson 都就绪后再开始 `take()`。

**参考 plus**

- `hmdp-redisson-framework/hmdp-service-delay-queue-framework/src/main/java/org/javaup/context/DelayQueueContext.java`
- 同目录下 `DelayQueueProduceCombine.java`、`DelayProduceQueue.java`
- `.../core/DelayConsumerQueue.java`、`.../core/ConsumerTask.java`
- `.../event/DelayQueueInitHandler.java`
- `.../config/DelayQueueProperties.java`

**验证**

1. 启动应用，日志应出现每个 topic 的消费者启动记录（建议在 `DelayQueueInitHandler` 里补一行 `log.info`，否则只能看线程名）。
2. 写一个临时 `ConsumerTask`，`topic()` 返回 `test-delay`，`sendMessage("test-delay", "hello", 3, SECONDS)`。
3. 3 秒后消费者打印 `hello`。
4. 发送后立刻重启应用，只要 Redis 没清空，到点仍应消费。

```bash
redis-cli --scan --pattern 'redisson_delay_queue*'
redis-cli --scan --pattern 'test-delay*'
```

### 8.2.2 开抢前提醒的生产与消费

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java` 的 `addSeckillVoucher` / `sendDelayedVoucherReminder`
- 新增 `com.hmdp.service.delay.DelayedVoucherReminderMessage`
- 新增 `com.hmdp.service.delay.ConsumerDelayedVoucherReminder`
- `src/main/resources/application.yaml` 增加 `seckill.reminder.*`

**现在**

- 创建秒杀券只写 DB 和 Redis 库存，不会在开抢前提醒任何人。
- 当前 `seckill.lua` 甚至没有校验 `beginTime/endTime`，开抢前只要库存存在就能下单；这会在第 8.3.3 节一起修。

**改成**

生产端：

```java
public void sendDelayedVoucherReminder(SeckillVoucher v) {
    LocalDateTime begin = v.getBeginTime();
    if (begin == null) return;
    long secondsUntilBegin = Math.max(Duration.between(LocalDateTime.now(), begin).getSeconds(), 0);
    long delay = secondsUntilBegin - reminderAheadSeconds; // 默认 120 秒
    if (delay <= 0) return;

    DelayedVoucherReminderMessage msg =
        new DelayedVoucherReminderMessage(v.getVoucherId(),
            begin.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli());
    delayQueueContext.sendMessage(REMINDER_TOPIC, JSON.toJSONString(msg), delay, TimeUnit.SECONDS);
}
```

调用时机：`addSeckillVoucher` 是 `@Transactional`，不要在事务里直接发延迟消息，否则事务回滚了消息还在。用 `TransactionSynchronizationManager.registerSynchronization(...afterCommit...)` 或 `@TransactionalEventListener(phase = AFTER_COMMIT)`。

消息体建议用 `Long beginTimeEpochMilli`，不要直接序列化 `LocalDateTime`。plus 用 fastjson 反序列化 `LocalDateTime`，字段格式一变就炸；epoch 毫秒没有格式问题。

消费端：

1. 解析消息，`voucherId` 为空直接返回；
2. 查 `SeckillVoucherFullModel`，不存在/已结束直接返回；
3. 计算人群：
   - 券有 `allowedLevels`：按等级拆成多个 `seckill:user:level:{level}:members` SET，做并集；
   - 只有 `minLevel`：取 `minLevel..maxLevel` 的等级 SET 并集；
   - 都没有：从默认最低等级开始；
   - 再并上最近 N 天 Top 买家（8.3.2）；
   - 结果去重，最多 `maxUsers`（默认 1000）。
4. 对每个 userId 做通知去重：`SET seckill:reminder:notify:dedup:{voucherId}:{userId} 1 NX EX 1800`；
5. 调通知服务（第一版打日志），统计发送数量。

配置项（建议显式写进 `application.yaml`，不要只依赖 `@Value` 默认值）：

```yaml
seckill:
  reminder:
    ahead-seconds: 120
    dedup:
      window-seconds: 1800
    notify:
      sms:
        enabled: false
        to: ""
      app:
        enabled: false
      default:
        min-level: 1
      max:
        users: 1000
      top:
        buyers:
          enabled: true
          days: 30
          count: 200
      user:
        level:
          max: 10
```

测试入口（仅测试环境）：`POST /voucher/delay/voucher/reminder`，body `{"voucherId":1,"delaySeconds":10}`。plus 有这个接口，你可以保留，但要在网关/权限上限制。

**为什么**

- 提前 2 分钟提醒，给用户留出打开页面、确认网络的时间，比开抢瞬间推送有效。
- 人群在消费时计算，而不是创建券时计算，能拿到最新的等级和 Top 买家。
- 去重窗口 30 分钟，防止同一个人被重复提醒。
- 提醒失败不影响券本身，消费者必须吞异常，不能让 `take()` 线程死掉。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherServiceImpl.java` 第 481~525 行。
- `hmdp-core-service/src/main/java/org/javaup/delay/consumer/ConsumerDelayedVoucherReminder.java`
- `hmdp-core-service/src/main/java/org/javaup/delay/message/DelayedVoucherReminderMessage.java`
- `hmdp-core-service/src/main/java/org/javaup/controller/VoucherController.java` 第 101~105 行。

**验证**

1. 创建一张 `begin_time = now + 3min` 的券，`ahead-seconds=120`，约 60 秒后应看到提醒日志。
2. 用测试接口 `delaySeconds=10`，10 秒后看到日志。
3. 同一用户重复触发，第二次被去重 key 挡住。
4. 发送后重启应用，到点仍能消费（验证 Redis 持久化）。
5. 把 `begin_time` 改成过去，确认不会发提醒。

## 8.3 Top 买家与会员等级

### 8.3.1 level 字段与等级倒排集合

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/entity/UserInfo.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/IUserInfoService.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/UserInfoServiceImpl.java`
- `hm-dianping-web/src/main/java/com/hmdp/controller/UserController.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/UserServiceImpl.java`（注册时维护等级集合）
- SQL：`tb_user_info.level`

**现在**

- `UserInfo.level` 是 `Boolean`，只能表示 true/false，不能表示 0~9 级。
- 没有等级更新接口，也没有 `seckill:user:level:{level}:members` 倒排集合。
- 秒杀前不校验等级。

**改成**

1. 实体改成 `Integer level`：

```java
/**
 * 会员级别，0~9，0 表示未开通
 */
private Integer level;
```

2. 数据库：

```sql
ALTER TABLE tb_user_info
  MODIFY COLUMN level TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '会员级别，0~9，0 表示未开通';
```

3. 更新等级：

```java
@ServiceLock(lockType = LockType.Write, name = "UPDATE_USER_INFO_LOCK", keys = {"#userId"})
@Transactional(rollbackFor = Exception.class)
public Result<Void> updateUserLevel(Long userId, Integer newLevel) {
    if (userId == null || newLevel == null || newLevel < 0 || newLevel > 9) {
        return Result.fail("等级必须是 0~9");
    }
    UserInfo old = lambdaQuery().eq(UserInfo::getUserId, userId).one();
    if (old == null) return Result.fail("用户信息不存在");
    if (Objects.equals(old.getLevel(), newLevel)) return Result.ok();

    lambdaUpdate().set(UserInfo::getLevel, newLevel)
        .eq(UserInfo::getUserId, userId).update();
    redisCache.del(USER_INFO_KEY + userId);

    // 先删旧等级集合，再加新等级集合；失败只记日志，不回滚事务
    if (old.getLevel() != null && old.getLevel() > 0) {
        redisCache.removeForSet(levelSetKey(old.getLevel()), userId);
    }
    if (newLevel > 0) {
        redisCache.addForSet(levelSetKey(newLevel), userId);
    }
    return Result.ok();
}
```

4. 注册时也要维护一次：`createNewUser` 保存用户后，如果 `tb_user_info.level > 0`，`SADD` 到对应等级集合。
5. 提供一次性回填任务：启动时或手动接口扫描 `tb_user_info`，把 `level > 0` 的用户补进 `seckill:user:level:{level}:members`。不然升级前已经存在的会员不会进集合。

接口：

```text
POST /user/level/update?newLevel=3
```

**为什么**

- `Boolean` 是当前代码的语义错误，必须先修字段类型，后面的 `allowedLevels/minLevel` 才有意义。
- 等级倒排集合让“找出所有 3 级用户”变成 `SMEMBERS`，不用扫 `tb_user_info`。
- 更新等级要同时改 DB、删缓存、维护两个集合；先删旧再加新，避免用户同时出现在两个等级。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/UserInfo.java` 第 73~75 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/UserInfoServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/UserServiceImpl.java` 第 232~245 行。
- `hmdp-core-service/src/main/java/org/javaup/controller/UserController.java` 第 92~102 行。

**验证**

```sql
update tb_user_info set level=3 where user_id=1001;
```

```bash
redis-cli SMEMBERS "seckill:user:level:{3}:members"
curl -X POST "http://localhost:8081/user/level/update?newLevel=2" -H "authorization: $TOKEN"
```

断言：旧等级集合没有该用户、新等级集合有该用户、`user:info:{id}` 缓存被删、非法等级返回失败。

### 8.3.2 Top 买家 ZSet

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/mapper/VoucherOrderRouterMapper.java`（新增 Top 查询）
- `SeckillVoucherConsumer.afterConsumeSuccess`（购买成功 +1）
- `VoucherOrderServiceImpl.cancel`（取消 -1）
- `ConsumerDelayedVoucherReminder`（读取最近 N 天）

**现在**

- 没有按店铺统计购买次数，无法回答“这个店最近 30 天谁买得最多”。
- plus 的 `findTopBuyerUserIdsByShop` 写了但没有在提醒消费者里使用，Redis 为空时不会回退数据库。

**改成**

Key：

```text
seckill:shop:topbuyers:daily:{shopId}:{yyyyMMdd}  ZSET
  member = userId
  score  = 当天购买次数
  TTL    = 90 天
```

写入时机：

- 订单创建成功：`ZINCRBY key 1 userId`；如果 key 没有 TTL，设置 90 天。
- 取消订单：`ZINCRBY key -1 userId`；如果分数 <= 0，`ZREM` 掉，避免负数。
- 只统计 `status=1`（正常）的订单；退款是否扣减按业务决定，先在取消里扣。

读取最近 N 天：

```text
ZUNIONSTORE tempKey N dailyKey1 dailyKey2 ... AGGREGATE SUM
EXPIRE tempKey 60
ZREVRANGE tempKey 0 count-1
```

临时并集 key 用完就过期，不要长期保留。

数据库兜底：

```sql
SELECT vor.user_id
FROM tb_voucher_order_router vor
JOIN tb_voucher v ON v.id = vor.voucher_id
WHERE v.shop_id = #{shopId}
  AND vor.create_time >= DATE_SUB(NOW(), INTERVAL #{days} DAY)
GROUP BY vor.user_id
ORDER BY COUNT(1) DESC
LIMIT #{limit}
```

注意：取消的订单要在 SQL 里排除（`JOIN tb_voucher_order o ON o.id = vor.order_id AND o.status = 1`），否则取消后仍算 Top。

**为什么**

- ZSet 的 `ZINCRBY` 是 O(log N)，比每次实时 `GROUP BY` 便宜。
- 按天分 key，方便“最近 30 天”做并集，也方便清理历史。
- 取消要扣分，否则“买了又取消”的人会长期占着 Top 名额。
- Redis 丢失时数据库兜底，提醒不会突然没人可发。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 198~218 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 608~617 行。
- `hmdp-core-service/src/main/java/org/javaup/mapper/VoucherOrderRouterMapper.java` 第 19~25 行。
- `hmdp-core-service/src/main/java/org/javaup/delay/consumer/ConsumerDelayedVoucherReminder.java` 第 309~351 行。

**验证**

```bash
redis-cli ZINCRBY "seckill:shop:topbuyers:daily:{1}:20261205" 1 1001
redis-cli ZREVRANGE "seckill:shop:topbuyers:daily:{1}:20261205" 0 9 WITHSCORES
```

业务断言：用户 A 买 2 次、B 买 1 次 → `ZREVRANGE` 顺序 A、B；取消 A 一单 → A 变 1；再取消 → A 被移除。

### 8.3.3 秒杀资格校验

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java` 的 `seckillVoucher`
- `src/main/resources/seckill.lua`
- `SeckillVoucherFullModel`（新增/复用）

**现在**

- 当前 `seckill.lua` 只检查库存和重复下单，不检查 `beginTime/endTime/status`。
- 没有 `allowedLevels/minLevel` 校验；0 级用户也能抢会员券。

**改成**

Java 侧先做一次快速校验，Lua 里再做一次原子校验：

```java
SeckillVoucherFullModel v = seckillVoucherService.queryByVoucherId(voucherId);
if (v == null) throw new HmdpFrameException("优惠券不存在");
if (v.getBeginTime() != null && now.isBefore(v.getBeginTime())) throw ...("秒杀尚未开始");
if (v.getEndTime() != null && now.isAfter(v.getEndTime())) throw ...("秒杀已结束");
if (v.getStatus() != null && v.getStatus() != 1) throw ...("优惠券已下架");
verifyUserLevel(v, userId);
```

`verifyUserLevel`：

```java
private void verifyUserLevel(SeckillVoucherFullModel v, Long userId) {
    String allowed = v.getAllowedLevels();
    Integer min = v.getMinLevel();
    if (StrUtil.isBlank(allowed) && min == null) return;

    UserInfo info = userInfoService.getByUserId(userId);
    if (info == null) throw new HmdpFrameException("用户不存在");
    Integer level = info.getLevel();
    if (level == null) level = 0;

    if (StrUtil.isNotBlank(allowed)) {
        Set<Integer> set = Arrays.stream(allowed.split(","))
            .map(String::trim).filter(StrUtil::isNotBlank)
            .map(Integer::valueOf).collect(Collectors.toSet());
        if (!set.contains(level)) throw new HmdpFrameException("当前会员级别不满足参与条件");
    }
    if (min != null && level < min) {
        throw new HmdpFrameException("当前会员级别不满足参与条件");
    }
}
```

Lua 的 ARGV 增加：

```text
ARGV[3] beginTime 毫秒
ARGV[4] endTime 毫秒
ARGV[5] status
```

Lua 内：

```lua
if nowMillis < tonumber(ARGV[3]) then return '{"code":10002}' end
if nowMillis > tonumber(ARGV[4]) then return '{"code":10003}' end
if tonumber(ARGV[5]) ~= 1 then return '{"code":10011}' end
```

> 注意：当前项目的 `seckill.lua` 返回的是数字 0/1/2，升级后建议返回 JSON（plus 的 `SeckillVoucherDomain` 就是 JSON），这样能同时带回 `beforeQty/afterQty`，给对账和 Kafka 消息用。

自动发券也要复用 `verifyUserLevel`，否则排队的人可能等级已变。

**为什么**

- Java 校验给用户明确错误提示；Lua 校验挡住并发窗口内的状态变化（比如刚好到结束时间）。
- 等级规则可能有“允许列表”和“最低等级”两种，二者同时存在时要同时满足；plus 的逻辑就是这样。
- 自动发券是系统行为，更不能绕过等级规则。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 340~423 行（`verifyUserLevel`）。
- `hmdp-core-service/src/main/resources/lua/seckillVoucher.lua` 第 16~27 行。

**验证**

| 场景 | 期望 |
|---|---|
| `begin_time = now + 1min` | 返回“秒杀尚未开始” |
| `end_time = now - 1min` | 返回“秒杀已结束” |
| `status = 2` | 返回“已下架” |
| `min_level = 3`，用户 2 级 | 返回“会员级别不满足” |
| `allowed_levels = "1,3"`，用户 2 级 | 返回“会员级别不满足” |
| 条件都满足 | Lua 扣减成功，返回 orderId |

## 8.4 对账与补偿

### 8.4.1 三张表与状态机

**你的文件**

- 新增 `VoucherOrderRouter`、`VoucherReconcileLog`、`RollbackFailureLog` 三套 entity/mapper/service
- `hm-dianping-service/src/main/java/com/hmdp/entity/VoucherOrder.java` 增加 `reconciliationStatus`
- SQL 迁移脚本

**现在**

- 只有 `tb_voucher_order`；没有订单路由，分片后按 `orderId` 查不到订单。
- 没有对账日志，Redis 扣了但 DB 没单时无法定位。
- 没有回滚失败日志，Redis 回滚失败只能看应用日志。
- 当前订单状态注释是“1 未支付、2 已支付…”，plus 用“1 正常、2 取消”，两边语义冲突，必须先统一。

**改成**

先统一订单状态（示例）：

```text
1 = 正常（已创建，未取消）
2 = 已取消
```

三张表的职责：

| 表 | 作用 | 关键字段 |
|---|---|---|
| `tb_voucher_order_router` | orderId → userId/voucherId，解决分片后按订单号查 | `order_id` 唯一、`user_id`、`voucher_id` |
| `tb_voucher_reconcile_log` | 每次扣减/恢复的流水，对账依据 | `order_id`、`message_id`、`trace_id`、`log_type`、`business_type`、`reconciliation_status`、前后库存 |
| `tb_rollback_failure_log` | Redis 回滚最终失败，人工补偿依据 | `voucher_id`、`user_id`、`order_id`、`trace_id`、`result_code`、`retry_attempts`、`source` |

核心 DDL（可按你的库调整字符集/引擎）：

```sql
CREATE TABLE tb_voucher_order_router (
  id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_order_id (order_id),
  KEY idx_user_voucher (user_id, voucher_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_voucher_reconcile_log (
  id BIGINT NOT NULL,
  order_id BIGINT NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  message_id VARCHAR(64) NULL,
  detail VARCHAR(1024) NULL,
  before_qty INT NULL,
  change_qty INT NULL,
  after_qty INT NULL,
  trace_id BIGINT NULL,
  log_type INT NOT NULL DEFAULT -1 COMMENT '-1 扣减, 1 恢复',
  business_type INT NOT NULL DEFAULT 1 COMMENT '1 成功, 2 超时, 3 失败, 4 取消',
  reconciliation_status TINYINT NOT NULL DEFAULT 1 COMMENT '1 待处理, 2 异常, 3 不一致, 4 一致',
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_order_id (order_id),
  KEY idx_message_id (message_id),
  KEY idx_trace_id (trace_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_rollback_failure_log (
  id BIGINT NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  order_id BIGINT NULL,
  trace_id BIGINT NULL,
  detail VARCHAR(1024) NULL,
  result_code INT NULL,
  retry_attempts INT NULL,
  source VARCHAR(64) NULL,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_voucher_user (voucher_id, user_id),
  KEY idx_trace_id (trace_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

ALTER TABLE tb_voucher_order
  ADD COLUMN reconciliation_status TINYINT NOT NULL DEFAULT 1
  COMMENT '1 待处理, 2 异常, 3 不一致, 4 一致';
```

订单表的“一人一单”唯一约束按第 6.2.2 节的 `active_flag` 生成列做：只约束 `status=1` 的有效订单，不要直接加 `UNIQUE(user_id, voucher_id)`，否则用户取消后不能再买。router 的 `uk_order_id` 只保证“一个订单号只有一条路由”，两者解决的是不同问题。

状态机：

```text
Redis 扣减成功（trace=DEDUCT）
  → Kafka 发送成功
  → DB 订单 + router + reconcile(DEDUCT, SUCCESS)
  → 对账任务标记 CONSISTENT

任一步失败：
  → 回滚 Redis（trace=RESTORE）
  → 写 reconcile(RESTORE, TIMEOUT/FAIL)
  → 对账任务扫描 PENDING，标记 ABNORMAL/CONSISTENT
```

**为什么**

- 对账必须有“三样东西对得上”：Redis 的扣减流水、DB 的订单、DB 的对账日志。少一样就无法自动化。
- `order_id` 唯一键让重复消息、重复插入在数据库层被挡住；不要只靠“先查再插”的应用层判断。
- `tb_rollback_failure_log` 是最后一道人工兜底，不能只写日志文件。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherOrderRouter.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherReconcileLog.java`
- `hmdp-core-service/src/main/java/org/javaup/entity/RollbackFailureLog.java`
- `sql/hmdp_0.sql` 第 590~704 行。
- `hmdp-common/src/main/java/org/javaup/enums/ReconciliationStatus.java`、`LogType.java`、`BusinessType.java`。

**验证**

```sql
desc tb_voucher_order_router;
desc tb_voucher_reconcile_log;
desc tb_rollback_failure_log;
show columns from tb_voucher_order like 'reconciliation_status';
```

插入两条相同 `order_id` 的 router，第二条必须报唯一键冲突。

### 8.4.2 Redis trace log 与 Lua

**你的文件**

- `src/main/resources/seckill.lua`
- 新增 `seckillVoucherRollBack.lua`
- 新增 `SeckillVoucherOperate`、`SeckillVoucherRollBackOperate`、`RedisVoucherData`
- `hm-dianping-common/src/main/java/com/hmdp/utils/RedisConstants.java`（key 统一）

**现在**

- `seckill.lua` 只改库存、加已购集合、XADD，没有留下“谁在什么时间扣了多少”的流水。
- 没有回滚 Lua；取消订单只能靠 Java 直接改 Redis，无法保证原子。
- key 没有 HashTag，Redis Cluster 下多 key Lua 会报 `CROSSSLOT`。

**改成**

Key：

```text
seckill:trace:log:{voucherId}  HASH
  field = traceId
  value = JSON {logType, ts, orderId, traceId, userId, voucherId, beforeQty, changeQty, afterQty}
  TTL   = 到券结束 + 1 天
```

秒杀 Lua 接收 3 个 key：

```text
KEYS[1] = seckill:stock:{voucherId}
KEYS[2] = seckill:user:{voucherId}
KEYS[3] = seckill:trace:log:{voucherId}
```

执行成功时：

```lua
local logEntry = cjson.encode({
  logType = ARGV[8], ts = nowMillis, orderId = ARGV[6], traceId = ARGV[7],
  userId = ARGV[2], voucherId = ARGV[1],
  beforeQty = beforeQty, changeQty = 1, afterQty = afterQty
})
redis.call('hset', KEYS[3], ARGV[7], logEntry)
if tonumber(ARGV[9]) > 0 then redis.call('expire', KEYS[3], ARGV[9]) end
```

返回 JSON，而不是只返回 0/1/2：

```json
{"code":0,"beforeQty":10,"deductQty":1,"afterQty":9}
```

回滚 Lua 做三件事：

1. 删除库存 key（`DEL seckill:stock:{voucherId}`），强制下次从 DB 重建，避免“加回去加错”；
2. 如果是“需要移除用户资格”的场景，`SREM seckill:user:{voucherId} userId`；
3. 写一条 `RESTORE` trace log。

Java 侧：

```java
redisVoucherData.rollbackRedisVoucherData(
    SeckillVoucherOrderOperate.YES, traceId, voucherId, userId, orderId,
    afterQty, changeQty, beforeQty);
```

如果你让方法返回 `Integer` 结果码，可以在调用处判断并记录；plus 的实现是 `void`，内部自己重试和落失败表。

`rollbackRedisVoucherData` 内部重试 3 次，指数退避 + 抖动；仍然失败时：

- 插入 `tb_rollback_failure_log`；
- 调 `RollbackAlertService` 发告警（短信/邮件先打日志）；
- 打点 `seckill_rollback_failure`。

**为什么**

- trace log 是 Redis 侧唯一能证明“确实扣过”的证据；DB 订单可能因为消费失败不存在。
- 回滚删库存 key 而不是 `INCRBY +1`，可以避免并发下把库存加重复；下次 `loadVoucherStock` 从 DB 重建，DB 是最终事实。
- 重试 + 失败表 + 告警，才能处理 Redis 短暂抖动和持续故障两种情况。

**参考 plus**

- `hmdp-core-service/src/main/resources/lua/seckillVoucher.lua` 第 38~60 行。
- `hmdp-core-service/src/main/resources/lua/seckillVoucherRollBack.lua`
- `hmdp-core-service/src/main/java/org/javaup/kafka/redis/RedisVoucherData.java`
- `hmdp-core-service/src/main/java/org/javaup/lua/SeckillVoucherOperate.java`、`SeckillVoucherRollBackOperate.java`。

**验证**

```bash
redis-cli HGETALL "seckill:trace:log:{1}"
```

- 抢一次，`HLEN` +1，JSON 中 `logType=-1`、`beforeQty/afterQty` 连续；
- 取消一次，`HLEN` +1，新记录 `logType=1`，前后库存反过来；
- 手动把库存 key 删掉，再抢，`loadVoucherStock` 能从 DB 重建；
- 用 `CLUSTER KEYSLOT` 检查三个 key 在同一槽位。

### 8.4.3 订单路由

**你的文件**

- 新增 `VoucherOrderRouter`、`VoucherOrderRouterMapper`、`IVoucherOrderRouterService`、`VoucherOrderRouterServiceImpl`
- `VoucherOrderServiceImpl.createVoucherOrderV2`（创建订单时写 router）
- `VoucherOrderServiceImpl.getSeckillVoucherOrder`（按 orderId 查）

**现在**

- 只有 `tb_voucher_order`，按 `orderId` 查询只能扫表或依赖分片键。
- 没有 `orderId → userId/voucherId` 的映射；分库分表后无法定位订单在哪个分片。

**改成**

- 创建订单的同一个事务里插入 router：

```java
VoucherOrder order = new VoucherOrder();
order.setId(message.getOrderId());
order.setUserId(...);
order.setVoucherId(...);
save(order);

VoucherOrderRouter router = new VoucherOrderRouter();
router.setId(snowflakeIdGenerator.nextId());
router.setOrderId(order.getId());
router.setUserId(order.getUserId());
router.setVoucherId(order.getVoucherId());
router.setCreateTime(LocalDateTime.now());
voucherOrderRouterService.save(router);
```

- `order_id` 加唯一键，重复消息插入 router 会失败，事务回滚，消费者可以把“已存在”当成功处理。
- 查询：

```java
VoucherOrderRouter router = routerService.lambdaQuery()
    .eq(VoucherOrderRouter::getOrderId, orderId).one();
if (router == null) return null;
// 用 router 的 userId/voucherId 去对应分片查订单，或直接返回 orderId
```

- Top 买家 SQL 从 router 查，不直接扫订单表。

**为什么**

- 分片键通常是 `user_id`，但用户拿到的返回值是 `orderId`；没有 router 就无法从 orderId 反查分片。
- 同一事务写入，保证“有订单必有路由”；唯一键保证幂等。
- router 也是 Top 买家统计的索引表，一举两得。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/entity/VoucherOrderRouter.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/VoucherOrderServiceImpl.java` 第 493~540 行。
- `hmdp-core-service/src/main/java/org/javaup/mapper/VoucherOrderRouterMapper.java`

**验证**

```sql
select * from tb_voucher_order_router where order_id = ?;
```

- 正常下单：订单和 router 同时存在；
- 重复消息：router 唯一键冲突，订单不重复；
- 按 orderId 查询：不扫全表，能返回订单。

### 8.4.4 对账任务与补偿任务

**你的文件**

- 新增 `IReconciliationTaskService` / `ReconciliationTaskServiceImpl`
- 新增 `ReconciliationTaskJob`（`@Scheduled`）
- `VoucherOrderController` 增加手动触发接口
- `RollbackFailureLogService`（补偿扫描）

**现在**

- 没有任何对账任务；Redis 与 DB 不一致只能靠人工发现。
- plus 的对账任务只在 Controller 里手动触发，没有 `@Scheduled`；而且查询条件是 `create_time <= now + 2min`，几乎会选中所有订单，这是个坑。

**改成**

定时任务：

```java
@Component
public class ReconciliationTaskJob {
    @Scheduled(fixedDelayString = "${seckill.reconcile.interval-ms:60000}")
    @ServiceLock(lockType = LockType.Write, name = "RECONCILE_TASK", keys = {"'all'"})
    public void run() {
        reconciliationTaskService.reconciliationTaskExecute();
    }
}
```

> 别忘了在启动类或配置类加 `@EnableScheduling`，否则 `@Scheduled` 只是注解，不会执行。plus 只提供了 Controller 手动触发，没有这个注解。

> 当前项目启动类已经有 `@EnableAspectJAutoProxy(exposeProxy = true)`；如果拆模块后忘了加，`AopContext.currentProxy()` 会抛异常。更稳妥的做法是把 `markOrderStatus` 拆到另一个 Bean，不依赖 `AopContext`。

单个券的对账流程：

1. 读 `seckill:trace:log:{voucherId}` 全部记录；
2. 处理“Redis 有 DEDUCT、DB 没有订单”：
   - 如果 trace 产生时间距今小于 `MESSAGE_DELAY_TIME + 2s`，先跳过（消息可能还在路上）；
   - 超过阈值仍没有订单，说明是孤儿扣减：删库存 key、从已购集合移除该用户、把该 trace 从 Redis 删除；
   - 建议补一条 `tb_voucher_reconcile_log`（`RESTORE/ABNORMAL`），否则事后无法追溯。
3. 查该券的待处理订单：

```sql
SELECT * FROM tb_voucher_order
WHERE voucher_id = ?
  AND create_time <= NOW() - INTERVAL 2 MINUTE
  AND reconciliation_status = 1
ORDER BY create_time ASC
LIMIT 500;
```

注意是 `now - 2min`，不是 plus 的 `now + 2min`。

4. 对每个订单查 `tb_voucher_reconcile_log`：
   - 没有日志：标记 `ABNORMAL`；
   - 1 条或 2 条：把 Redis trace 缺失的补回 Redis（`backfillMissingTraceLogs`），标记 `CONSISTENT`；
   - 大于 2 条：说明重复扣减/重复恢复，标记 `ABNORMAL`。

> 数量只是快速判断，不能只数条数：正常组合应是“1 条 DEDUCT”或“DEDUCT + RESTORE”。如果两条都是 DEDUCT，或者两条都是 RESTORE，即使数量是 2 也要标 `ABNORMAL`。
5. 如果 Redis trace 缺失但 DB 日志存在，补 Redis trace；反过来，如果 DB 日志缺失但 Redis trace 存在且订单存在，应该补 DB 日志（plus 只做了前者，需要补后者，否则订单会被误判异常）。
6. 批量更新 `tb_voucher_order.reconciliation_status` 和对应日志状态。

补偿任务：

```java
@Scheduled(fixedDelayString = "${seckill.rollback.compensate.interval-ms:300000}")
public void compensateRollbackFailures() {
    List<RollbackFailureLog> list = rollbackFailureLogService.lambdaQuery()
        .eq(RollbackFailureLog::getSource, "redis_voucher_data")
        .orderByAsc(RollbackFailureLog::getCreateTime)
        .last("limit 100").list();
    for (RollbackFailureLog log : list) {
        boolean ok = redisVoucherData.retryRollback(log);
        if (ok) rollbackFailureLogService.removeById(log.getId());
    }
}
```

手动接口：

```text
POST /voucher-order/reconciliation/task/all
```

只允许管理员/内网调用；不要暴露给普通用户。

**为什么**

- 对账不是“定时跑一下”，而是把 Redis 和 DB 的差异收敛到可解释状态。
- 2 分钟延迟是给 Kafka 消费留窗口；太短会把正常在途消息误判为孤儿。
- 重复日志大于 2 条通常意味着重复扣减或重复回滚，必须人工看，不能自动标一致。
- 补偿任务只处理“回滚失败”这一类确定可重试的问题；其他异常需要人工。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/service/impl/ReconciliationTaskServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/controller/VoucherOrderController.java` 第 82~86 行。
- `hmdp-core-service/src/main/java/org/javaup/service/impl/RollbackFailureLogServiceImpl.java`
- `hmdp-core-service/src/main/java/org/javaup/service/impl/RollbackAlertServiceImpl.java`

**验证**

构造三种数据：

1. Redis 有 DEDUCT trace，DB 无订单：跑对账，库存 key 被删、用户从已购集合移除、trace 被删。
2. DB 有订单，DB 无日志：跑对账，订单标记 `ABNORMAL`。
3. DB 有订单，1 条 DEDUCT 日志，Redis trace 被删：跑对账，Redis trace 被补回，订单标记 `CONSISTENT`。

重复跑两次，结果不变（幂等）。

### 8.4.5 失败矩阵

**你的文件**

- 8.1~8.4 的所有链路
- 测试脚本/故障注入脚本

**现在**

- 没有统一的失败处理表；出问题时只能凭日志猜是“Redis 扣了”“Kafka 没发”还是“DB 没落”。

**改成**

| # | 场景 | Redis | DB | MQ | 正确处理 | 验证断言 |
|---|---|---|---|---|---|---|
| 1 | Lua 扣减成功，Kafka 发送失败 | 已扣，trace=DEDUCT | 无订单 | 无消息 | 生产者 `afterSendFailure` 回滚 Redis + 写 RESTORE 日志；接口返回的 orderId 查不到订单 | 库存恢复、无订单、无脏已购 |
| 2 | Kafka 发送成功，消费者失败 | 已扣 | 无订单 | 有消息 | 先查 orderId：无订单才重试/回滚 Redis；有订单只记日志并 ACK。超过重试进 DLQ | 订单不出现、库存恢复、DLQ 有记录 |
| 3 | 消费者落库事务失败 | 已扣 | 无订单 | 消息已消费但未 ACK | 不 ACK，Kafka 重投；DB 恢复后重建订单 | 最终只有 1 条订单 |
| 4 | 落库成功，ACK 失败 | 已扣 | 有订单 | 消息重投 | 消费端先按 orderId 查订单，存在则直接 ACK，不重复扣减 | 订单 1 条、库存只扣 1 次 |
| 5 | 重复消息（同 UUID/同 orderId） | 已扣 | 有订单 | 重复 | 幂等：orderId 唯一键 + 先查后插；重复消息 ACK，不回滚 | 订单 1 条、trace 不新增 |
| 6 | 延迟消息超过 10 秒 | 已扣 | 无订单 | 消息超时 | `beforeConsume` 回滚 Redis + 写 `RESTORE/TIMEOUT`；先查 DB，若订单已存在则不能回滚 | 无订单、库存恢复；已存在订单不被误删 |
| 7 | Redis 在 Lua 前挂 | 不可用 | 无订单 | 无消息 | 快速失败，返回 503；不要降级到 DB 直扣 | 无订单、无脏数据 |
| 8 | Redis 在 Lua 后、发消息前挂 | 扣减可能丢失（取决于持久化） | 无订单 | 无消息 | 恢复后从 DB 重建库存；靠 DB 唯一键防重复；开 AOF everysec | 不出现负库存/重复订单 |
| 9 | DB 在消费时挂 | 已扣 | 无订单 | 消息重试 | 不 ACK；DB 恢复后消费；超过重试进 DLQ 并告警 | 最终订单 1 条 |
| 10 | 取消订单 | 回滚库存 | 订单改取消、库存 +1 | 无 | 写 RESTORE 日志、删订阅状态、Top 买家 -1、自动发券给下一位 | 库存/订单/日志三者一致 |
| 11 | 增加库存触发自动发券 | 加库存 | 改 init_stock/stock | 自动发券消息 | 加锁串行；发券失败不回滚库存，留给下次/对账 | 队列最早用户拿到券 |
| 12 | 回滚 Lua 连续失败 | 状态未知 | 可能有/无订单 | 可能有消息 | 写 `tb_rollback_failure_log`、告警、人工补偿；不要静默吞掉 | 失败表有记录、告警可见 |
| 13 | 进程在 Lua 后崩溃 | 已扣，trace 在 | 无订单 | 无消息 | 对账任务超过 12 秒后按孤儿扣减处理 | 库存恢复、用户可重试 |
| 14 | 进程在 DB 提交后、写日志前崩溃 | 已扣 | 有订单，无日志 | 消息已 ACK | 对账用 Redis trace 补 DB 日志；不能直接标记异常 | 订单最终 CONSISTENT |

三个必须记住的坑：

- **plus 的重复消息处理会误回滚**：`createVoucherOrderV2` 发现订单已存在时抛 `VOUCHER_ORDER_EXIST`，`afterConsumeFailure` 仍然调用 Redis 回滚（只是不移除用户），会删库存 key 并多写一条 RESTORE 日志。正确做法是：先按 `orderId` 查订单，存在就直接返回成功并 ACK；只有“确实没有订单”才回滚。
- **plus 的延迟消息回滚不查 DB**：`beforeConsume` 距离生产时间超过 10 秒就回滚，但如果上一条消息其实已经落库、只是 ACK 失败，回滚会破坏已存在的订单。正确做法同样是先按 `orderId` 查 DB。
- **消费失败也不能无脑回滚**：消费者抛异常时，DB 事务可能已经提交（例如异常发生在提交之后、ACK 之前）。`afterConsumeFailure` 必须先按 `orderId` 查订单；有订单就只记日志并 ACK，没有订单才回滚 Redis。

**为什么**

- 秒杀链路的每一步都可能失败，失败矩阵是测试用例的来源，也是线上排障的检查表。
- 核心原则：**DB 是订单的最终事实，Redis 是可重建的缓存，Kafka 是可重放的消息**；回滚前先看 DB。

**参考 plus**

- `hmdp-core-service/src/main/java/org/javaup/kafka/consumer/SeckillVoucherConsumer.java` 第 134~255 行。
- `hmdp-core-service/src/main/java/org/javaup/kafka/redis/RedisVoucherData.java`
- 教程第 13.4 节。

**验证**

按表中 1~14 逐条注入，至少覆盖 1、2、4、5、6、7、12 这 7 条；每条都要记录：

- HTTP 返回；
- Redis 库存/已购/trace；
- DB 订单/日志/router；
- Kafka topic/lag/DLQ；
- 对账任务执行后的状态。

## 8.5 聊天保留与适配

> 聊天是 `hm-dianping` 独有的功能，plus 没有。这里只做“保留 + 适配 + 补安全校验”，不重写、不改前端协议。

### 8.5.1 文件落位与 Jakarta 适配

**你的文件**

- `hm-dianping-web/src/main/java/com/hmdp/controller/ChatController.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatWsController.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatHandshakeHandler.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatConnectListener.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/OnlineUserRegistry.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/StompPrincipal.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatException.java`
- `hm-dianping-web/src/main/java/com/hmdp/config/WebsocketConfig.java`
- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`
- `hm-dianping-service/src/main/java/com/hmdp/mapper/ChatMessageMapper.java`
- `hm-dianping-service/src/main/java/com/hmdp/entity/ChatMessage.java`
- `hm-dianping-common/src/main/java/com/hmdp/dto/Chat*.java`

**现在**

- 全部在单模块；`ChatMessageServiceImpl` import `com.hmdp.exception.ChatException`，拆模块后会形成 service → web 的反向依赖。
- `WebsocketConfig`、`AuthHandshakeInterceptor` 等使用 `javax.annotation.Resource`；`GetHttpSessionConfig` 使用 `javax.websocket`，而且它没有被任何地方引用（STOMP 方案不需要它）。
- `WebsocketConfig` 的 `@EnableWebSocketMessageBroker`、`SimpMessagingTemplate`、`@MessageMapping` 在 Boot3 下 API 不变，但依赖和 import 要换 Jakarta。

**改成**

模块落位：

| 类 | 放哪 |
|---|---|
| `ChatMessage`、`ChatMessageMapper`、`IChatMessageService`、`ChatMessageServiceImpl` | `hm-dianping-service` |
| `ChatException` | `hm-dianping-common`（`com.hmdp.exception`） |
| `ChatFriendDTO`、`ChatMessageDTO`、`ChatSendDTO`、`ChatUnreadDTO` | `hm-dianping-common` |
| `ChatController`、`ChatWsController`、`ws/*`、`WebsocketConfig` | `hm-dianping-web` |

Jakarta 替换：

- `javax.annotation.Resource` → `jakarta.annotation.Resource`
- `javax.validation.*` → `jakarta.validation.*`
- 删除 `GetHttpSessionConfig.java`：它是原生 `@ServerEndpoint` 的握手配置，当前 STOMP 方案不使用；如果保留，必须改成 `jakarta.websocket`，否则 Boot3 编译不过。

依赖：

```xml
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-websocket</artifactId>
</dependency>
```

另外把 `ChatMessageServiceImpl` 里的 `RedisIdWorker` 换成第 4 章的 `SnowflakeIdGenerator`，消息 ID 仍按字符串返回；`RedisIdWorker` 的 Redis 自增方案在升级后统一淘汰，聊天不要单独保留一套。

`WebsocketConfig` 不需要改协议：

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
        registry.enableSimpleBroker("/queue", "/topic")
            .setHeartbeatValue(new long[]{10000, 10000})
            .setTaskScheduler(heartbeatScheduler());
        registry.setApplicationDestinationPrefixes("/app");
        registry.setUserDestinationPrefix("/user");
    }
}
```

**为什么**

- service 层不能依赖 web 层，否则拆模块后编译不过；`ChatException` 是业务异常，应该下沉到 common。
- `GetHttpSessionConfig` 是遗留代码，保留只会增加 Jakarta 迁移工作量。
- STOMP 配置本身与 Boot3 兼容，不需要重写。

**参考 plus**

- 无对应实现；参考教程第 14.1、14.3 节。
- 你的 `docs/superpowers/plans/2026-09-10-stomp-friend-chat.md` 记录了当前协议。

**验证**

```bash
mvn -q -DskipTests compile
rg "javax\.(annotation|websocket|servlet|validation)" src/main/java/com/hmdp
```

期望：没有输出；应用能启动，`/ws` 端点存在。

### 8.5.2 握手鉴权与在线状态

**你的文件**

- `hm-dianping-web/src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatHandshakeHandler.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatConnectListener.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/OnlineUserRegistry.java`
- `hm-dianping-web/src/main/java/com/hmdp/config/WebsocketConfig.java`

**现在**

- 握手从 URL query 取 `token`，也支持 `Authorization` header；但没有处理 `Bearer ` 前缀。
- 从 Redis Hash 读取用户，刷新 TTL，把 userId 放进 `attributes`，再由 `ChatHandshakeHandler` 生成 `StompPrincipal`。
- 在线状态是 JVM 内的 `ConcurrentHashMap<Long, Set<String>>`，只能单机。

**改成**

握手流程保持不变，补三个细节：

1. `Authorization` 如果以 `Bearer ` 开头，先 `substring(7)`；query 参数优先。
2. token 为空/Redis 查不到时，设置 HTTP 401 再返回 `false`：

```java
response.setStatusCode(HttpStatus.UNAUTHORIZED);
return false;
```

3. 在 `afterHandshake` 里记录成功/失败日志，方便排查“为什么连不上”。

Principal：

```java
attributes.put("userId", userDTO.getId());
// ChatHandshakeHandler
return new StompPrincipal(String.valueOf(userId));
```

在线状态：

- `add(userId, sessionId)` / `remove(userId, sessionId)` 保持现有实现，天然支持同一用户多标签页。
- `isOnline` 只用于 `/chat/friends` 的展示，不是消息路由的依据；消息路由靠 `convertAndSendToUser`。
- 单机限制见 8.5.5。

**为什么**

- 浏览器 WebSocket 不能自定义 `Authorization` header，所以 query token 是现实方案；header 是给非浏览器客户端用的。
- 握手阶段查 Redis 比在 STOMP `CONNECT` 里查更早，未认证连接不会建立。
- 在线状态只是“展示”，不要把它当成“消息一定送达”的保证。

**参考 plus**

- 无；参考教程第 14.3 节。

**验证**

| 场景 | 期望 |
|---|---|
| 不带 token 连接 `/ws` | 401，连接失败 |
| 带过期 token | 401 |
| 带有效 token | 连接成功，Principal 是 userId |
| 同一用户开两个标签页 | `OnlineUserRegistry` 有两个 session；关一个仍在线 |
| 关最后一个 | 变为离线 |

### 8.5.3 好友校验与历史分页

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`
- `hm-dianping-web/src/main/java/com/hmdp/controller/ChatController.java`
- `hm-dianping-service/src/main/java/com/hmdp/mapper/FollowMapper.java`
- `hm-dianping-service/src/main/java/com/hmdp/mapper/ChatMessageMapper.java`

**现在**

- `sendMessage` 已经校验：不能发给自己、接收人存在、双方是好友、内容非空且不超过 500 字。
- `listHistory` **没有**好友校验，任何登录用户只要知道 `friendId` 就能翻别人和自己的聊天记录（如果曾经有消息）。
- 历史分页用 `lastId` 游标 + `orderByDesc("id")`，但没有校验 `friendId` 是否好友，也没有限制 `size` 的最小值（上限 100 有）。
- 好友 SQL 是双向 join，但没有唯一索引，理论上可能重复关注。

**改成**

1. `listHistory` 开头加：

```java
if (!followService.isFriend(userId, friendId)) {
    throw new ChatException("你们还不是好友");
}
```

2. 分页参数：

```java
int pageSize = (size == null || size < 1 || size > 100) ? 20 : size;
```

3. 查询保持“双方任一向”：

```sql
SELECT * FROM tb_chat_message
WHERE ((from_id = #{userId} AND to_id = #{friendId})
    OR (from_id = #{friendId} AND to_id = #{userId}))
  AND (#{lastId} IS NULL OR id < #{lastId})
ORDER BY id DESC
LIMIT #{size};
```

4. 索引：

```sql
ALTER TABLE tb_chat_message
  ADD KEY idx_from_to_id (from_id, to_id, id),
  ADD KEY idx_to_from_id (to_id, from_id, id),
  ADD KEY idx_to_status (to_id, status);
```

5. 好友表加唯一键：

```sql
ALTER TABLE tb_follow
  ADD UNIQUE KEY uk_user_follow (user_id, follow_user_id);
```

如果线上已有重复数据，先清理再建唯一键。

6. `ChatController.history` 返回的仍是倒序（新→旧），不要改协议；前端自己反转。你只保证 `lastId` 游标语义不变。

**为什么**

- 历史消息是隐私数据，必须和发消息一样校验好友；否则是越权漏洞。
- 游标分页比 `offset` 更适合消息表：新消息不断插入，offset 会漂移。
- 双向查询用两个索引，MySQL 可能走 index merge；数据量大时可以拆成 `UNION ALL` 两条分别走索引。
- 唯一键防止重复关注导致 `friendIds` 返回重复。

**参考 plus**

- 无聊天实现；参考教程第 14.4 节。
- 你的 `FollowMapper.selectFriendIds` 已经是双向 join。

**验证**

```text
GET /chat/history?friendId=2&size=20
```

| 场景 | 期望 |
|---|---|
| 好友 | 返回双方消息，按 id 倒序 |
| 非好友 | 返回错误“你们还不是好友” |
| `lastId` | 只返回比它更旧的消息 |
| `size=1000` | 实际按 100 处理 |
| 消息超过 500 字 | 发送失败 |

### 8.5.4 未读、已读与离线同步

**你的文件**

- `hm-dianping-service/src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`
- `hm-dianping-service/src/main/java/com/hmdp/mapper/ChatMessageMapper.java`
- `hm-dianping-web/src/main/java/com/hmdp/ws/ChatWsController.java`
- `hm-dianping-web/src/main/java/com/hmdp/controller/ChatController.java`

**现在**

- `status`：0 未读、1 已读。
- `sendMessage` 先落库再推送；接收方在线收 `/user/queue/messages`，发送方收 `/user/queue/ack`。
- 离线用户重连后 `/app/chat.sync` 拉最多 200 条未读，逐条推 `/user/queue/messages`。
- `markRead` 批量把“某个好友发来的未读”改为已读；`/chat/unread` 返回总数；`/chat/friends` 返回每个好友的未读数。
- 消息 ID 用雪花 ID，`ChatMessageDTO.id` 已经用 `ToStringSerializer` 转字符串；但 `fromId/toId` 还是数字，改全局 Long→String 时要注意兼容。

**改成**

保持现有协议，补以下约束：

1. **发送**：`sendMessage` 落库成功后再推送；推送失败只记日志，不回滚消息。客户端重连用 `sync` 补齐。
2. **同步**：`sync` 只发未读，不标记已读；最多 200 条。重复推送允许，客户端按 `id` 去重（`id` 是字符串，不会精度丢失）。
3. **已读**：`PUT /chat/read/{friendId}` 只更新 `to_id = 当前用户 AND from_id = friendId AND status = 0`；不要更新别人发给其他人的消息。
4. **未读总数**：`GET /chat/unread` 返回 `Long`；好友列表的 `unread` 是每个好友的未读数。
5. **ID 序列化**：如果全局开启 `WRITE_NUMBERS_AS_STRINGS`，`fromId/toId` 也会变字符串；前端如果按数字比较会出问题。要么只对 `id` 注解 `ToStringSerializer`（当前做法），要么全局改并同步改前端；二选一，不要混。
6. **异常处理**：`ChatWsController` 除了 `ChatException`，建议加一个 `@MessageExceptionHandler(Exception.class)`，统一推 `/queue/errors`，不要把堆栈发给客户端。

**为什么**

- 消息落库是事实，推送是通知；先落库保证离线不丢。
- 未读状态用数据库字段最简单，规模大了再考虑 Redis 计数；当前单机/单表足够。
- `sync` 不标记已读，用户可能重复看到同一条，但比“没看到”好；客户端去重成本低。
- 已读更新必须带 `to_id` 条件，否则会把别人信箱里的消息标已读。

**参考 plus**

- 无；参考教程第 14 章和你的 STOMP 计划文档。

**验证**

1. A、B 好友；B 离线；A 发 3 条；`GET /chat/unread`（B）=3；`/chat/friends`（B）中 A 的 unread=3。
2. B 重连，`/app/chat.sync` 收到 3 条；未读数仍为 3。
3. B 打开会话，`PUT /chat/read/{A}`；未读变 0。
4. A 再发 1 条；B 在线收到，未读变 1。
5. 重复调用 `sync`，B 收到重复消息，但 `id` 相同，客户端可去重。
6. 非好友发送/历史都被拒绝。

### 8.5.5 单机边界与扩容

**你的文件**

- `OnlineUserRegistry`、`WebsocketConfig`、`ChatWsController`
- 部署配置（负载均衡/会话保持）

**现在**

- `OnlineUserRegistry` 是 JVM 内存；`SimpleBroker` 也是 JVM 内存。
- 单实例下一切正常；多实例时：
  - A 连在实例 1，B 连在实例 2，A 发给 B，实例 1 的 `convertAndSendToUser` 找不到 B 的 session，消息不会实时到达；
  - `/chat/friends` 的在线状态按实例各自判断，会显示错误。

**改成**

第一阶段明确接受单机限制：

- 只部署 1 个聊天实例，或网关按用户粘性把同一用户固定到同一实例；
- 文档和监控里写清楚“在线状态仅单机准确”；
- 不要用“多实例 + 共享 Redis”假装解决了消息路由，`SimpleBroker` 不会跨实例。

如果以后必须多实例，按下面顺序升级：

1. **外部消息代理**：`registry.enableStompBrokerRelay("/queue", "/topic")` 接 RabbitMQ/ActiveMQ，消息才能跨实例；
2. **共享在线状态**：Redis `chat:online:{userId}` + TTL 心跳，或 Redis Set 记录实例；
3. **会话粘性**：握手和后续帧尽量落在同一实例，减少 broker relay 的压力；
4. **压测**：多实例下验证 A→B、A→B 多标签页、断线重连、broker 宕机。

**为什么**

- 聊天是“用户到用户”的实时路由，和秒杀的“无状态 HTTP”不同；没有跨实例 broker，扩容只会制造“消息随机丢失”的假象。
- 先接受限制、写清楚，比上线后才发现 B 收不到消息要好。

**参考 plus**

- 无；这是你的聊天架构决策。

**验证**

单实例：

- A、B 两个 STOMP 客户端，互发消息，实时收到。

双实例（预期失败，用于确认边界）：

- 启动 8081、8082 两个实例；
- A 连 8081，B 连 8082；
- A 发消息，B 收不到；`/chat/friends` 在线状态不准确；
- 这不是 bug，是当前架构边界；按上面的升级路径解决。

## 8.6 本章验收清单

**你的文件**

- 本章 8.1~8.5 新增和修改的全部文件，以及 `docs/upgrade-draft/08-extras.md` 本身。

**现在**

- 功能已按章节实现，但还没有一份可以逐项打勾的验收单；容易出现“代码写了，没验证”的假完成。

**改成**

按下面的清单逐项验收，每项都要有 Redis/DB/Kafka 或日志证据：

- [ ] 订阅：SET/ZSET/HASH 三个 key 存在，重复订阅幂等，取消不降级 SUCCESS。
- [ ] 自动发券：取消订单/增加库存后，队列最早用户能自动拿到券，Kafka 消息 `autoIssue=true`。
- [ ] 延迟提醒：开抢前 2 分钟触发，重复提醒被去重，重启后消息不丢。
- [ ] Top 买家：下单 +1、取消 -1，最近 30 天并集正确。
- [ ] 等级：`level` 是 0~9 的整数，等级集合与实际等级一致，秒杀前校验生效。
- [ ] 对账：trace log、router、reconcile log 三者能对上；孤儿扣减能被清理；重复日志能标异常。
- [ ] 补偿：回滚失败写入 `tb_rollback_failure_log`，补偿任务能重试。
- [ ] 聊天：好友校验、历史分页、未读/已读、离线同步、单机在线状态全部验证通过。
- [ ] 失败矩阵至少跑通 7 条，且有 Redis/DB/Kafka 三侧证据。

**为什么**

- 这一章的改动跨 Redis、MySQL、Kafka、WebSocket，任何一项“看起来对”都不等于“真的对”；验收单强制留下证据。
- 清单也是上线前的最后一道检查，避免把未验证的功能带进生产。

**参考 plus**

- 教程第 15 章；plus 没有完整验收单，本章按实际链路补齐。

**验证**

按清单逐项执行，把证据（命令输出、SQL 结果、截图/日志行）贴到发布记录；全部打勾才算本章完成。

---

# 9. 测试 / 上线 / 回滚

> 目标：每一次改造都能拿出证据证明“编译过、起得来、接口通、链路对、故障能恢复”。
>
> 原则：单元测试不依赖中间件；集成测试用真实 MySQL/Redis/Kafka；E2E 跑真实 HTTP/STOMP。本章不写前端，聊天只验证后端协议。
>
> 前置：第 3 章模块拆分、第 4~8 章功能改造已经完成。下面命令默认在项目根目录执行，Windows PowerShell 和 bash 都能用；路径按你的实际模块名调整。

## 9.1 测试矩阵：分层与覆盖范围

**你的文件**

- 现有：`hm-dianping-web/src/test/java/com/hmdp/HmDianPingApplicationTests.java`、`hm-dianping-web/src/test/java/com/hmdp/service/impl/ShopServiceImplTest.java`、`hm-dianping-web/src/test/java/com/hmdp/utils/RedisIdWorkerTest.java`、`hm-dianping-web/src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`
- 新增：`hm-dianping-web/src/test/java/com/hmdp/**` 下的单元测试、`*IT.java` 集成测试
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

- 新增 `hm-dianping-web/src/test/java/com/hmdp/common/SubscribeStatusTest.java`
- 新增 `hm-dianping-web/src/test/java/com/hmdp/service/delay/ReminderDelayCalculatorTest.java`
- 新增 `hm-dianping-web/src/test/java/com/hmdp/service/seckill/LevelRuleTest.java`
- 新增 `hm-dianping-web/src/test/java/com/hmdp/service/reconcile/ReconcileDecisionTest.java`
- 新增 `hm-dianping-web/src/test/java/com/hmdp/service/chat/ChatValidationTest.java`
- 保留并扩展 `hm-dianping-web/src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`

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

- 新增 `hm-dianping-web/src/test/java/com/hmdp/it/*IT.java`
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

- `hm-dianping-web/src/main/java/com/hmdp/ws/*`、`config/WebsocketConfig.java`
- `hm-dianping-web/src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`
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

---

# 10. 附录

## 10.1 文件迁移映射

| 你现在的文件 | 升级后放哪 | plus 参考 |
|---|---|---|
| `hm-dianping-web/src/main/java/com/hmdp/HmDianPingApplication.java` | `hm-dianping-web` | `org.javaup.HmDianPingApplication` |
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
