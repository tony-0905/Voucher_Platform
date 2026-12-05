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
| `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java` | `import com.hmdp.ws.ChatException;`，业务层直接依赖 WebSocket 包 | 把 `ChatException` 上移到 `hm-dianping-common`，包名改为 `com.hmdp.exception` | 拆模块后 `service → web` 是反向依赖，会直接编译失败；异常本来就不属于 Web 层 | `grep -R "com.hmdp.ws" hm-dianping-service/src/main/java` 为空 |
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
