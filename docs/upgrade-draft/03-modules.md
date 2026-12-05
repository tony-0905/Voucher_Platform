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
- 包名说明：本章机械搬迁先保留 `com.hmdp.dto` / `com.hmdp.exception`；第 4 章如果要把 `Result`、异常、常量统一收拢到 `com.hmdp.common.*`，单独做一次包重命名提交，不要和拆模块混在一起。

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
- `RedissonConfig` 放 `com.hmdp.framework.config`；它只被 Spring 扫描，不需要别人 import。第 4 章的示例如果仍按旧路径 `com.hmdp.config.RedissonConfig` 写，执行时只改 package 和文件位置，代码内容不变；两种放法都能跑，但只能有一个 `RedissonClient` bean。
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
- `ChatMessageServiceImpl` 不能 import `com.hmdp.ws.ChatException`；`ChatException` 必须在 common。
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
| `utils/CacheClient.java`、`utils/RedisData.java` | framework | `com.hmdp.utils`（临时） | `com.hmdp.framework.redis` |
| `utils/RedisIdWorker.java` | framework | `com.hmdp.utils`（临时） | `com.hmdp.framework.id` |
| `utils/SimpleRedisLock.java`、`utils/ILcok.java` | framework | `com.hmdp.utils`（临时） | `com.hmdp.framework.lock` |
| `config/RedissonConfig.java` | framework | `com.hmdp.framework.config` | 同左 |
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
| `com.hmdp.utils.CacheClient` | `com.hmdp.framework.redis.CacheClient` |
| `com.hmdp.utils.RedisData` | `com.hmdp.framework.redis.RedisData` |
| `com.hmdp.utils.RedisIdWorker` | `com.hmdp.framework.id.RedisIdWorker` |
| `com.hmdp.utils.SimpleRedisLock` | `com.hmdp.framework.lock.SimpleRedisLock` |
| `com.hmdp.utils.ILcok` | `com.hmdp.framework.lock.ILock`（顺手修拼写） |
| `com.hmdp.config.RedissonConfig`（机械阶段若暂留） | `com.hmdp.framework.config.RedissonConfig` |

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

**改成**：删除 `entity/RedisData.java`；保留 `com.hmdp.framework.redis.RedisData`；`CacheClient` 与它同包，不需要额外 import，只改包声明。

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
