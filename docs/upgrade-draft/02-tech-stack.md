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
