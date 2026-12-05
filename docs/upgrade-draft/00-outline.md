# hm-dianping 原地升级为 hmdp-plus：策略与代码（草稿大纲）

## 目标

把自己写的 `hm-dianping`（Spring Boot 2.6.2 / JDK8 / 单模块 / 包名 `com.hmdp`）原地升级到 plus 能力，**保留自己的代码和聊天功能**。`hmdp-plus` 只作为参考实现，不复制它的模块和代码。

## 硬约束

- 不修改 `docs/hmdp-plus-backend-upgrade-tutorial.md`。
- 不修改任何 `src/` 源码；子 agent 只写 `docs/upgrade-draft/` 下的草稿。
- 最终产物是一份 Markdown：`docs/hm-dianping-inplace-upgrade.md`，带目录。
- 面向“边学边写”：每个模块写清楚“你的哪个文件、改成什么、为什么、参考 plus 哪个文件、怎么验证”。
- 代码片段是参考，不是直接贴进项目。

## 推荐架构（分阶段）

### 阶段 1：单模块先升 Boot3

- 保留 `com.hmdp` 单模块。
- JDK17、Boot 3.5.x、Jakarta、MyBatis-Plus boot3、Redisson 3.52、MySQL 8 驱动。
- 先让原项目编译、启动，不引入 Kafka/分片。

### 阶段 2：最小多模块

```text
hm-dianping/
  pom.xml                 聚合 + dependencyManagement
  hm-dianping-common/     Result、异常、枚举、常量、工具
  hm-dianping-framework/  Redis、Redisson、ID、MQ 封装
  hm-dianping-service/    entity/mapper/service
  hm-dianping-web/        controller/config/启动类
```

- 包名仍是 `com.hmdp`。
- 依赖方向：web → service → framework → common。
- 先“原样搬代码 + 编译通过”，再按功能重构。

### 阶段 3：能力升级

- Redis 封装、雪花 ID、锁、布隆。
- 用户/商铺/券。
- 秒杀：令牌、限流、Lua、Kafka、订单路由、对账。
- 订阅、延迟提醒、Top 买家。
- 聊天保留并适配。

## 文档章节与分工

| 章节 | 文件 | 负责子 agent |
|---|---|---|
| 0. 导读 + 升级路线 | `docs/upgrade-draft/00-intro.md` | 主 |
| 1. 现状与目标架构 | `docs/upgrade-draft/01-architecture.md` | A |
| 2. 技术栈升级 | `docs/upgrade-draft/02-tech-stack.md` | A |
| 3. 最小多模块改造 | `docs/upgrade-draft/03-modules.md` | A |
| 4. 公共层 + Redis + Redisson + ID | `docs/upgrade-draft/04-foundation.md` | B |
| 5. 用户/登录 + 商铺缓存 | `docs/upgrade-draft/05-user-shop.md` | C |
| 6. 券 + 秒杀 + 订单 | `docs/upgrade-draft/06-seckill.md` | D |
| 7. Kafka/MQ 深潜 | `docs/upgrade-draft/07-kafka.md` | E |
| 8. 订阅/延迟/对账/聊天 | `docs/upgrade-draft/08-extras.md` | F |
| 9. 测试/上线/回滚 | `docs/upgrade-draft/09-testing.md` | F |
| 10. 附录 | `docs/upgrade-draft/10-appendix.md` | 主/合并时补 |

## 写作格式

每个改造点：

```text
你的文件：...
现在：...
改成：...
为什么：...
参考 plus：...
验证：...
```

代码块标语言，路径用真实路径。禁止空话。
