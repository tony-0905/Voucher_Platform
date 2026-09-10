# STOMP 好友聊天功能 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 用 Spring WebSocket + STOMP 重写聊天模块，实现：token 鉴权连接、好友实时单聊、离线消息、历史记录、未读计数、在线状态。

**Architecture:** 原生 `@ServerEndpoint` 升级为 STOMP over WebSocket（`@EnableWebSocketMessageBroker` + 内存 SimpleBroker，单机部署）。握手阶段从 URL query 取 token 查 Redis 完成鉴权，并把 userId 设置为 STOMP Principal；点对点消息靠 user destination `/user/queue/messages` 投递（天然支持同一用户多标签页）；消息发送即落库 `tb_chat_message`，在线实时推送 + 发送方 ACK，离线用户重连后通过 `/app/chat.sync` 拉取未读。好友定义 = `tb_follow` 双向关注。

**Tech Stack:** Spring Boot 2.6.2（javax）、Spring Messaging STOMP、SimpleBroker、MyBatis-Plus 3.4.3、MySQL、Redis（StringRedisTemplate）、Hutool、STOMP.js v7（仅测试页用）。

**本计划解决的存量问题：**
| 存量问题 | 解决方式 |
|---|---|
| `UserHolder` 跨线程为 null，onOpen 必 NPE | 握手阶段把用户写入 `attributes`，转成 STOMP Principal，全程不用 ThreadLocal |
| `toSession` 取而未用，消息只回显给自己 | `convertAndSendToUser(toId, ...)` 真正投递 + 落库 |
| 握手无鉴权 | `AuthHandshakeInterceptor` 查 Redis token |
| 消息不落库、离线丢失 | `tb_chat_message` + `/app/chat.sync` 离线拉取 |
| 多端连接互相覆盖 | Principal + user destination，同账号多会话全收到 |
| 广播死连接炸全服 | 点对点投递，无需广播；在线状态由会话注册表管理 |

**说明：** 本仓库不是 git 仓库，所有「提交」步骤已省略；项目没有 Web 层测试基础设施，纯逻辑类用单测（Task 2），Web 层用「编译 + 端到端手工验收」（Task 11）。

---

## 0. 协议约定（给前端）

**连接地址：** `ws://localhost:8081/ws?token={登录接口返回的token}`

| 方向 | destination | 载荷 | 说明 |
|---|---|---|---|
| C→S | `/app/chat.send` | `{"toId":2,"content":"你好","tempId":"c-1"}` | 发消息，`tempId` 前端自生成用于回执对账 |
| C→S | `/app/chat.sync` | 空 | 订阅完成后调用，拉取离线未读消息 |
| S→C | `/user/queue/messages` | `{"id":..,"fromId":..,"toId":..,"content":..,"createTime":".."}` | 实时消息 + 离线消息统一走这里 |
| S→C | `/user/queue/ack` | 同上 + `"tempId":"c-1"` | 发送成功回执 |
| S→C | `/user/queue/errors` | 字符串 | 业务错误（非好友、内容超长等） |

**REST 接口**（都需 `authorization: {token}` 请求头）：

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/chat/friends` | 好友列表（昵称/头像/是否在线/未读数） |
| GET | `/chat/history?friendId=2&lastId=0&size=20` | 历史消息，按 id 倒序游标分页，`lastId` 传当前最旧一条的 id |
| PUT | `/chat/read/{friendId}` | 把该好友发来的未读标记为已读 |
| GET | `/chat/unread` | 未读总数 |

---

## 1. 文件清单

**新增：**

| 文件 | 职责 |
|---|---|
| `src/main/resources/db/chat.sql` | 消息表 DDL |
| `src/main/java/com/hmdp/entity/ChatMessage.java` | 消息实体 |
| `src/main/java/com/hmdp/mapper/ChatMessageMapper.java` | 消息 Mapper（未读统计/标记已读） |
| `src/main/java/com/hmdp/dto/ChatSendDTO.java` | 发送请求 |
| `src/main/java/com/hmdp/dto/ChatMessageDTO.java` | 消息出参（WS + REST 共用） |
| `src/main/java/com/hmdp/dto/ChatFriendDTO.java` | 好友列表项 |
| `src/main/java/com/hmdp/dto/ChatUnreadDTO.java` | 按发送人分组未读统计 |
| `src/main/java/com/hmdp/ws/OnlineUserRegistry.java` | 在线会话注册表（内存） |
| `src/main/java/com/hmdp/ws/StompPrincipal.java` | STOMP 身份（userId） |
| `src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java` | 握手鉴权（Redis token） |
| `src/main/java/com/hmdp/ws/ChatHandshakeHandler.java` | 把 userId 设为 Principal |
| `src/main/java/com/hmdp/ws/ChatException.java` | 聊天业务异常 |
| `src/main/java/com/hmdp/ws/ChatConnectListener.java` | 连接/断开事件 → 在线注册表 |
| `src/main/java/com/hmdp/ws/ChatWsController.java` | `@MessageMapping` 收发消息 |
| `src/main/java/com/hmdp/service/IChatMessageService.java` | 消息服务接口 |
| `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java` | 消息服务实现 |
| `src/main/java/com/hmdp/controller/ChatController.java` | REST：好友/历史/已读/未读 |
| `src/main/resources/static/chat-test.html` | 手工验收测试页 |
| `src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java` | 注册表单测 |

**修改：**

| 文件 | 改动 |
|---|---|
| `src/main/java/com/hmdp/config/WebsocketConfig.java` | 重写为 STOMP 配置，移除 `ServerEndpointExporter` |
| `src/main/java/com/hmdp/mapper/FollowMapper.java` | 新增 `selectFriendIds` |
| `src/main/java/com/hmdp/service/IFollowService.java` | 新增 `isFriend` / `friendIds` |
| `src/main/java/com/hmdp/service/impl/FollowServiceImpl.java` | 实现上述两个方法 |
| `src/main/java/com/hmdp/config/MvcConfig.java` | 放行 `/chat-test.html` |

**删除（旧原生实现）：**

| 文件 | 原因 |
|---|---|
| `src/main/java/com/hmdp/ws/chatEndpoint.java` | 被 STOMP 方案替代 |
| `src/main/java/com/hmdp/config/GetHttpSessionConfig.java` | 仅被 chatEndpoint 使用 |
| `src/main/java/com/hmdp/ws/pojo/Message.java` | 旧协议对象 |
| `src/main/java/com/hmdp/ws/pojo/MessageUtils.java` | 旧协议工具 |
| `src/main/java/com/hmdp/ws/pojo/MsgResult.java` | 旧协议对象 |

---

## Task 1: 消息表 + 实体 + Mapper

**Files:**
- Create: `src/main/resources/db/chat.sql`
- Create: `src/main/java/com/hmdp/entity/ChatMessage.java`
- Create: `src/main/java/com/hmdp/mapper/ChatMessageMapper.java`
- Create: `src/main/java/com/hmdp/dto/ChatUnreadDTO.java`

- [ ] **Step 1: 写建表 SQL**

创建 `src/main/resources/db/chat.sql`：

```sql
-- 好友聊天消息表
CREATE TABLE IF NOT EXISTS `tb_chat_message` (
  `id` bigint(20) UNSIGNED NOT NULL COMMENT '消息id（RedisIdWorker生成）',
  `from_id` bigint(20) UNSIGNED NOT NULL COMMENT '发送者用户id',
  `to_id` bigint(20) UNSIGNED NOT NULL COMMENT '接收者用户id',
  `content` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL COMMENT '消息内容',
  `status` tinyint(1) NOT NULL DEFAULT 0 COMMENT '0-未读 1-已读',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  PRIMARY KEY (`id`) USING BTREE,
  INDEX `idx_from_to_id`(`from_id`, `to_id`, `id`) USING BTREE,
  INDEX `idx_to_from_id`(`to_id`, `from_id`, `id`) USING BTREE,
  INDEX `idx_to_status`(`to_id`, `status`) USING BTREE
) ENGINE = InnoDB CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci ROW_FORMAT = Compact;
```

- [ ] **Step 2: 在数据库执行 SQL**

在能连到 `192.168.100.101:3306/hmdp` 的机器上执行：

```powershell
Get-Content src\main\resources\db\chat.sql | mysql -h 192.168.100.101 -uroot -pAtguigu.123 hmdp
```

Expected: 无报错。

- [ ] **Step 3: 验证表结构**

```powershell
mysql -h 192.168.100.101 -uroot -pAtguigu.123 hmdp -e "desc tb_chat_message"
```

Expected: 输出 id/from_id/to_id/content/status/create_time 6 个字段，3 个索引。

- [ ] **Step 4: 写实体类**

创建 `src/main/java/com/hmdp/entity/ChatMessage.java`：

```java
package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("tb_chat_message")
public class ChatMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;

    private Long fromId;

    private Long toId;

    private String content;

    private Integer status;

    private LocalDateTime createTime;
}
```

- [ ] **Step 5: 写未读统计 DTO**

创建 `src/main/java/com/hmdp/dto/ChatUnreadDTO.java`：

```java
package com.hmdp.dto;

import lombok.Data;

@Data
public class ChatUnreadDTO {
    private Long fromId;
    private Long unread;
}
```

- [ ] **Step 6: 写 Mapper**

创建 `src/main/java/com/hmdp/mapper/ChatMessageMapper.java`：

```java
package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.dto.ChatUnreadDTO;
import com.hmdp.entity.ChatMessage;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface ChatMessageMapper extends BaseMapper<ChatMessage> {

    @Select("select count(*) from tb_chat_message where to_id = #{toId} and status = 0")
    Integer countUnread(Long toId);

    @Select("select from_id, count(*) as unread from tb_chat_message " +
            "where to_id = #{toId} and status = 0 group by from_id")
    List<ChatUnreadDTO> countUnreadGroupByFrom(Long toId);

    @Update("update tb_chat_message set status = 1 " +
            "where to_id = #{toId} and from_id = #{fromId} and status = 0")
    int markRead(Long toId, Long fromId);
}
```

- [ ] **Step 7: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS（`mvn -q` 无输出即成功）。

---

## Task 2: 在线会话注册表（TDD）

**Files:**
- Test: `src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`
- Create: `src/main/java/com/hmdp/ws/OnlineUserRegistry.java`

- [ ] **Step 1: 写失败测试**

创建 `src/test/java/com/hmdp/ws/OnlineUserRegistryTest.java`：

```java
package com.hmdp.ws;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineUserRegistryTest {

    private final OnlineUserRegistry registry = new OnlineUserRegistry();

    @Test
    void staysOnlineUntilLastSessionRemoved() {
        registry.add(1L, "session-1");
        registry.add(1L, "session-2");
        assertTrue(registry.isOnline(1L));

        registry.remove(1L, "session-1");
        assertTrue(registry.isOnline(1L));

        registry.remove(1L, "session-2");
        assertFalse(registry.isOnline(1L));
    }

    @Test
    void removingUnknownSessionIsSafe() {
        registry.add(1L, "session-1");
        registry.remove(1L, "unknown");
        assertTrue(registry.isOnline(1L));

        registry.remove(2L, "session-1");
        assertFalse(registry.isOnline(2L));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -q test -Dtest=OnlineUserRegistryTest`
Expected: 编译失败，提示找不到 `OnlineUserRegistry` 符号。

- [ ] **Step 3: 写实现**

创建 `src/main/java/com/hmdp/ws/OnlineUserRegistry.java`：

```java
package com.hmdp.ws;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class OnlineUserRegistry {

    private final Map<Long, Set<String>> userSessions = new ConcurrentHashMap<>();

    public void add(Long userId, String sessionId) {
        userSessions.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet()).add(sessionId);
    }

    public void remove(Long userId, String sessionId) {
        userSessions.computeIfPresent(userId, (k, sessions) -> {
            sessions.remove(sessionId);
            return sessions.isEmpty() ? null : sessions;
        });
    }

    public boolean isOnline(Long userId) {
        return userSessions.containsKey(userId);
    }
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `mvn -q test -Dtest=OnlineUserRegistryTest`
Expected: BUILD SUCCESS，2 个测试通过。

---

## Task 3: 握手鉴权（Principal 三件套）

**Files:**
- Create: `src/main/java/com/hmdp/ws/StompPrincipal.java`
- Create: `src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`
- Create: `src/main/java/com/hmdp/ws/ChatHandshakeHandler.java`

- [ ] **Step 1: 写 Principal**

创建 `src/main/java/com/hmdp/ws/StompPrincipal.java`：

```java
package com.hmdp.ws;

import java.security.Principal;

public class StompPrincipal implements Principal {

    private final String name;

    public StompPrincipal(String name) {
        this.name = name;
    }

    @Override
    public String getName() {
        return name;
    }
}
```

- [ ] **Step 2: 写握手鉴权拦截器**

创建 `src/main/java/com/hmdp/ws/AuthHandshakeInterceptor.java`：

```java
package com.hmdp.ws;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.hmdp.dto.UserDTO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;
import org.springframework.web.util.UriComponentsBuilder;

import javax.annotation.Resource;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.LOGIN_USER_KEY;
import static com.hmdp.utils.RedisConstants.LOGIN_USER_TTL;

@Slf4j
@Component
public class AuthHandshakeInterceptor implements HandshakeInterceptor {

    @Resource
    private StringRedisTemplate redis;

    @Override
    public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response,
                                   WebSocketHandler wsHandler, Map<String, Object> attributes) {
        String token = resolveToken(request);
        if (StrUtil.isBlank(token)) {
            log.warn("WS握手被拒绝：缺少token");
            return false;
        }

        String key = LOGIN_USER_KEY + token;
        Map<Object, Object> userMap = redis.opsForHash().entries(key);
        if (userMap.isEmpty()) {
            log.warn("WS握手被拒绝：token无效或已过期");
            return false;
        }

        UserDTO userDTO = BeanUtil.fillBeanWithMap(userMap, new UserDTO(), false);
        redis.expire(key, LOGIN_USER_TTL, TimeUnit.MINUTES);

        attributes.put("userId", userDTO.getId());
        attributes.put("user", userDTO);
        return true;
    }

    @Override
    public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response,
                               WebSocketHandler wsHandler, Exception exception) {
    }

    private String resolveToken(ServerHttpRequest request) {
        String token = UriComponentsBuilder.fromUri(request.getURI())
                .build().getQueryParams().getFirst("token");
        if (StrUtil.isBlank(token)) {
            token = request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        }
        return token;
    }
}
```

- [ ] **Step 3: 写握手处理器**

创建 `src/main/java/com/hmdp/ws/ChatHandshakeHandler.java`：

```java
package com.hmdp.ws;

import org.springframework.http.server.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

import java.security.Principal;
import java.util.Map;

@Component
public class ChatHandshakeHandler extends DefaultHandshakeHandler {

    @Override
    protected Principal determineUser(ServerHttpRequest request, WebSocketHandler wsHandler,
                                      Map<String, Object> attributes) {
        Object userId = attributes.get("userId");
        return userId == null ? null : new StompPrincipal(String.valueOf(userId));
    }
}
```

- [ ] **Step 4: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 4: STOMP 配置（重写 WebsocketConfig）

**Files:**
- Modify: `src/main/java/com/hmdp/config/WebsocketConfig.java`（整体重写）

- [ ] **Step 1: 重写配置类**

把 `src/main/java/com/hmdp/config/WebsocketConfig.java` 内容整体替换为：

```java
package com.hmdp.config;

import com.hmdp.ws.AuthHandshakeInterceptor;
import com.hmdp.ws.ChatHandshakeHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketTransportRegistration;

import javax.annotation.Resource;

@Configuration
@EnableWebSocketMessageBroker
public class WebsocketConfig implements WebSocketMessageBrokerConfigurer {

    @Resource
    private AuthHandshakeInterceptor authHandshakeInterceptor;

    @Resource
    private ChatHandshakeHandler chatHandshakeHandler;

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

    @Override
    public void configureWebSocketTransport(WebSocketTransportRegistration registration) {
        registration.setMessageSizeLimit(64 * 1024)
                .setSendBufferSizeLimit(512 * 1024)
                .setSendTimeLimit(15000);
    }

    @Bean
    public ThreadPoolTaskScheduler heartbeatScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("ws-heartbeat-");
        scheduler.initialize();
        return scheduler;
    }
}
```

注意：原来的 `ServerEndpointExporter` Bean 已删除（STOMP 不需要）；旧 `chatEndpoint` 尚未删除但不再被注册，属于临时无害状态。

- [ ] **Step 2: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 5: 聊天 DTO 与业务异常

**Files:**
- Create: `src/main/java/com/hmdp/dto/ChatSendDTO.java`
- Create: `src/main/java/com/hmdp/dto/ChatMessageDTO.java`
- Create: `src/main/java/com/hmdp/dto/ChatFriendDTO.java`
- Create: `src/main/java/com/hmdp/ws/ChatException.java`

- [ ] **Step 1: 写 ChatSendDTO**

创建 `src/main/java/com/hmdp/dto/ChatSendDTO.java`：

```java
package com.hmdp.dto;

import lombok.Data;

@Data
public class ChatSendDTO {
    private Long toId;
    private String content;
    private String tempId;
}
```

- [ ] **Step 2: 写 ChatMessageDTO**

创建 `src/main/java/com/hmdp/dto/ChatMessageDTO.java`：

```java
package com.hmdp.dto;

import lombok.Data;

import java.time.LocalDateTime;

@Data
public class ChatMessageDTO {
    private Long id;
    private Long fromId;
    private Long toId;
    private String content;
    private LocalDateTime createTime;
    private String tempId;
}
```

- [ ] **Step 3: 写 ChatFriendDTO**

创建 `src/main/java/com/hmdp/dto/ChatFriendDTO.java`：

```java
package com.hmdp.dto;

import lombok.Data;

@Data
public class ChatFriendDTO {
    private Long id;
    private String nickName;
    private String icon;
    private Boolean online;
    private Long unread;
}
```

- [ ] **Step 4: 写 ChatException**

创建 `src/main/java/com/hmdp/ws/ChatException.java`：

```java
package com.hmdp.ws;

public class ChatException extends RuntimeException {

    public ChatException(String message) {
        super(message);
    }
}
```

- [ ] **Step 5: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 6: 好友关系扩展（互关）

**Files:**
- Modify: `src/main/java/com/hmdp/mapper/FollowMapper.java`
- Modify: `src/main/java/com/hmdp/service/IFollowService.java`
- Modify: `src/main/java/com/hmdp/service/impl/FollowServiceImpl.java`

- [ ] **Step 1: FollowMapper 增加好友查询**

在 `FollowMapper` 中新增方法（保留原有 `remove`）：

```java
    @Select("select f1.follow_user_id from tb_follow f1 " +
            "join tb_follow f2 on f1.follow_user_id = f2.user_id " +
            "and f2.follow_user_id = f1.user_id " +
            "where f1.user_id = #{userId}")
    List<Long> selectFriendIds(Long userId);
```

需要的 import：

```java
import org.apache.ibatis.annotations.Select;
import java.util.List;
```

- [ ] **Step 2: IFollowService 增加接口**

在 `IFollowService` 中新增：

```java
    boolean isFriend(Long userId, Long friendId);

    List<Long> friendIds(Long userId);
```

需要的 import：

```java
import java.util.List;
```

- [ ] **Step 3: FollowServiceImpl 实现**

在 `FollowServiceImpl` 末尾新增：

```java
    @Override
    public boolean isFriend(Long userId, Long friendId) {
        Integer count1 = query().eq("user_id", userId).eq("follow_user_id", friendId).count();
        Integer count2 = query().eq("user_id", friendId).eq("follow_user_id", userId).count();
        return count1 > 0 && count2 > 0;
    }

    @Override
    public List<Long> friendIds(Long userId) {
        return followMapper.selectFriendIds(userId);
    }
```

- [ ] **Step 4: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 7: 聊天消息服务

**Files:**
- Create: `src/main/java/com/hmdp/service/IChatMessageService.java`
- Create: `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`

- [ ] **Step 1: 写服务接口**

创建 `src/main/java/com/hmdp/service/IChatMessageService.java`：

```java
package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.dto.ChatMessageDTO;
import com.hmdp.dto.ChatSendDTO;
import com.hmdp.entity.ChatMessage;

import java.util.List;
import java.util.Map;

public interface IChatMessageService extends IService<ChatMessage> {

    ChatMessageDTO sendMessage(Long fromId, ChatSendDTO dto);

    List<ChatMessageDTO> listUnread(Long userId, int limit);

    List<ChatMessageDTO> listHistory(Long userId, Long friendId, Long lastId, Integer size);

    Map<Long, Long> unreadCountByFrom(Long userId);

    Long countUnread(Long userId);

    void markRead(Long userId, Long friendId);
}
```

- [ ] **Step 2: 写服务实现**

创建 `src/main/java/com/hmdp/service/impl/ChatMessageServiceImpl.java`：

```java
package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.ChatMessageDTO;
import com.hmdp.dto.ChatSendDTO;
import com.hmdp.dto.ChatUnreadDTO;
import com.hmdp.entity.ChatMessage;
import com.hmdp.mapper.ChatMessageMapper;
import com.hmdp.service.IChatMessageService;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.ws.ChatException;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class ChatMessageServiceImpl extends ServiceImpl<ChatMessageMapper, ChatMessage> implements IChatMessageService {

    private static final int MAX_CONTENT_LENGTH = 500;
    private static final int MAX_PAGE_SIZE = 100;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private IFollowService followService;

    @Resource
    private IUserService userService;

    @Override
    public ChatMessageDTO sendMessage(Long fromId, ChatSendDTO dto) {
        if (dto == null || dto.getToId() == null) {
            throw new ChatException("接收人不能为空");
        }
        if (StrUtil.isBlank(dto.getContent())) {
            throw new ChatException("消息内容不能为空");
        }
        String content = dto.getContent().trim();
        if (content.length() > MAX_CONTENT_LENGTH) {
            throw new ChatException("消息内容不能超过" + MAX_CONTENT_LENGTH + "字");
        }
        if (fromId.equals(dto.getToId())) {
            throw new ChatException("不能给自己发消息");
        }
        if (userService.getById(dto.getToId()) == null) {
            throw new ChatException("接收用户不存在");
        }
        if (!followService.isFriend(fromId, dto.getToId())) {
            throw new ChatException("你们还不是好友");
        }

        ChatMessage message = new ChatMessage()
                .setId(redisIdWorker.nextId("chat"))
                .setFromId(fromId)
                .setToId(dto.getToId())
                .setContent(content)
                .setStatus(0)
                .setCreateTime(LocalDateTime.now());
        save(message);

        ChatMessageDTO result = BeanUtil.copyProperties(message, ChatMessageDTO.class);
        result.setTempId(dto.getTempId());
        return result;
    }

    @Override
    public List<ChatMessageDTO> listUnread(Long userId, int limit) {
        List<ChatMessage> messages = query()
                .eq("to_id", userId)
                .eq("status", 0)
                .orderByAsc("id")
                .last("limit " + limit)
                .list();
        return toDTOList(messages);
    }

    @Override
    public List<ChatMessageDTO> listHistory(Long userId, Long friendId, Long lastId, Integer size) {
        if (friendId == null) {
            throw new ChatException("friendId不能为空");
        }
        int pageSize = (size == null || size < 1 || size > MAX_PAGE_SIZE) ? 20 : size;

        LambdaQueryWrapper<ChatMessage> wrapper = new LambdaQueryWrapper<>();
        wrapper.and(w -> w.eq(ChatMessage::getFromId, userId).eq(ChatMessage::getToId, friendId))
                .or(w -> w.eq(ChatMessage::getFromId, friendId).eq(ChatMessage::getToId, userId))
                .lt(lastId != null, ChatMessage::getId, lastId)
                .orderByDesc(ChatMessage::getId)
                .last("limit " + pageSize);

        return toDTOList(list(wrapper));
    }

    @Override
    public Map<Long, Long> unreadCountByFrom(Long userId) {
        List<ChatUnreadDTO> list = baseMapper.countUnreadGroupByFrom(userId);
        if (list == null || list.isEmpty()) {
            return Collections.emptyMap();
        }
        return list.stream().collect(Collectors.toMap(ChatUnreadDTO::getFromId, ChatUnreadDTO::getUnread));
    }

    @Override
    public Long countUnread(Long userId) {
        Integer count = baseMapper.countUnread(userId);
        return count == null ? 0L : count.longValue();
    }

    @Override
    public void markRead(Long userId, Long friendId) {
        baseMapper.markRead(userId, friendId);
    }

    private List<ChatMessageDTO> toDTOList(List<ChatMessage> messages) {
        return messages.stream()
                .map(m -> BeanUtil.copyProperties(m, ChatMessageDTO.class))
                .collect(Collectors.toList());
    }
}
```

- [ ] **Step 3: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 8: WS 消息控制器 + 连接监听

**Files:**
- Create: `src/main/java/com/hmdp/ws/ChatWsController.java`
- Create: `src/main/java/com/hmdp/ws/ChatConnectListener.java`

- [ ] **Step 1: 写消息控制器**

创建 `src/main/java/com/hmdp/ws/ChatWsController.java`：

```java
package com.hmdp.ws;

import com.hmdp.dto.ChatMessageDTO;
import com.hmdp.dto.ChatSendDTO;
import com.hmdp.service.IChatMessageService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.handler.annotation.MessageExceptionHandler;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

import javax.annotation.Resource;
import java.security.Principal;
import java.util.List;

@Slf4j
@Controller
public class ChatWsController {

    @Resource
    private IChatMessageService chatMessageService;

    @Resource
    private SimpMessagingTemplate messagingTemplate;

    @MessageMapping("/chat.send")
    public void send(@Payload ChatSendDTO dto, Principal principal) {
        Long fromId = Long.valueOf(principal.getName());
        ChatMessageDTO message = chatMessageService.sendMessage(fromId, dto);
        messagingTemplate.convertAndSendToUser(dto.getToId().toString(), "/queue/messages", message);
        messagingTemplate.convertAndSendToUser(principal.getName(), "/queue/ack", message);
    }

    @MessageMapping("/chat.sync")
    public void sync(Principal principal) {
        List<ChatMessageDTO> messages = chatMessageService.listUnread(Long.valueOf(principal.getName()), 200);
        for (ChatMessageDTO message : messages) {
            messagingTemplate.convertAndSendToUser(principal.getName(), "/queue/messages", message);
        }
    }

    @MessageExceptionHandler(ChatException.class)
    public void handleChatException(ChatException e, Principal principal) {
        log.warn("聊天消息处理失败：{}", e.getMessage());
        if (principal != null) {
            messagingTemplate.convertAndSendToUser(principal.getName(), "/queue/errors", e.getMessage());
        }
    }
}
```

- [ ] **Step 2: 写连接监听器**

创建 `src/main/java/com/hmdp/ws/ChatConnectListener.java`：

```java
package com.hmdp.ws;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.messaging.simp.SimpMessageHeaderAccessor;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.messaging.SessionConnectedEvent;
import org.springframework.web.socket.messaging.SessionDisconnectEvent;

import javax.annotation.Resource;
import java.security.Principal;

@Slf4j
@Component
public class ChatConnectListener {

    @Resource
    private OnlineUserRegistry onlineUserRegistry;

    @EventListener
    public void onConnected(SessionConnectedEvent event) {
        Long userId = parseUserId(event.getUser());
        String sessionId = SimpMessageHeaderAccessor.getSessionId(event.getMessage().getHeaders());
        if (userId == null || sessionId == null) {
            return;
        }
        onlineUserRegistry.add(userId, sessionId);
        log.info("用户{}建立聊天连接，sessionId={}", userId, sessionId);
    }

    @EventListener
    public void onDisconnected(SessionDisconnectEvent event) {
        Long userId = parseUserId(event.getUser());
        if (userId == null) {
            return;
        }
        onlineUserRegistry.remove(userId, event.getSessionId());
        log.info("用户{}断开聊天连接，sessionId={}", userId, event.getSessionId());
    }

    private Long parseUserId(Principal principal) {
        if (principal == null) {
            return null;
        }
        try {
            return Long.valueOf(principal.getName());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
```

- [ ] **Step 3: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 9: REST 接口 + 放行测试页

**Files:**
- Create: `src/main/java/com/hmdp/controller/ChatController.java`
- Modify: `src/main/java/com/hmdp/config/MvcConfig.java`

- [ ] **Step 1: 写 REST 控制器**

创建 `src/main/java/com/hmdp/controller/ChatController.java`：

```java
package com.hmdp.controller;

import com.hmdp.dto.ChatFriendDTO;
import com.hmdp.dto.Result;
import com.hmdp.entity.User;
import com.hmdp.service.IChatMessageService;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.UserHolder;
import com.hmdp.ws.OnlineUserRegistry;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/chat")
public class ChatController {

    @Resource
    private IChatMessageService chatMessageService;

    @Resource
    private IFollowService followService;

    @Resource
    private IUserService userService;

    @Resource
    private OnlineUserRegistry onlineUserRegistry;

    @GetMapping("/friends")
    public Result friends() {
        Long userId = UserHolder.getUser().getId();
        List<Long> friendIds = followService.friendIds(userId);
        if (friendIds == null || friendIds.isEmpty()) {
            return Result.ok(Collections.emptyList());
        }

        Map<Long, Long> unreadMap = chatMessageService.unreadCountByFrom(userId);
        List<ChatFriendDTO> friends = userService.listByIds(friendIds).stream()
                .map(user -> toFriendDTO(user, unreadMap))
                .collect(Collectors.toList());
        return Result.ok(friends);
    }

    @GetMapping("/history")
    public Result history(@RequestParam Long friendId,
                          @RequestParam(required = false) Long lastId,
                          @RequestParam(defaultValue = "20") Integer size) {
        Long userId = UserHolder.getUser().getId();
        return Result.ok(chatMessageService.listHistory(userId, friendId, lastId, size));
    }

    @PutMapping("/read/{friendId}")
    public Result read(@PathVariable Long friendId) {
        Long userId = UserHolder.getUser().getId();
        chatMessageService.markRead(userId, friendId);
        return Result.ok();
    }

    @GetMapping("/unread")
    public Result unread() {
        Long userId = UserHolder.getUser().getId();
        return Result.ok(chatMessageService.countUnread(userId));
    }

    private ChatFriendDTO toFriendDTO(User user, Map<Long, Long> unreadMap) {
        ChatFriendDTO dto = new ChatFriendDTO();
        dto.setId(user.getId());
        dto.setNickName(user.getNickName());
        dto.setIcon(user.getIcon());
        dto.setOnline(onlineUserRegistry.isOnline(user.getId()));
        dto.setUnread(unreadMap.getOrDefault(user.getId(), 0L));
        return dto;
    }
}
```

- [ ] **Step 2: MvcConfig 放行测试页**

修改 `src/main/java/com/hmdp/config/MvcConfig.java` 的排除列表，加入 `/chat-test.html`：

```java
        registry.addInterceptor(new LoginInterceptor())
                .excludePathPatterns(
                        "/user/code", "/user/login", "/blog/hot",
                        "/shop/**", "/shop-type/**", "/upload/**", "/voucher/**",
                        "/chat-test.html"
                ).order(1);
```

- [ ] **Step 3: 编译验证**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS。

---

## Task 10: 删除旧原生 WebSocket 实现

**Files:**
- Delete: `src/main/java/com/hmdp/ws/chatEndpoint.java`
- Delete: `src/main/java/com/hmdp/config/GetHttpSessionConfig.java`
- Delete: `src/main/java/com/hmdp/ws/pojo/Message.java`
- Delete: `src/main/java/com/hmdp/ws/pojo/MessageUtils.java`
- Delete: `src/main/java/com/hmdp/ws/pojo/MsgResult.java`

- [ ] **Step 1: 删除文件**

Run:

```powershell
Remove-Item -LiteralPath "src\main\java\com\hmdp\ws\chatEndpoint.java", "src\main\java\com\hmdp\config\GetHttpSessionConfig.java", "src\main\java\com\hmdp\ws\pojo\Message.java", "src\main\java\com\hmdp\ws\pojo\MessageUtils.java", "src\main\java\com\hmdp\ws\pojo\MsgResult.java"
```

- [ ] **Step 2: 清理空目录（可选）**

Run:

```powershell
if ((Get-ChildItem "src\main\java\com\hmdp\ws\pojo" | Measure-Object).Count -eq 0) { Remove-Item -LiteralPath "src\main\java\com\hmdp\ws\pojo" }
```

- [ ] **Step 3: 全量编译**

Run: `mvn -q -DskipTests compile`
Expected: BUILD SUCCESS，无任何引用旧类的报错。

---

## Task 11: 测试页 + 端到端验收

**Files:**
- Create: `src/main/resources/static/chat-test.html`

- [ ] **Step 1: 写测试页**

创建 `src/main/resources/static/chat-test.html`：

```html
<!DOCTYPE html>
<html lang="zh">
<head>
    <meta charset="UTF-8">
    <title>聊天功能测试页</title>
    <script src="https://cdn.jsdelivr.net/npm/@stomp/stompjs@7.0.0/bundles/stomp.umd.min.js"></script>
    <style>
        body { font-family: Consolas, monospace; margin: 20px; }
        .row { margin-bottom: 8px; }
        input { width: 320px; }
        #log { height: 400px; overflow-y: auto; border: 1px solid #ccc; padding: 8px; white-space: pre-wrap; background: #fafafa; }
    </style>
</head>
<body>
<h3>聊天功能测试页</h3>
<div class="row">token：<input id="token" placeholder="登录接口返回的token"></div>
<div class="row">对方用户id：<input id="friendId" value="2"></div>
<div class="row">
    <button onclick="connect()">连接</button>
    <button onclick="disconnect()">断开</button>
    <button onclick="loadFriends()">拉好友列表</button>
    <button onclick="loadHistory()">拉历史消息</button>
</div>
<div class="row">消息：<input id="content" value="你好呀"> <button onclick="send()">发送</button></div>
<div id="log"></div>

<script>
    let client = null;

    function log(tag, data) {
        const el = document.getElementById('log');
        el.textContent += `[${new Date().toLocaleTimeString()}] ${tag}: ${data}\n`;
        el.scrollTop = el.scrollHeight;
    }

    function token() {
        return document.getElementById('token').value.trim();
    }

    function friendId() {
        return Number(document.getElementById('friendId').value.trim());
    }

    function connect() {
        if (client && client.active) {
            log('提示', '已经连接');
            return;
        }
        client = new StompJs.Client({
            brokerURL: `ws://${location.host}/ws?token=${encodeURIComponent(token())}`,
            reconnectDelay: 5000,
            heartbeatIncoming: 10000,
            heartbeatOutgoing: 10000,
            onConnect: () => {
                log('连接成功', 'subscribing...');
                client.subscribe('/user/queue/messages', frame => log('收到消息', frame.body));
                client.subscribe('/user/queue/ack', frame => log('发送回执', frame.body));
                client.subscribe('/user/queue/errors', frame => log('服务端错误', frame.body));
                client.publish({ destination: '/app/chat.sync', body: '{}' });
                log('同步请求', '/app/chat.sync');
            },
            onStompError: frame => log('STOMP错误', frame.headers['message']),
            onWebSocketClose: evt => log('连接关闭', `code=${evt.code}`),
        });
        client.activate();
    }

    function disconnect() {
        if (client) {
            client.deactivate();
            log('提示', '已断开');
        }
    }

    function send() {
        if (!client || !client.connected) {
            log('提示', '请先连接');
            return;
        }
        const body = JSON.stringify({
            toId: friendId(),
            content: document.getElementById('content').value,
            tempId: String(Date.now()),
        });
        client.publish({
            destination: '/app/chat.send',
            headers: { 'content-type': 'application/json' },
            body: body,
        });
        log('发送消息', body);
    }

    async function loadFriends() {
        const res = await fetch('/chat/friends', { headers: { authorization: token() } });
        log('好友列表', JSON.stringify(await res.json()));
    }

    async function loadHistory() {
        const res = await fetch(`/chat/history?friendId=${friendId()}&size=20`, { headers: { authorization: token() } });
        log('历史消息', JSON.stringify(await res.json()));
    }
</script>
</body>
</html>
```

- [ ] **Step 2: 启动应用**

前置：MySQL / Redis（192.168.100.101）可达，Task 1 的 SQL 已执行。

Run: `mvn spring-boot:run`
Expected: 启动成功，端口 8081。

- [ ] **Step 3: 登录两个测试用户拿 token**

新开一个 PowerShell 窗口执行：

```powershell
Invoke-RestMethod -Method Post "http://localhost:8081/user/code?phone=13686869696"
$t1 = (Invoke-RestMethod -Method Post "http://localhost:8081/user/login" -ContentType "application/json" -Body '{"phone":"13686869696","code":"898989"}').data
$t1

Invoke-RestMethod -Method Post "http://localhost:8081/user/code?phone=13838411438"
$t2 = (Invoke-RestMethod -Method Post "http://localhost:8081/user/login" -ContentType "application/json" -Body '{"phone":"13838411438","code":"898989"}').data
$t2
```

Expected: `$t1`、`$t2` 各输出一串 UUID（用户1 = 13686869696，用户2 = 13838411438）。

- [ ] **Step 4: 互相关注成为好友**

```powershell
Invoke-RestMethod -Method Put "http://localhost:8081/follow/2/true" -Headers @{ authorization = $t1 }
Invoke-RestMethod -Method Put "http://localhost:8081/follow/1/true" -Headers @{ authorization = $t2 }
```

Expected: 两次都返回 `success: True`。

- [ ] **Step 5: 双浏览器实时收发验证**

1. 浏览器 A 打开 `http://localhost:8081/chat-test.html`，token 填 `$t1`，对方 id 填 `2`，点「连接」→ 日志出现「连接成功」。
2. 无痕窗口 B 打开同一页面，token 填 `$t2`，对方 id 填 `1`，点「连接」。
3. A 输入消息点「发送」。

Expected:
- A 出现「发送回执」日志；
- B 出现「收到消息」日志，内容一致；
- 此时 A 点「拉好友列表」，`online` 为 true。

- [ ] **Step 6: 离线消息验证**

1. B 点「断开」（或直接关掉 B 窗口）。
2. A 再发一条消息。
3. B 重新打开测试页连接。

Expected: B 连接后自动出现该条「收到消息」日志（`/app/chat.sync` 推送的未读）。

- [ ] **Step 7: REST 接口验证**

```powershell
Invoke-RestMethod "http://localhost:8081/chat/history?friendId=2&size=20" -Headers @{ authorization = $t1 }
Invoke-RestMethod "http://localhost:8081/chat/unread" -Headers @{ authorization = $t2 }
Invoke-RestMethod -Method Put "http://localhost:8081/chat/read/1" -Headers @{ authorization = $t2 }
Invoke-RestMethod "http://localhost:8081/chat/unread" -Headers @{ authorization = $t2 }
```

Expected:
- history 返回 A 与 2 号的消息列表（id 倒序）；
- 第一次 unread 返回 B 的未读数（>0）；
- read 之后 unread 返回 0。

- [ ] **Step 8: 鉴权验证**

用错误 token 连接（测试页 token 填 `abc` 点连接）。

Expected: 连接失败，应用日志出现「WS握手被拒绝：token无效或已过期」。

- [ ] **Step 9: 最终全量构建**

Run: `mvn -q -DskipTests package`
Expected: BUILD SUCCESS。

---

## 完成后可选增强（不在本次范围）

1. **群聊**：建群表 + 群成员表，群消息发 `/topic/group/{groupId}`。
2. **集群部署**：SimpleBroker 换 `enableStompBrokerRelay`（RabbitMQ）或自建 Redis Pub/Sub 桥接，否则多节点用户互相收不到消息。
3. **已读回执/正在输入**：新增 `/app/chat.typing`、read receipt 推送。
4. **消息类型**：`type` 字段支持图片/语音，复用 UploadController。
5. **限流**：Redis 计数器限制单用户发送频率，防刷。
6. **前端工程化**：接入真实前端（Vite/React/Vue），STOMP.js 封装成 hook。
