# 黑马点评（hm-dianping）前端接口文档

> 版本：v1.0（2026-09-10）
> 适用后端：`hm-dianping` Spring Boot 2.6.2，端口 **8081**
> 说明：本文档覆盖当前后端**全部已实现接口** + **聊天模块规划接口**（后端按 `docs/superpowers/plans/2026-09-10-stomp-friend-chat.md` 实现后生效）。
> UI / 样式不在本文档范围。

---

## 目录

1. [联调环境与通用约定](#1-联调环境与通用约定)
2. [接口速查表](#2-接口速查表)
3. [用户模块](#3-用户模块)
4. [商铺模块](#4-商铺模块)
5. [优惠券模块](#5-优惠券模块)
6. [秒杀订单模块](#6-秒杀订单模块)
7. [探店笔记（Blog）模块](#7-探店笔记blog模块)
8. [评论模块](#8-评论模块)
9. [关注模块](#9-关注模块)
10. [文件上传模块](#10-文件上传模块)
11. [聊天模块（规划中，REST）](#11-聊天模块规划中rest)
12. [聊天模块（规划中，WebSocket STOMP）](#12-聊天模块规划中websocket-stomp)
13. [数据类型字典](#13-数据类型字典)
14. [测试账号与联调流程](#14-测试账号与联调流程)
15. [已知问题与坑（联调必读）](#15-已知问题与坑联调必读)
16. [待实现清单](#16-待实现清单)

---

## 1. 联调环境与通用约定

### 1.1 Base URL

| 项 | 值 |
|---|---|
| HTTP | `http://localhost:8081` |
| WebSocket（聊天，规划中） | `ws://localhost:8081/ws?token={token}` |
| 图片访问 | 由 Nginx 托管上传目录，返回的是相对路径（见 [10. 文件上传](#10-文件上传模块)） |

### 1.2 跨域（CORS）——重要

后端**没有配置 CORS**。前端本地开发（Vite/Webpack dev server）请使用**代理**，例如 Vite：

```js
// vite.config.js
export default {
  server: {
    proxy: {
      '/api': {
        target: 'http://localhost:8081',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, '')
      },
      '/ws': {
        target: 'ws://localhost:8081',
        ws: true
      }
    }
  }
}
```

所有请求走 `/api` 前缀，WebSocket 连接 `ws://localhost:{devPort}/ws?token=...`。

### 1.3 统一响应格式（Result）

除 401 外，所有接口返回 HTTP 200，包体固定为：

```json
{
  "success": true,
  "errorMsg": null,
  "data": {},
  "total": null
}
```

| 字段 | 类型 | 说明 |
|---|---|---|
| `success` | boolean | 业务是否成功，前端**必须以此判断**，不能只看 HTTP 200 |
| `errorMsg` | string \| 不存在 | 失败原因（如 `"库存不足"`、`"服务器异常"`） |
| `data` | any \| 不存在 | 业务数据，类型因接口而异（对象/数组/字符串/数字） |
| `total` | number \| 不存在 | 分页总数。**当前所有接口都未返回 total，分页请用「返回条数 < pageSize」判断到底** |

> 后端 Jackson 配置 `default-property-inclusion: non_null`：值为 null 的字段**不会出现在 JSON 里**，前端取值要兼容 undefined。

### 1.4 认证方式

- 登录接口返回 `token`（UUID 字符串），前端存 localStorage / Pinia 等。
- 后续所有**需要鉴权**的接口，请求头带：

```
authorization: {token}
```

- 后端在 Redis 存 `login:token:{token}`，有效期 **30 分钟滑动续期**（每次请求自动续命）。
- **未登录 / token 过期**：HTTP 状态码 **401，响应体为空**。前端 axios/fetch 拦截 401 → 跳登录页。
- 公开接口（无需 token）：`/user/code`、`/user/login`、`/blog/hot`、`/shop/**`、`/shop-type/**`、`/upload/**`、`/voucher/**`。
  - 公开接口**也建议带上 token**（有 token 就带），这样 `/blog/hot` 才能正确返回 `isLike` 字段。

### 1.5 其他约定

- 分页参数 `current` 从 **1** 开始。
- 各列表页 pageSize 见接口说明（Blog 列表 10 条/页，商铺按类型 5 条/页等）。
- 日期时间格式：ISO-8601，如 `"2022-01-11T16:04:00"`（无时区），前端直接 `new Date(str)` 或 dayjs 解析。
- 所有金额字段（`payValue`、`actualValue`）单位是**分**。
- 商铺 `score` 是 **实际评分 ×10**（如 45 = 4.5 分），展示时除以 10。
- Blog / Shop 的 `images` 字段是**逗号分隔的字符串**，前端 `split(',')` 后自行拼图片 URL。
- 业务异常（后端 RuntimeException）统一返回 `{"success":false,"errorMsg":"服务器异常"}`。

---

## 2. 接口速查表

### 现有接口（31 个）

| # | 方法 | 路径 | 鉴权 | 说明 |
|---|---|---|---|---|
| U1 | POST | `/user/code` | 否 | 发送手机验证码 |
| U2 | POST | `/user/login` | 否 | 登录，返回 token |
| U3 | POST | `/user/logout` | 是 | 退出登录 |
| U4 | GET | `/user/me` | 是 | 当前登录用户 |
| U5 | GET | `/user/info/{id}` | 是 | 用户详情（tb_user_info） |
| U6 | GET | `/user/{id}` | 是 | 查询用户基本信息 |
| U7 | POST | `/user/sign` | 是 | 每日签到 |
| U8 | GET | `/user/sign/count` | 是 | 连续签到天数 |
| S1 | GET | `/shop/{id}` | 否 | 商铺详情 |
| S2 | POST | `/shop` | 是 | 新增商铺 |
| S3 | PUT | `/shop` | 是 | 更新商铺 |
| S4 | GET | `/shop/of/type` | 否 | 按类型分页/按距离查商铺 |
| S5 | GET | `/shop/of/name` | 否 | 按名称搜索商铺 |
| T1 | GET | `/shop-type/list` | 否 | 商铺类型列表 |
| V1 | POST | `/voucher` | 否* | 新增普通优惠券 |
| V2 | POST | `/voucher/seckill` | 否* | 新增秒杀优惠券 |
| V3 | GET | `/voucher/list/{shopId}` | 否 | 商铺的优惠券列表 |
| O1 | POST | `/voucher-order/seckill/{id}` | 是 | 秒杀下单（异步） |
| B1 | POST | `/blog` | 是 | 发布探店笔记 |
| B2 | PUT | `/blog/like/{id}` | 是 | 点赞/取消点赞 |
| B3 | GET | `/blog/of/me` | 是 | 我的笔记（分页） |
| B4 | GET | `/blog/hot` | 否 | 热门笔记（分页） |
| B5 | GET | `/blog/{id}` | 是 | 笔记详情 |
| B6 | GET | `/blog/likes/{id}` | 是 | 笔记点赞用户 Top5 |
| B7 | GET | `/blog/of/user` | 是 | 指定用户的笔记（分页） |
| B8 | GET | `/blog/of/follow` | 是 | 关注流（滚动分页） |
| F1 | PUT | `/follow/{id}/{isFollow}` | 是 | 关注/取关 |
| F2 | GET | `/follow/or/not/{id}` | 是 | 是否已关注 |
| F3 | GET | `/follow/common/{id}` | 是 | 共同关注 |
| P1 | POST | `/upload/blog` | 否* | 上传图片 |
| P2 | GET | `/upload/blog/delete` | 否* | 删除图片 |

> 否*：接口本身公开，但属于管理/危险操作，前端不要暴露入口。

### 规划接口（聊天模块，后端实现后生效）

| # | 方法 | 路径 | 鉴权 | 说明 |
|---|---|---|---|---|
| C1 | GET | `/chat/friends` | 是 | 好友列表（互关） |
| C2 | GET | `/chat/history` | 是 | 历史消息 |
| C3 | PUT | `/chat/read/{friendId}` | 是 | 标记已读 |
| C4 | GET | `/chat/unread` | 是 | 未读总数 |
| W1 | WS | `ws://host/ws?token=` | token | STOMP 长连接 |

---

## 3. 用户模块

### U1. 发送手机验证码

- **方法/路径**：`POST /user/code`
- **鉴权**：否
- **请求参数**（query）：

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `phone` | string | 是 | 11 位手机号 |

- **响应**：

```json
{ "success": true }
```

- **说明**：
  - 开发环境**验证码固定为 `898989`**（写死在代码里，接口不会真的发短信）。
  - 验证码存 Redis，有效期 **2 分钟**。
  - 手机号格式不合法返回 `{"success":false,"errorMsg":"手机号格式无效~喵~"}`。

### U2. 登录

- **方法/路径**：`POST /user/login`
- **鉴权**：否
- **请求体**（JSON）：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `phone` | string | 是 | 手机号 |
| `code` | string | 是 | 验证码（固定 `898989`） |
| `password` | string | 否 | 当前后端未使用密码登录 |

```json
{ "phone": "13686869696", "code": "898989" }
```

- **响应 data**：`string`（token）

```json
{ "success": true, "data": "a1b2c3d4-e5f6-7890-abcd-ef1234567890" }
```

- **说明**：手机号不存在时后端会**自动注册**新用户（昵称 `user_随机串`），无独立注册接口。
- 失败：`验证码错误` / `手机号格式无效`。

### U3. 退出登录

- **方法/路径**：`POST /user/logout`
- **鉴权**：是
- **请求体**：无
- **响应**：`{ "success": true }`
- **说明（坑）**：后端删除的 key 取自 service 单例的实例字段，**不完全可靠**。前端退出时**务必清掉本地 token**，不要依赖此接口生效（详见 15.5）。

### U4. 获取当前登录用户

- **方法/路径**：`GET /user/me`
- **鉴权**：是
- **响应 data**：`UserDTO`

```json
{
  "success": true,
  "data": { "id": 1, "nickName": "小鱼同学", "icon": "/imgs/icons/kkjtbcr.jpg" }
}
```

### U5. 查询用户详情

- **方法/路径**：`GET /user/info/{id}`
- **鉴权**：是
- **路径参数**：`id` = 用户 id
- **响应 data**：`UserInfo`（`createTime`、`updateTime` 已被置空不会返回）；无记录时 `data` 不存在

```json
{
  "success": true,
  "data": {
    "userId": 1,
    "city": "上海",
    "introduce": "这个人很懒",
    "fans": 10,
    "followee": 5,
    "gender": true,
    "birthday": "2000-01-01",
    "credits": 100,
    "level": false
  }
}
```

### U6. 查询用户基本信息

- **方法/路径**：`GET /user/{id}`
- **鉴权**：是
- **响应 data**：`UserDTO`，用户不存在时 `data` 不存在

```json
{ "success": true, "data": { "id": 2, "nickName": "可可今天不吃肉", "icon": "/imgs/icons/kkjtbcr.jpg" } }
```

### U7. 每日签到

- **方法/路径**：`POST /user/sign`
- **鉴权**：是
- **请求体**：无
- **响应**：`{ "success": true }`（重复签到不报错）
- **说明**：按用户 + 月份存 Redis BitMap，1 次/天。

### U8. 连续签到天数

- **方法/路径**：`GET /user/sign/count`
- **鉴权**：是
- **响应 data**：`number`（本月截至今天的连续签到天数）

```json
{ "success": true, "data": 3 }
```

---

## 4. 商铺模块

### S1. 商铺详情

- **方法/路径**：`GET /shop/{id}`
- **鉴权**：否
- **路径参数**：`id` = 商铺 id
- **响应 data**：`Shop`

```json
{
  "success": true,
  "data": {
    "id": 1,
    "name": "102茶餐厅",
    "typeId": 1,
    "images": "/imgs/shops/1.jpg,/imgs/shops/2.jpg",
    "area": "陆家嘴",
    "address": "浦东新区陆家嘴环路1000号",
    "x": 121.5,
    "y": 31.24,
    "avgPrice": 80,
    "sold": 4215,
    "comments": 3035,
    "score": 47,
    "openHours": "10:00-22:00"
  }
}
```

- **说明**：走 Redis 缓存；不存在返回 `{"success":false,"errorMsg":"店铺不存在！"}`。

### S2. 新增商铺

- **方法/路径**：`POST /shop`
- **鉴权**：是
- **请求体**：`Shop`（不含 id）
- **响应 data**：`number`（新商铺 id）
- **说明**：管理端接口，普通前端页面不用。

### S3. 更新商铺

- **方法/路径**：`PUT /shop`
- **鉴权**：是
- **请求体**：`Shop`（**必须带 id**）
- **响应**：`{ "success": true }`
- **说明**：更新后自动删缓存。

### S4. 按类型查商铺 / 附近商铺

- **方法/路径**：`GET /shop/of/type`
- **鉴权**：否
- **请求参数**（query）：

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `typeId` | number | 是 | 商铺类型 id |
| `current` | number | 否 | 页码，默认 1 |
| `x` | number | 否 | 经度（传 x 必须同时传 y） |
| `y` | number | 否 | 纬度 |

- **响应 data**：`Shop[]`

```json
{
  "success": true,
  "data": [
    { "id": 1, "name": "102茶餐厅", "avgPrice": 80, "score": 47, "images": "...", "distance": 1234.5 }
  ]
}
```

- **说明**：
  - **不传 x/y**：普通分页，每页 **5** 条，返回的 `Shop` 无 `distance`。
  - **传 x/y**：Redis GEO 查询半径 5km 内按距离升序，每页 5 条，`distance` 单位**米**（Double）。
  - 没有下一页时 `data` 为 `[]`；理论上可能返回 `data` 不存在（代码分支），前端按空数组处理。

### S5. 按名称搜索商铺

- **方法/路径**：`GET /shop/of/name`
- **鉴权**：否
- **请求参数**：

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `name` | string | 否 | 名称关键字（模糊匹配），不传则查全部 |
| `current` | number | 否 | 页码，默认 1 |

- **响应 data**：`Shop[]`，每页 **10** 条，无 total。

### T1. 商铺类型列表

- **方法/路径**：`GET /shop-type/list`
- **鉴权**：否
- **响应 data**：`ShopType[]`（按 sort 升序）

```json
{
  "success": true,
  "data": [ { "id": 1, "name": "美食", "icon": "/types/ms.png", "sort": 1 } ]
}
```

---

## 5. 优惠券模块

### V1. 新增普通优惠券

- **方法/路径**：`POST /voucher`
- **鉴权**：否（管理端接口，前端不暴露）
- **请求体**：`Voucher`（`shopId`、`title`、`subTitle`、`rules`、`payValue`、`actualValue`、`type`）
- **响应 data**：`number`（优惠券 id）

### V2. 新增秒杀优惠券

- **方法/路径**：`POST /voucher/seckill`
- **鉴权**：否（管理端接口）
- **请求体**：`Voucher`，额外带 `stock`、`beginTime`、`endTime`
- **响应 data**：`number`（优惠券 id）
- **说明**：同时写入 Redis 库存 `seckill:stock:{voucherId}`。

### V3. 商铺优惠券列表

- **方法/路径**：`GET /voucher/list/{shopId}`
- **鉴权**：否
- **响应 data**：`Voucher[]`（只返回 `status=1` 的上架券）

```json
{
  "success": true,
  "data": [
    {
      "id": 2,
      "shopId": 1,
      "title": "50元代金券",
      "subTitle": "周一至周五可用",
      "rules": "全场通用\\n不可叠加",
      "payValue": 4750,
      "actualValue": 5000,
      "type": 1,
      "stock": 100,
      "beginTime": "2022-01-01T00:00:00",
      "endTime": "2022-12-31T23:59:59"
    }
  ]
}
```

- **说明**：`type=0` 普通券、`type=1` 秒杀券；`payValue`/`actualValue` 单位分。

---

## 6. 秒杀订单模块

### O1. 秒杀下单

- **方法/路径**：`POST /voucher-order/seckill/{id}`
- **鉴权**：是
- **路径参数**：`id` = 秒杀优惠券 id（tb_voucher.id）
- **请求体**：无
- **响应**：

```json
{ "success": true }
```

- **失败情况**：

| errorMsg | 含义 |
|---|---|
| `库存不足` | 已售罄 |
| `不能重复下单` | 该用户已抢过 |

- **说明（重要）**：
  - 这是**异步下单**：Redis Lua 扣库存 + 写入 Stream 消息队列后立即返回 `success`，订单由后台消费者线程落库。
  - `success=true` 只代表**抢购资格已拿到**，不代表订单已创建；前端可提示「抢购成功，订单处理中」。
  - 没有「查询我的订单列表」接口（后端未实现）。

---

## 7. 探店笔记（Blog）模块

### B1. 发布探店笔记

- **方法/路径**：`POST /blog`
- **鉴权**：是
- **请求体**：`Blog`

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `shopId` | number | 是 | 关联商铺 id |
| `title` | string | 是 | 标题 |
| `images` | string | 是 | 图片路径，**逗号分隔**，最多 9 张（先调 P1 上传拿路径） |
| `content` | string | 是 | 文字内容 |

```json
{ "shopId": 1, "title": "探店102茶餐厅", "images": "/blogs/1/2/a.jpg,/blogs/1/2/b.jpg", "content": "环境不错" }
```

- **响应 data**：`number`（新笔记 id）
- **说明**：发布后会给粉丝推送 Feed（存在后端 bug，见 15.6）。

### B2. 点赞 / 取消点赞

- **方法/路径**：`PUT /blog/like/{id}`
- **鉴权**：是
- **路径参数**：`id` = 笔记 id
- **响应**：`{ "success": true }`
- **说明**：**切换式**——已赞则取消，未赞则点赞。前端调用后重新拉详情刷新 `liked`/`isLike`。

### B3. 我的笔记（分页）

- **方法/路径**：`GET /blog/of/me`
- **鉴权**：是
- **请求参数**：`current`（页码，默认 1）
- **响应 data**：`Blog[]`，每页 **10** 条
- **说明**：返回的是**裸 Blog**，不带 `name`/`icon`/`isLike`，前端如需头像昵称需另调 U6。

### B4. 热门笔记（分页）

- **方法/路径**：`GET /blog/hot`
- **鉴权**：否（带 token 更好）
- **请求参数**：`current`（页码，默认 1）
- **响应 data**：`Blog[]`，按 `liked` 降序，每页 **10** 条
- **说明**：每条带 `name`、`icon`；带 token 请求时带 `isLike`（是否已赞），不带 token 时 `isLike` 不返回。

### B5. 笔记详情

- **方法/路径**：`GET /blog/{id}`
- **鉴权**：是
- **响应 data**：`Blog`（带 `name`、`icon`、`isLike`）
- **失败**：`{"success":false,"errorMsg":"笔记不存在"}`

### B6. 笔记点赞用户 Top5

- **方法/路径**：`GET /blog/likes/{id}`
- **鉴权**：是
- **响应 data**：`UserDTO[]`（按点赞时间倒序，最多 5 个）

```json
{ "success": true, "data": [ { "id": 5, "nickName": "可爱多", "icon": "..." } ] }
```

### B7. 指定用户的笔记（分页）

- **方法/路径**：`GET /blog/of/user`
- **鉴权**：是
- **请求参数**：

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `id` | number | 是 | 目标用户 id |
| `current` | number | 否 | 页码，默认 1 |

- **响应 data**：`Blog[]`，每页 **10** 条，**裸数据**（无 name/icon/isLike）。

### B8. 关注流（滚动分页）

- **方法/路径**：`GET /blog/of/follow`
- **鉴权**：是
- **请求参数**：

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `lastId` | number | 是 | 第一页传**当前时间戳**（`Date.now()`），后续传上一页返回的 `minTime` |
| `offset` | number | 否 | 第一页传 0，后续传上一页返回的 `offset` |

- **响应 data**：`ScrollResult`

```json
{
  "success": true,
  "data": {
    "list": [ { "id": 10, "title": "...", "name": "...", "icon": "...", "isLike": false } ],
    "minTime": 1641890800000,
    "offset": 1
  }
}
```

- **说明（坑）**：没有更多数据时，后端返回的是**字符串**：

```json
{ "success": true, "data": "你关注的用户没有发博客！" }
```

  前端需判断 `typeof data === 'string'` 视为「没有更多」。
- 分页逻辑：把 `minTime` 当下一页的 `lastId`、`offset` 当下一页的 `offset` 传回；`list` 为空即到底。

---

## 8. 评论模块

`BlogCommentsController` 当前是**空壳，没有任何接口**（表 `tb_blog_comments` 存在）。

前端笔记详情页的「评论列表 / 发评论」功能**后端未实现**，需后端补齐后再更新本文档。

---

## 9. 关注模块

> 关注是单向的；**好友 = 双向关注（互关）**，聊天模块基于此判定。

### F1. 关注 / 取关

- **方法/路径**：`PUT /follow/{id}/{isFollow}`
- **鉴权**：是
- **路径参数**：

| 参数 | 类型 | 说明 |
|---|---|---|
| `id` | number | 要关注/取关的**用户 id** |
| `isFollow` | boolean | `true` 关注，`false` 取关 |

- **响应**：`{ "success": true }`

### F2. 是否已关注

- **方法/路径**：`GET /follow/or/not/{id}`
- **鉴权**：是
- **响应 data**：`boolean`

```json
{ "success": true, "data": true }
```

### F3. 共同关注

- **方法/路径**：`GET /follow/common/{id}`
- **鉴权**：是
- **路径参数**：`id` = 对方用户 id
- **响应 data**：`UserDTO[]`（我和 ta 共同关注的人）

---

## 10. 文件上传模块

### P1. 上传图片

- **方法/路径**：`POST /upload/blog`
- **鉴权**：否*
- **Content-Type**：`multipart/form-data`
- **表单字段**：`file`（图片文件）
- **响应 data**：`string`（相对文件名）

```json
{ "success": true, "data": "/blogs/10/3/0f8fad5b-d9cb-469f-a165-70867728950e.jpg" }
```

- **说明**：
  - 上传目录是后端硬编码 Windows 路径（`SystemConstants.IMAGE_UPLOAD_DIR`），由 Nginx 托管。
  - 前端展示图片的完整 URL 取决于 Nginx 部署，形如：`http://{nginx-host}/imgs` + 返回的文件名，例如 `http://localhost:8082/imgs/blogs/10/3/xxx.jpg`（本机 Nginx 监听 8082，前端 dev 代理 `/imgs` 已指向它）。
  - **联调前请和后端确认 Nginx 地址**；如果本地没起 Nginx，图片会 404。
  - 上传失败返回 `{"success":false,"errorMsg":"服务器异常"}`。

### P2. 删除图片

- **方法/路径**：`GET /upload/blog/delete`
- **鉴权**：否*
- **请求参数**：`name` = 文件名（P1 返回的路径）
- **响应**：`{ "success": true }`

---

## 11. 聊天模块（规划中，REST）

> 后端实现计划见 `docs/superpowers/plans/2026-09-10-stomp-friend-chat.md`，实现前这些接口是 404。

### C1. 好友列表

- **方法/路径**：`GET /chat/friends`
- **鉴权**：是
- **响应 data**：`ChatFriendDTO[]`

```json
{
  "success": true,
  "data": [
    { "id": 2, "nickName": "可可今天不吃肉", "icon": "/imgs/icons/kkjtbcr.jpg", "online": true, "unread": 3 }
  ]
}
```

- **说明**：好友 = 互相关注；`online` 由服务端在线注册表判定；`unread` 是该好友发给我的未读数。

### C2. 历史消息（游标分页）

- **方法/路径**：`GET /chat/history`
- **鉴权**：是
- **请求参数**：

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `friendId` | number | 是 | 对方用户 id |
| `lastId` | number | 否 | 游标：传当前列表**最旧一条的 id**，不传取最新一页 |
| `size` | number | 否 | 每页条数，默认 20，最大 100 |

- **响应 data**：`ChatMessageDTO[]`，**按 id 倒序**（新的在前）

```json
{
  "success": true,
  "data": [
    { "id": 123456789012345678, "fromId": 1, "toId": 2, "content": "在吗", "createTime": "2026-09-10T12:00:00" }
  ]
}
```

- **说明**：消息 id 是雪花式 Long，**超过 JS Number 安全整数范围，前端必须用 string 或 BigInt 处理**（JSON.parse 会精度丢失，建议后端序列化为字符串——联调时确认）。

### C3. 标记已读

- **方法/路径**：`PUT /chat/read/{friendId}`
- **鉴权**：是
- **路径参数**：`friendId` = 对方用户 id（把 ta 发给我的未读全部置已读）
- **响应**：`{ "success": true }`

### C4. 未读总数

- **方法/路径**：`GET /chat/unread`
- **鉴权**：是
- **响应 data**：`number`

```json
{ "success": true, "data": 5 }
```

---

## 12. 聊天模块（规划中，WebSocket STOMP）

### 12.1 连接

```
ws://localhost:8081/ws?token={登录token}
```

- 使用 **STOMP over WebSocket**（不是裸 WebSocket），推荐 `@stomp/stompjs` v7。
- 鉴权在握手阶段完成：token 无效 / 过期直接连接失败（后端日志「WS握手被拒绝」）。
- 心跳：服务端配置 10s / 10s，客户端设置 `heartbeatIncoming: 10000, heartbeatOutgoing: 10000`。
- 断线重连：客户端设置 `reconnectDelay: 5000`；**重连成功后要重新订阅并调用同步**。

### 12.2 订阅（Server → Client）

| destination | 用途 | 载荷 |
|---|---|---|
| `/user/queue/messages` | 收到新消息 / 离线未读推送 | `ChatMessageDTO` |
| `/user/queue/ack` | 自己发送成功的回执 | `ChatMessageDTO` + `tempId` |
| `/user/queue/errors` | 业务错误（非好友、内容超长等） | 字符串 |

### 12.3 发送（Client → Server）

| destination | 用途 | 载荷 |
|---|---|---|
| `/app/chat.send` | 发消息 | `{"toId": 2, "content": "你好", "tempId": "c-1"}` |
| `/app/chat.sync` | 连接后拉离线未读（订阅完成后调用一次） | 空 |

- `tempId`：前端自生成的临时 id（如时间戳），用于把乐观渲染的「发送中」气泡替换为服务端回执消息。

### 12.4 完整交互时序

```
1. 连接 ws://.../ws?token=xxx
2. 连接成功 → 订阅 /user/queue/messages、/user/queue/ack、/user/queue/errors
3. 发布 /app/chat.sync（拉取离线未读，服务端逐条推到 messages）
4. 发消息：发布 /app/chat.send {toId, content, tempId}
   ├─ 服务端落库
   ├─ 推给对方 /user/queue/messages
   ├─ 回自己 /user/queue/ack（带 tempId）
   └─ 失败则回自己 /user/queue/errors（字符串错误信息）
5. 打开与某人的会话时调 C3 标记已读
6. 心跳自动维持；断线自动重连（重连后回到第 2 步）
```

### 12.5 前端参考代码（stompjs v7）

```js
import { Client } from '@stomp/stompjs';

const client = new Client({
  brokerURL: `ws://localhost:8081/ws?token=${encodeURIComponent(token)}`,
  reconnectDelay: 5000,
  heartbeatIncoming: 10000,
  heartbeatOutgoing: 10000,
  onConnect: () => {
    client.subscribe('/user/queue/messages', frame => onMessage(JSON.parse(frame.body)));
    client.subscribe('/user/queue/ack', frame => onAck(JSON.parse(frame.body)));
    client.subscribe('/user/queue/errors', frame => onError(frame.body));
    client.publish({ destination: '/app/chat.sync', body: '{}' });
  },
  onStompError: frame => console.error('STOMP error', frame.headers['message']),
});

client.activate();

function sendChat(toId, content, tempId) {
  client.publish({
    destination: '/app/chat.send',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ toId, content, tempId }),
  });
}
```

---

## 13. 数据类型字典

### Result

| 字段 | 类型 | 说明 |
|---|---|---|
| `success` | boolean | 是否成功 |
| `errorMsg` | string? | 错误信息 |
| `data` | any? | 业务数据 |
| `total` | number? | 分页总数（当前未使用） |

### UserDTO

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number | 用户 id |
| `nickName` | string | 昵称 |
| `icon` | string | 头像路径 |

### UserInfo

| 字段 | 类型 | 说明 |
|---|---|---|
| `userId` | number | 用户 id |
| `city` | string | 城市 |
| `introduce` | string | 个人介绍 |
| `fans` | number | 粉丝数 |
| `followee` | number | 关注数 |
| `gender` | boolean | 0 男 1 女 |
| `birthday` | string(date) | 生日 |
| `credits` | number | 积分 |
| `level` | boolean | 会员等级 |

### Shop

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number | 商铺 id |
| `name` | string | 名称 |
| `typeId` | number | 类型 id |
| `images` | string | 图片，逗号分隔 |
| `area` | string | 商圈 |
| `address` | string | 地址 |
| `x` / `y` | number | 经纬度 |
| `avgPrice` | number | 人均（元） |
| `sold` | number | 销量 |
| `comments` | number | 评论数 |
| `score` | number | 评分 ×10（47 = 4.7 分） |
| `openHours` | string | 营业时间 |
| `distance` | number? | 距离（米），仅 S4 带坐标查询时返回 |

### ShopType

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number | 类型 id |
| `name` | string | 类型名 |
| `icon` | string | 图标 |
| `sort` | number | 排序 |

### Blog

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number | 笔记 id |
| `shopId` | number | 关联商铺 id |
| `userId` | number | 作者 id |
| `title` | string | 标题 |
| `images` | string | 图片，逗号分隔 |
| `content` | string | 正文 |
| `liked` | number | 点赞数 |
| `comments` | number | 评论数 |
| `createTime` / `updateTime` | string | 时间 |
| `name` | string? | 作者昵称（部分接口返回） |
| `icon` | string? | 作者头像（部分接口返回） |
| `isLike` | boolean? | 当前用户是否已赞（部分接口返回） |

### Voucher

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number | 券 id |
| `shopId` | number | 商铺 id |
| `title` / `subTitle` | string | 标题/副标题 |
| `rules` | string | 使用规则 |
| `payValue` | number | 支付金额（分） |
| `actualValue` | number | 抵扣金额（分） |
| `type` | number | 0 普通 1 秒杀 |
| `status` | number | 1 上架 |
| `stock` | number? | 库存（列表接口返回） |
| `beginTime` / `endTime` | string? | 秒杀起止时间（列表接口返回） |

### ScrollResult

| 字段 | 类型 | 说明 |
|---|---|---|
| `list` | array | 数据列表 |
| `minTime` | number | 下一页游标（时间戳） |
| `offset` | number | 下一页偏移 |

### ChatMessageDTO（规划）

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number/string | 消息 id（Long，前端建议按字符串处理） |
| `fromId` | number | 发送者 |
| `toId` | number | 接收者 |
| `content` | string | 内容 |
| `createTime` | string | 发送时间 |
| `tempId` | string? | 仅 ACK 消息带，对应发送时的临时 id |

### ChatFriendDTO（规划）

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | number | 好友用户 id |
| `nickName` | string | 昵称 |
| `icon` | string | 头像 |
| `online` | boolean | 是否在线 |
| `unread` | number | 未读数 |

---

## 14. 测试账号与联调流程

### 14.1 内置测试用户（tb_user 种子数据）

| 用户 id | 手机号 | 昵称 |
|---|---|---|
| 1 | 13686869696 | 小鱼同学 |
| 2 | 13838411438 | 可可今天不吃肉 |
| 5 | 13456789001 | 可爱多 |

> 登录任意未注册手机号会自动创建新用户。

### 14.2 获取 token（联调第一步）

```powershell
# 1. 发验证码（固定 898989）
Invoke-RestMethod -Method Post "http://localhost:8081/user/code?phone=13686869696"

# 2. 登录拿 token
$t1 = (Invoke-RestMethod -Method Post "http://localhost:8081/user/login" `
  -ContentType "application/json" -Body '{"phone":"13686869696","code":"898989"}').data
$t1
```

### 14.3 互关成为好友（聊天功能前置）

```powershell
Invoke-RestMethod -Method Put "http://localhost:8081/follow/2/true" -Headers @{ authorization = $t1 }
# 用用户2的 token 反向关注用户1
```

### 14.4 建议的联调顺序

1. 登录 → `/user/me` → 头像昵称能显示
2. 商铺类型 `/shop-type/list` → 商铺列表 `/shop/of/type` → 商铺详情 `/shop/{id}`
3. 热门笔记 `/blog/hot` → 笔记详情 `/blog/{id}` → 点赞 `/blog/like/{id}`
4. 上传图片 → 发布笔记 `/blog` → 我的笔记 `/blog/of/me`
5. 关注 `/follow/...` → 关注流 `/blog/of/follow`
6. 优惠券列表 `/voucher/list/{shopId}` → 秒杀 `/voucher-order/seckill/{id}`
7. 聊天：互关 → WS 连接 → 实时收发 → 离线消息 → 历史/未读/已读

---

## 15. 已知问题与坑（联调必读）

### 15.1 未登录返回 401 且响应体为空

前端拦截器要处理：HTTP 401 → 清 token → 跳登录。不要试图解析 body。

### 15.2 没有 CORS 配置

本地前端必须用代理（见 1.2），不要直接 `fetch('http://localhost:8081/...')` 跨域。

### 15.3 分页没有 total

所有分页接口只返回当前页数组，没有总数。到底判断：`list.length < pageSize`。

### 15.4 验证码写死

`898989`，且登录时手机号不存在会**自动注册**。前端不需要注册页。

### 15.5 退出登录不可靠

后端 `UserServiceImpl.login_key` 是单例实例字段（非线程安全），`/user/logout` 删的可能不是当前用户的 token。**前端退出以清本地 token 为准**。

### 15.6 关注流 Feed 推送有 bug

发布笔记时后端用 `follow.getId()`（关注记录主键）而不是粉丝 `userId` 作为 feed key，导致粉丝可能收不到新笔记。表现为 `/blog/of/follow` 经常空。需后端修复，前端先按空态处理。

### 15.7 关注流空数据返回字符串

`/blog/of/follow` 无数据时 `data` 是字符串 `"你关注的用户没有发博客！"`，不是 `[]`。前端要判类型。

### 15.8 部分列表接口不返回作者信息

`/blog/of/me`、`/blog/of/user` 返回裸 Blog（无 `name`/`icon`/`isLike`）；`/blog/hot`、`/blog/{id}` 才有。前端按需组合。

### 15.9 秒杀是异步的

`success=true` ≠ 下单成功，只代表进入队列。无订单查询接口。

### 15.10 聊天消息 id 精度

消息 id 是 Long（19 位左右），**超过 JS `Number.MAX_SAFE_INTEGER`**。JSON 反序列化会丢精度，建议：
- 联调时确认后端是否已把 `ChatMessageDTO.id` 序列化为字符串；
- 若未处理，前端用 `json-bigint` 或在后端加 `@JsonSerialize(using = ToStringSerializer.class)`。

### 15.11 图片依赖 Nginx

上传接口只返回相对路径，图片能否显示取决于 Nginx 是否部署并指向后端的 `IMAGE_UPLOAD_DIR`（Windows 硬编码路径）。联调前确认。

### 15.12 危险接口公开

`/voucher/**`、`/upload/**` 未鉴权，`GET /upload/blog/delete` 可直接删图。前端不要暴露这些入口。

---

## 16. 待实现清单

| 模块 | 状态 | 备注 |
|---|---|---|
| 聊天（WebSocket + REST） | 规划完成，待后端实现 | 按 `docs/superpowers/plans/2026-09-10-stomp-friend-chat.md` 实施后，第 11、12 章接口生效 |
| 笔记评论（列表/发布） | 未实现 | `BlogCommentsController` 为空壳 |
| 我的订单列表 | 未实现 | 秒杀后无法查订单 |
| 用户详情编辑 | 未实现 | 无更新昵称/头像/资料的接口 |
| 退出登录 | 有 bug | 见 15.5 |
| 关注流 Feed 推送 | 有 bug | 见 15.6 |
