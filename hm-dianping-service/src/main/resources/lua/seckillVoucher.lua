-- KEYS[4] seckill:outbox
-- ARGV[10] messageId 消息唯一 id（Outbox 用）
-- KEYS[1] seckill:stock:{voucherId}
-- KEYS[2] seckill:user:{voucherId}
-- KEYS[3] seckill:trace:log:{voucherId}
-- ARGV[1] voucherId
-- ARGV[2] userId
-- ARGV[3] beginTime (epoch ms)
-- ARGV[4] endTime   (epoch ms)
-- ARGV[5] status    1 上架 2 下架 3 过期
-- ARGV[6] orderId
-- ARGV[7] traceId
-- ARGV[8] logType   -1 扣减
-- ARGV[9] ttlSeconds 流水/用户集合的过期秒数

local stockKey = KEYS[1]
local userKey  = KEYS[2]
local traceKey = KEYS[3]

local voucherId = ARGV[1]
local userId    = ARGV[2]
local beginTime = tonumber(ARGV[3])
local endTime   = tonumber(ARGV[4])
local status    = tonumber(ARGV[5])
local orderId   = ARGV[6]
local traceId   = ARGV[7]
local logType   = tonumber(ARGV[8])
local ttlSeconds = tonumber(ARGV[9])
local outboxKey = KEYS[4]
local messageId = ARGV[10]
-- 用 Redis 自己的时间，避免多台机器时钟不一致
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if now < beginTime then
    return cjson.encode({ code = 10003 })   -- 未开始
end
if now > endTime then
    return cjson.encode({ code = 10004 })   -- 已结束
end
if status == 2 then
    return cjson.encode({ code = 10009 })   -- 已下架
end
if status == 3 then
    return cjson.encode({ code = 10010 })   -- 已过期
end

local stock = redis.call('get', stockKey)
if not stock then
    return cjson.encode({ code = 10008 })   -- 库存未加载，调用方去 loadVoucherStock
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

-- 用户集合只在第一次创建时设 TTL，之后不续期
if ttlSeconds and ttlSeconds > 0 and redis.call('ttl', userKey) < 0 then
    redis.call('expire', userKey, ttlSeconds)
end

-- 写流水：出问题时的唯一线索
local t2 = redis.call('TIME')
local logTs = tonumber(t2[1]) * 1000 + math.floor(tonumber(t2[2]) / 1000)
local entry = cjson.encode({
    logType   = logType,
    ts        = logTs,
    orderId   = orderId,
    traceId   = traceId,
    userId    = userId,
    voucherId = voucherId,
    beforeQty = beforeQty,
    changeQty = changeQty,
    afterQty  = afterQty
})
redis.call('hset', traceKey, traceId, entry)
if ttlSeconds and ttlSeconds > 0 then
    redis.call('expire', traceKey, ttlSeconds)
end

-- 写 Outbox：和扣减在同一个 Lua 里原子完成，Java 进程崩了消息也不丢
local outboxPayload = cjson.encode({
    messageId    = messageId,
    userId       = userId,
    voucherId    = voucherId,
    orderId      = orderId,
    traceId      = traceId,
    beforeQty    = beforeQty,
    changeQty    = changeQty,
    afterQty     = afterQty,
    producerTime = now,
    autoIssue    = false
})
redis.call('xadd', outboxKey, '*', 'payload', outboxPayload)


return cjson.encode({
    code = 0,
    beforeQty = beforeQty,
    deductQty = changeQty,
    afterQty = afterQty
})