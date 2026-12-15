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

local voucherId  = ARGV[1]
local userId     = ARGV[2]
local orderId    = ARGV[3]
local removeUser = tonumber(ARGV[4])
local traceId    = ARGV[5]
local logType    = tonumber(ARGV[6])
local beforeQty  = tonumber(ARGV[7])
local changeQty  = tonumber(ARGV[8])
local afterQty   = tonumber(ARGV[9])

-- 关键：不是 incrby +1，而是删掉库存 key，下次从 DB 重新加载
-- DEL 对不存在的 key 是安全的，所以这里不提前 return（保证后面的 srem 一定执行）
redis.call('del', stockKey)

if removeUser == 1 then
    redis.call('srem', userKey, userId)
end

local t = redis.call('TIME')
local ts = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local entry = cjson.encode({
    logType   = logType,
    ts        = ts,
    orderId   = orderId,
    traceId   = traceId,
    userId    = userId,
    voucherId = voucherId,
    beforeQty = beforeQty,
    changeQty = changeQty,
    afterQty  = afterQty
})
redis.call('hset', traceKey, traceId, entry)
return 0