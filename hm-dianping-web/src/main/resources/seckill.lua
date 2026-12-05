-- 1.参数列表
local voucherId = ARGV[1]
local userId = ARGV[2]
local orderId = ARGV[3]

-- 2.数据key
local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId

-- 3.脚本业务
-- 3.1.获取库存
local stock = redis.call('get', stockKey)

-- 3.2.判断库存是否存在且充足
if (stock == false or stock == nil or tonumber(stock) <= 0) then
    -- 库存不足，返回1
    return 1
end

-- 3.3.判断用户是否下单
if(redis.call('sismember', orderKey, userId) == 1) then
    -- 重复下单，返回2
    return 2
end

-- 3.4.扣库存
redis.call('incrby', stockKey, -1)

-- 3.5.下单（保存用户）
redis.call('sadd', orderKey, userId)

-- 3.6.发送消息到队列
redis.call('xadd', 'stream.orders', '*', 'userId', userId, 'voucherId', voucherId, 'id', orderId)

return 0