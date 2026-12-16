-- KEYS[1] seckill:access:token:{voucherId}:userId
-- ARGV[1] 客户端传来的 token
local val = redis.call('get', KEYS[1])
if val == ARGV[1] then
    return redis.call('del', KEYS[1])   -- 原子“比较并删除”，天然防重放
end
return 0