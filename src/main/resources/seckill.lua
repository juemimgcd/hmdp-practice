-- KEYS: stock, buyers, order stream, activity window
-- ARGV: voucher id, user id, order id
local window = redis.call('HMGET', KEYS[4], 'begin', 'end')
if not window[1] then return 3 end
local now = tonumber(redis.call('TIME')[1])
if now < tonumber(window[1]) then return 4 end
if now >= tonumber(window[2]) then return 5 end

local stock = redis.call('GET', KEYS[1])
if not stock or tonumber(stock) <= 0 then return 1 end
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then return 2 end

redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[2])
redis.call('XADD', KEYS[3], '*', 'userId', ARGV[2], 'voucherId', ARGV[1], 'id', ARGV[3])
return 0