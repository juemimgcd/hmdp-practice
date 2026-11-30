local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 then return 0 end
local entry = redis.call('XRANGE', KEYS[1], ARGV[2], ARGV[2])
if #entry == 0 then
-- Stream retention removed the payload; no buyer or stock can be safely identified.
	redis.call('XADD', KEYS[2], '*', 'sourceId', ARGV[2], 'reason', 'SOURCE_ENTRY_MISSING')
	return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
end
local fields = entry[1][2]
redis.call('XADD', KEYS[2], '*', 'sourceId', ARGV[2], 'reason', ARGV[3], unpack(fields))
if ARGV[3] ~= 'INVALID_ORDER' then
	local released = redis.call('SREM', KEYS[3], ARGV[4])
	if released == 1 and ARGV[3] == 'DB_CONSTRAINT' and redis.call('EXISTS', KEYS[4]) == 1 then
		redis.call('INCR', KEYS[4])
	end
end
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])