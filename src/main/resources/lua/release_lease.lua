-- Graceful release of local remaining lease + cleanup of Redis Lease Registry
-- KEYS[1]: ad:bal:{advId}
-- KEYS[2]: ad:adv:spent:{bizDate}:{advId}
-- KEYS[3]: ad:camp:spent:{bizDate}:{campId}
-- KEYS[4]: ad:lease:hold:{bizDate}:{campId}
-- KEYS[5]: ad:lease:exp:{bizDate}
-- ARGV[1]: unusedMicros
-- ARGV[2]: nodeId
-- ARGV[3]: zsetMember

local unused = tonumber(ARGV[1])
local nodeId = ARGV[2]
local member = ARGV[3]

if nodeId and nodeId ~= '' then
    redis.call('HDEL', KEYS[4], nodeId)
end
if member and member ~= '' then
    redis.call('ZREM', KEYS[5], member)
end

if unused <= 0 then
    return 0
end

redis.call('INCRBY', KEYS[1], unused)

local advSpent = tonumber(redis.call('GET', KEYS[2]) or '0')
if advSpent >= unused then
    redis.call('DECRBY', KEYS[2], unused)
else
    redis.call('SET', KEYS[2], '0')
end

local campSpent = tonumber(redis.call('GET', KEYS[3]) or '0')
if campSpent >= unused then
    redis.call('DECRBY', KEYS[3], unused)
else
    redis.call('SET', KEYS[3], '0')
end

return unused
