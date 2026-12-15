-- Heartbeat & consumed-offset ack with Fencing Token (leaseEpoch) validation
-- KEYS[1]: ad:lease:hold:{bizDate}:{campId}
-- KEYS[2]: ad:lease:exp:{bizDate}
-- ARGV[1]: nodeId
-- ARGV[2]: consumedDeltaMicros (how much of the held lease this node already billed locally)
-- ARGV[3]: expectedEpoch
-- ARGV[4]: newExpireAtMs
-- ARGV[5]: zsetMember ("{advId}:{campId}:{nodeId}")

local nodeId = ARGV[1]
local consumedDelta = tonumber(ARGV[2])
local expectedEpoch = tonumber(ARGV[3])
local newExpireAt = tonumber(ARGV[4])
local member = ARGV[5]

local curVal = redis.call('HGET', KEYS[1], nodeId)
if not curVal then
    -- Lease was already reaped after node freeze/GC pause -> FENCE THIS STALE NODE!
    return {-1, 0, 'FENCED_MISSING'}
end

local sep = string.find(curVal, ':')
local held = tonumber(string.sub(curVal, 1, sep - 1)) or 0
local actualEpoch = tonumber(string.sub(curVal, sep + 1)) or 0

if actualEpoch ~= expectedEpoch then
    return {-2, 0, 'FENCED_EPOCH_MISMATCH'}
end

local nextHeld = held - consumedDelta
if nextHeld <= 0 then
    redis.call('HDEL', KEYS[1], nodeId)
    redis.call('ZREM', KEYS[2], member)
    return {1, 0, 'ACKED_EMPTY'}
end

redis.call('HSET', KEYS[1], nodeId, tostring(nextHeld) .. ':' .. tostring(actualEpoch))
redis.call('ZADD', KEYS[2], newExpireAt, member)
return {1, nextHeld, 'HEARTBEAT_OK'}
