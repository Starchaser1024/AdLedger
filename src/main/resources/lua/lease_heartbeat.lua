-- AdLedger v4.0: Single-Slot ({adv:<advId>}) Lease Heartbeat with Explicit Fencing vs Clean-Drain Disambiguation
-- KEYS[1]: ad:{adv:<advId>}:lease:hold:<bizDate>:<campId>
-- KEYS[2]: ad:{adv:<advId>}:lease:exp:<bizDate>
-- KEYS[3]: ad:{adv:<advId>}:lease:fenced:<bizDate>:<campId>:<nodeId>
-- ARGV[1]: nodeId
-- ARGV[2]: expectedEpoch
-- ARGV[3]: newExpireAtMs
-- ARGV[4]: zsetMember ("<advId>:<campId>:<nodeId>")

local nodeId = ARGV[1]
local expectedEpoch = tonumber(ARGV[2]) or 0
local newExpireAt = tonumber(ARGV[3])
local member = ARGV[4]

local maxFenced = tonumber(redis.call('GET', KEYS[3]) or '0')
if expectedEpoch > 0 and expectedEpoch <= maxFenced then
    return {-1, 0, 'FENCED_BY_REAPER'}
end

local curVal = redis.call('HGET', KEYS[1], nodeId)
if not curVal then
    -- Not fenced: `claim_lease_settlement.lua` cleanly settled 100% of our in-flight clicks!
    redis.call('ZREM', KEYS[2], member)
    return {1, 0, 'DRAINED_CLEAN'}
end

local sep = string.find(curVal, ':')
local held = tonumber(string.sub(curVal, 1, sep - 1)) or 0
local actualEpoch = tonumber(string.sub(curVal, sep + 1)) or 0

if actualEpoch ~= expectedEpoch then
    return {-2, 0, 'FENCED_EPOCH_MISMATCH'}
end

if held <= 0 then
    redis.call('HDEL', KEYS[1], nodeId)
    redis.call('ZREM', KEYS[2], member)
    return {1, 0, 'DRAINED_CLEAN'}
end

redis.call('ZADD', KEYS[2], newExpireAt, member)
return {1, held, 'HEARTBEAT_OK'}
