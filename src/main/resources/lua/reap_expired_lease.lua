-- Dead-node lease reaper: atomically reclaims expired un-acked lease quota & bumps fenced epoch
-- KEYS[1]: ad:lease:exp:{bizDate}
-- KEYS[2]: ad:lease:hold:{bizDate}:{campId}
-- KEYS[3]: ad:lease:fenced:{bizDate}:{campId}:{nodeId}
-- KEYS[4]: ad:bal:{advId}
-- KEYS[5]: ad:adv:spent:{bizDate}:{advId}
-- KEYS[6]: ad:camp:spent:{bizDate}:{campId}
-- KEYS[7]: ad:camp:cap:{campId}
-- KEYS[8]: ad:camp:status:{campId}
-- ARGV[1]: zsetMember ("{advId}:{campId}:{nodeId}")
-- ARGV[2]: nodeId
-- ARGV[3]: nowEpochMs

local member = ARGV[1]
local nodeId = ARGV[2]
local nowMs = tonumber(ARGV[3])

local expScore = redis.call('ZSCORE', KEYS[1], member)
if not expScore or tonumber(expScore) > nowMs then
    return {0, 0, 'NOT_EXPIRED'}
end

redis.call('ZREM', KEYS[1], member)
local curVal = redis.call('HGET', KEYS[2], nodeId)
if not curVal then
    return {0, 0, 'NO_HOLDING'}
end

redis.call('HDEL', KEYS[2], nodeId)

local sep = string.find(curVal, ':')
local held = tonumber(string.sub(curVal, 1, sep - 1)) or 0
local fencedEpoch = tonumber(string.sub(curVal, sep + 1)) or 0

-- Record highest fenced epoch for this (campId, nodeId) so delayed GC-paused clicks with <= fencedEpoch can be audited/fenced
if fencedEpoch > 0 then
    local prevFenced = tonumber(redis.call('GET', KEYS[3]) or '0')
    if fencedEpoch > prevFenced then
        redis.call('SET', KEYS[3], tostring(fencedEpoch), 'EX', 172800)
    end
end

if held <= 0 then
    return {1, 0, 'CLEANED_ZERO'}
end

local newBal = redis.call('INCRBY', KEYS[4], held)

local advSpent = tonumber(redis.call('GET', KEYS[5]) or '0')
if advSpent >= held then
    redis.call('DECRBY', KEYS[5], held)
else
    redis.call('SET', KEYS[5], '0')
end

local campSpent = tonumber(redis.call('GET', KEYS[6]) or '0')
local newCampSpent = 0
if campSpent >= held then
    newCampSpent = redis.call('DECRBY', KEYS[6], held)
else
    redis.call('SET', KEYS[6], '0')
end

local campCap = tonumber(redis.call('GET', KEYS[7]) or '0')
local status = redis.call('GET', KEYS[8])
if status == 'PAUSED_DAILY_BUDGET' and newCampSpent < campCap and newBal > 0 then
    redis.call('SET', KEYS[8], 'ACTIVE')
    return {1, held, 'REAPED_AND_RESUMED'}
end

return {1, held, 'REAPED_OK'}
