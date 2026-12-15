-- Upgrade v2.0: Quota lease acquisition with Distributed Lease Registry + Fencing Token (leaseEpoch)
-- KEYS[1]: ad:bal:{advId}
-- KEYS[2]: ad:adv:spent:{bizDate}:{advId}
-- KEYS[3]: ad:adv:cap:{advId}
-- KEYS[4]: ad:camp:spent:{bizDate}:{campId}
-- KEYS[5]: ad:camp:cap:{campId}
-- KEYS[6]: ad:camp:status:{campId}
-- KEYS[7]: ad:dedup:{bizDate}:{eventId}
-- KEYS[8]: ad:lease:hold:{bizDate}:{campId}   (HASH: nodeId -> "heldMicros:epoch")
-- KEYS[9]: ad:lease:exp:{bizDate}             (ZSET: "{advId}:{campId}:{nodeId}" -> expireEpochMs)
-- KEYS[10]: ad:lease:epoch:{bizDate}:{campId} (STRING: monotonic fencing token counter)
-- ARGV[1]: costMicros
-- ARGV[2]: sliceMicros (0 = force centralized single-event deduction)
-- ARGV[3]: tailThresholdMicros
-- ARGV[4]: dedupTtlSec
-- ARGV[5]: nodeId
-- ARGV[6]: expireAtEpochMs
-- ARGV[7]: currentLocalRemainingMicros (exact unconsumed lease still held in node memory on refill)

if redis.call('EXISTS', KEYS[7]) == 1 then
    return {0, 0, 'DUPLICATE', 0}
end

local status = redis.call('GET', KEYS[6])
if status ~= 'ACTIVE' then
    return {-1, 0, status or 'INACTIVE', 0}
end

local cost = tonumber(ARGV[1])
local slice = tonumber(ARGV[2])
local tailThreshold = tonumber(ARGV[3])
local dedupTtl = tonumber(ARGV[4])
local nodeId = ARGV[5]
local expireAt = tonumber(ARGV[6])
local curLocalRem = tonumber(ARGV[7] or '0')

local bal = tonumber(redis.call('GET', KEYS[1]) or '0')
local advSpent = tonumber(redis.call('GET', KEYS[2]) or '0')
local advCap = tonumber(redis.call('GET', KEYS[3]) or '0')
local campSpent = tonumber(redis.call('GET', KEYS[4]) or '0')
local campCap = tonumber(redis.call('GET', KEYS[5]) or '0')

local remBal = bal
local remAdv = advCap - advSpent
local remCamp = campCap - campSpent

local minRem = remBal
if remAdv < minRem then minRem = remAdv end
if remCamp < minRem then minRem = remCamp end

if minRem < cost then
    if remBal < cost then
        return {-2, 0, 'PAUSED_INSUFFICIENT_BALANCE', 0}
    else
        return {-2, 0, 'PAUSED_DAILY_BUDGET', 0}
    end
end

redis.call('SET', KEYS[7], '1', 'EX', dedupTtl)

-- Eligible for Quota Lease slice: register node holding + TTL + monotonic fencing epoch
if slice > cost and (remCamp - slice) >= tailThreshold and minRem >= slice then
    redis.call('DECRBY', KEYS[1], slice)
    redis.call('INCRBY', KEYS[2], slice)
    redis.call('INCRBY', KEYS[4], slice)

    local extraLease = slice - cost
    local epoch = redis.call('INCR', KEYS[10])

    -- Exact unconsumed quota held by nodeId after this refill = curLocalRem + extraLease
    local newHeld = curLocalRem + extraLease
    redis.call('HSET', KEYS[8], nodeId, tostring(newHeld) .. ':' .. tostring(epoch))

    local advIdStr = string.sub(KEYS[1], 8) -- strip "ad:bal:"
    local campIdStr = string.sub(KEYS[5], 13) -- strip "ad:camp:cap:"
    local member = advIdStr .. ':' .. campIdStr .. ':' .. nodeId
    redis.call('ZADD', KEYS[9], expireAt, member)

    return {1, extraLease, 'LEASE_GRANTED', epoch}
end

-- Centralized atomic exact deduction
local newBal = redis.call('DECRBY', KEYS[1], cost)
local newAdvSpent = redis.call('INCRBY', KEYS[2], cost)
local newCampSpent = redis.call('INCRBY', KEYS[4], cost)

local tag = 'CENTRAL_OK'
if newBal <= 0 then
    tag = 'EXHAUSTED_BALANCE'
elseif newCampSpent >= campCap or newAdvSpent >= advCap then
    tag = 'EXHAUSTED_DAILY_BUDGET'
end

return {2, 0, tag, 0}
