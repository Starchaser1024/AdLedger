-- KEYS[1]: ad:bal:{advId}
-- KEYS[2]: ad:adv:spent:{bizDate}:{advId}
-- KEYS[3]: ad:adv:cap:{advId}
-- KEYS[4]: ad:camp:spent:{bizDate}:{campId}
-- KEYS[5]: ad:camp:cap:{campId}
-- KEYS[6]: ad:camp:status:{campId}
-- KEYS[7]: ad:dedup:{bizDate}:{eventId}
-- ARGV[1]: costMicros
-- ARGV[2]: sliceMicros (0 = force centralized single-event deduction)
-- ARGV[3]: tailThresholdMicros
-- ARGV[4]: dedupTtlSec

if redis.call('EXISTS', KEYS[7]) == 1 then
    return {0, 0, 'DUPLICATE'}
end

local status = redis.call('GET', KEYS[6])
if status ~= 'ACTIVE' then
    return {-1, 0, status or 'INACTIVE'}
end

local cost = tonumber(ARGV[1])
local slice = tonumber(ARGV[2])
local tailThreshold = tonumber(ARGV[3])
local dedupTtl = tonumber(ARGV[4])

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
        return {-2, 0, 'PAUSED_INSUFFICIENT_BALANCE'}
    else
        return {-2, 0, 'PAUSED_DAILY_BUDGET'}
    end
end

redis.call('SET', KEYS[7], '1', 'EX', dedupTtl)

-- Check if eligible for Quota Lease slice (abundant watermark > 15% and low bid-to-slice ratio)
if slice > cost and (remCamp - slice) >= tailThreshold and minRem >= slice then
    redis.call('DECRBY', KEYS[1], slice)
    redis.call('INCRBY', KEYS[2], slice)
    redis.call('INCRBY', KEYS[4], slice)
    local extraLease = slice - cost
    return {1, extraLease, 'LEASE_GRANTED'}
end

-- Centralized atomic exact deduction (Tail <= 15% or V2 mode or high-bid-low-budget campaign)
local newBal = redis.call('DECRBY', KEYS[1], cost)
local newAdvSpent = redis.call('INCRBY', KEYS[2], cost)
local newCampSpent = redis.call('INCRBY', KEYS[4], cost)

local tag = 'CENTRAL_OK'
if newBal <= 0 then
    tag = 'EXHAUSTED_BALANCE'
elseif newCampSpent >= campCap or newAdvSpent >= advCap then
    tag = 'EXHAUSTED_DAILY_BUDGET'
end

return {2, 0, tag}
