-- AdLedger v4.0: RTB Two-Phase TCC Try (Reserve) with Durable Crash-Safe Expiration ZSET ({adv:<advId>})
-- KEYS[1]: ad:{adv:<advId>}:bal
-- KEYS[2]: ad:{adv:<advId>}:adv:spent:<bizDate>
-- KEYS[3]: ad:{adv:<advId>}:adv:cap
-- KEYS[4]: ad:{adv:<advId>}:camp:spent:<bizDate>:<campId>
-- KEYS[5]: ad:{adv:<advId>}:camp:cap:<campId>
-- KEYS[6]: ad:{adv:<advId>}:camp:status:<campId>
-- KEYS[7]: ad:{adv:<advId>}:rtb:resv:<reservationId>
-- KEYS[8]: ad:{adv:<advId>}:rtb:exp:<bizDate>   (ZSET: "<advId>:<campId>:<reservationId>" -> expireAtMs)
-- ARGV[1]: maxBidMicros
-- ARGV[2]: advId
-- ARGV[3]: campId
-- ARGV[4]: bizDate
-- ARGV[5]: ttlSec
-- ARGV[6]: expireAtEpochMs
-- ARGV[7]: expMember ("<advId>:<campId>:<reservationId>")

local existingState = redis.call('HGET', KEYS[7], 'state')
if existingState then
    if existingState == 'RESERVED' then
        return {0, 'DUPLICATE_RESERVED'}
    else
        -- TCC Anti-Hanging: Cancel/Expire tombstone arrived before delayed Try!
        return {-3, 'ANTI_HANGING_REJECTED'}
    end
end

local status = redis.call('GET', KEYS[6])
if status ~= 'ACTIVE' then
    return {-1, status or 'INACTIVE'}
end

local maxBid = tonumber(ARGV[1])
local bal = tonumber(redis.call('GET', KEYS[1]) or '0')
local advSpent = tonumber(redis.call('GET', KEYS[2]) or '0')
local advCap = tonumber(redis.call('GET', KEYS[3]) or '0')
local campSpent = tonumber(redis.call('GET', KEYS[4]) or '0')
local campCap = tonumber(redis.call('GET', KEYS[5]) or '0')

local minRem = bal
local remAdv = advCap - advSpent
local remCamp = campCap - campSpent
if remAdv < minRem then minRem = remAdv end
if remCamp < minRem then minRem = remCamp end

if minRem < maxBid then
    if bal < maxBid then
        return {-2, 'PAUSED_INSUFFICIENT_BALANCE'}
    else
        return {-2, 'PAUSED_DAILY_BUDGET'}
    end
end

redis.call('DECRBY', KEYS[1], maxBid)
redis.call('INCRBY', KEYS[2], maxBid)
redis.call('INCRBY', KEYS[4], maxBid)

redis.call('HSET', KEYS[7],
    'state', 'RESERVED',
    'advId', ARGV[2],
    'campId', ARGV[3],
    'bizDate', ARGV[4],
    'maxBid', tostring(maxBid),
    'clearing', '0'
)
redis.call('EXPIRE', KEYS[7], tonumber(ARGV[5]))
redis.call('ZADD', KEYS[8], tonumber(ARGV[6]), ARGV[7])

return {1, 'RESERVED'}
