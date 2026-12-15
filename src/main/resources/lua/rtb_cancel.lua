-- AdLedger v4.0: RTB Two-Phase TCC Cancel / Wheel or Reaper Timeout Expire ({adv:<advId>})
-- KEYS[1]: ad:{adv:<advId>}:rtb:resv:<reservationId>
-- KEYS[2]: ad:{adv:<advId>}:bal
-- KEYS[3]: ad:{adv:<advId>}:adv:spent:<bizDate>
-- KEYS[4]: ad:{adv:<advId>}:camp:spent:<bizDate>:<campId>
-- KEYS[5]: ad:{adv:<advId>}:rtb:exp:<bizDate>
-- ARGV[1]: targetState ('CANCELLED' or 'EXPIRED')
-- ARGV[2]: ttlSec
-- ARGV[3]: expMember ("<advId>:<campId>:<reservationId>")

local targetState = ARGV[1]
local ttlSec = tonumber(ARGV[2])
local expMember = ARGV[3]

redis.call('ZREM', KEYS[5], expMember)

local state = redis.call('HGET', KEYS[1], 'state')
if not state then
    -- TCC Empty-Rollback + Anti-Hanging Tombstone
    redis.call('HSET', KEYS[1], 'state', targetState, 'maxBid', '0')
    redis.call('EXPIRE', KEYS[1], ttlSec)
    return {0, 0, 'EMPTY_ROLLBACK_GUARDED'}
end

if state == 'COMMITTED' then
    return {0, 0, 'ALREADY_COMMITTED'}
end

if state == 'CANCELLED' or state == 'EXPIRED' then
    return {0, 0, 'ALREADY_' .. state}
end

local maxBid = tonumber(redis.call('HGET', KEYS[1], 'maxBid') or '0')
redis.call('HSET', KEYS[1], 'state', targetState)

if maxBid > 0 then
    redis.call('INCRBY', KEYS[2], maxBid)
    local advSpent = tonumber(redis.call('GET', KEYS[3]) or '0')
    if advSpent >= maxBid then
        redis.call('DECRBY', KEYS[3], maxBid)
    else
        redis.call('SET', KEYS[3], '0')
    end
    local campSpent = tonumber(redis.call('GET', KEYS[4]) or '0')
    if campSpent >= maxBid then
        redis.call('DECRBY', KEYS[4], maxBid)
    else
        redis.call('SET', KEYS[4], '0')
    end
end

return {1, maxBid, targetState}
