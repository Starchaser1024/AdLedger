-- RTB Two-Phase TCC Confirm (Commit): settles GSP second-price clearing cost & refunds (maxBid - clearing) surplus
-- KEYS[1]: ad:rtb:resv:{reservationId}
-- KEYS[2]: ad:bal:{advId}
-- KEYS[3]: ad:adv:spent:{bizDate}:{advId}
-- KEYS[4]: ad:camp:spent:{bizDate}:{campId}
-- ARGV[1]: clearingPriceMicros

local state = redis.call('HGET', KEYS[1], 'state')
if not state then
    return {-1, 0, 'RESERVATION_NOT_FOUND', 0}
end

if state == 'COMMITTED' then
    local settled = tonumber(redis.call('HGET', KEYS[1], 'clearing') or '0')
    return {0, 0, 'ALREADY_COMMITTED', settled}
end

if state ~= 'RESERVED' then
    return {-2, 0, 'ALREADY_' .. state, 0}
end

local maxBid = tonumber(redis.call('HGET', KEYS[1], 'maxBid') or '0')
local clearing = tonumber(ARGV[1])
if clearing > maxBid then
    clearing = maxBid
end
local surplus = maxBid - clearing

if surplus > 0 then
    redis.call('INCRBY', KEYS[2], surplus)
    local advSpent = tonumber(redis.call('GET', KEYS[3]) or '0')
    if advSpent >= surplus then
        redis.call('DECRBY', KEYS[3], surplus)
    else
        redis.call('SET', KEYS[3], '0')
    end
    local campSpent = tonumber(redis.call('GET', KEYS[4]) or '0')
    if campSpent >= surplus then
        redis.call('DECRBY', KEYS[4], surplus)
    else
        redis.call('SET', KEYS[4], '0')
    end
end

redis.call('HSET', KEYS[1], 'state', 'COMMITTED', 'clearing', tostring(clearing))
return {1, surplus, 'COMMITTED', clearing}
