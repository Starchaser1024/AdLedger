-- AdLedger v4.0: Graceful Release of Unused Local Lease Quota ({adv:<advId>})
-- Subtracts ONLY `unusedMicros` from `leaseHoldKey` so in-flight local-lease clicks still travelling through Kafka
-- remain tracked in `leaseHoldKey` until `claim_lease_settlement.lua` settles them!
-- KEYS[1]: ad:{adv:<advId>}:bal
-- KEYS[2]: ad:{adv:<advId>}:adv:spent:<bizDate>
-- KEYS[3]: ad:{adv:<advId>}:camp:spent:<bizDate>:<campId>
-- KEYS[4]: ad:{adv:<advId>}:lease:hold:<bizDate>:<campId>
-- KEYS[5]: ad:{adv:<advId>}:lease:exp:<bizDate>
-- ARGV[1]: unusedMicros
-- ARGV[2]: nodeId
-- ARGV[3]: zsetMember
-- ARGV[4]: drainGraceExpireAtMs

local unused = tonumber(ARGV[1]) or 0
local nodeId = ARGV[2]
local member = ARGV[3]
local graceExp = tonumber(ARGV[4] or '0')

if nodeId and nodeId ~= '' then
    local curVal = redis.call('HGET', KEYS[4], nodeId)
    if curVal then
        local sep = string.find(curVal, ':')
        local held = tonumber(string.sub(curVal, 1, sep - 1)) or 0
        local curEpoch = tonumber(string.sub(curVal, sep + 1)) or 0
        local remInFlight = held - unused
        if remInFlight <= 0 then
            redis.call('HDEL', KEYS[4], nodeId)
            if member and member ~= '' then
                redis.call('ZREM', KEYS[5], member)
            end
        else
            redis.call('HSET', KEYS[4], nodeId, tostring(remInFlight) .. ':' .. tostring(curEpoch))
            if graceExp > 0 and member and member ~= '' then
                redis.call('ZADD', KEYS[5], graceExp, member)
            end
        end
    else
        if member and member ~= '' then
            redis.call('ZREM', KEYS[5], member)
        end
    end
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
