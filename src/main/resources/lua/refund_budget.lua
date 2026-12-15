-- KEYS[1]: ad:bal:{advId}
-- KEYS[2]: ad:adv:spent:{bizDate}:{advId}
-- KEYS[3]: ad:camp:spent:{bizDate}:{campId}
-- KEYS[4]: ad:camp:cap:{campId}
-- KEYS[5]: ad:camp:status:{campId}
-- ARGV[1]: refundMicros
-- ARGV[2]: replenishDailyBudget (1 = same-day refund replenishes daily budget, 0 = cross-day refund only restores balance)

local refund = tonumber(ARGV[1])
local replenishDaily = tonumber(ARGV[2])

if refund <= 0 then
    return {0, 'NOOP'}
end

local newBal = redis.call('INCRBY', KEYS[1], refund)

if replenishDaily == 1 then
    local advSpent = tonumber(redis.call('GET', KEYS[2]) or '0')
    if advSpent >= refund then
        redis.call('DECRBY', KEYS[2], refund)
    else
        redis.call('SET', KEYS[2], '0')
    end

    local campSpent = tonumber(redis.call('GET', KEYS[3]) or '0')
    local newCampSpent = 0
    if campSpent >= refund then
        newCampSpent = redis.call('DECRBY', KEYS[3], refund)
    else
        redis.call('SET', KEYS[3], '0')
    end

    local campCap = tonumber(redis.call('GET', KEYS[4]) or '0')
    local status = redis.call('GET', KEYS[5])
    if status == 'PAUSED_DAILY_BUDGET' and newCampSpent < campCap and newBal > 0 then
        redis.call('SET', KEYS[5], 'ACTIVE')
        return {1, 'RESUMED_ACTIVE'}
    end
end

local status = redis.call('GET', KEYS[5])
if status == 'PAUSED_INSUFFICIENT_BALANCE' and newBal > 0 then
    local campSpent = tonumber(redis.call('GET', KEYS[3]) or '0')
    local campCap = tonumber(redis.call('GET', KEYS[4]) or '0')
    if campSpent < campCap then
        redis.call('SET', KEYS[5], 'ACTIVE')
        return {1, 'RESUMED_ACTIVE'}
    end
end

return {1, 'REFUNDED'}
