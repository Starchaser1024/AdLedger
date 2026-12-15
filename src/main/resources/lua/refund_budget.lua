-- AdLedger v4.0: Single-Slot ({adv:<advId>}) Anti-Fraud & Tombstone Redis Quota Reversal
-- KEYS[1]: ad:{adv:<advId>}:bal
-- KEYS[2]: ad:{adv:<advId>}:adv:spent:<eventBizDate>
-- KEYS[3]: ad:{adv:<advId>}:camp:spent:<eventBizDate>:<campId>
-- KEYS[4]: ad:{adv:<advId>}:camp:cap:<campId>
-- KEYS[5]: ad:{adv:<advId>}:camp:status:<campId>
-- ARGV[1]: balanceRestoreMicros (net spendable balance restored to advertiser; excludes already-expired grant lot write-offs)
-- ARGV[2]: replenishTodayDailyBudget (1 = same-day reversal may wake PAUSED_DAILY_BUDGET, 0 = cross-day reversal never wakes today's budget pause)
-- ARGV[3]: eventDateSpentRollbackMicros (optional; defaults to ARGV[1] — rolls back historical eventBizDate spend watermark so reconciliation is exact)

local balRestore = tonumber(ARGV[1]) or 0
local replenishDaily = tonumber(ARGV[2]) or 0
local spentRollback = tonumber(ARGV[3] or ARGV[1]) or balRestore

if balRestore <= 0 and spentRollback <= 0 then
    return {0, 'NOOP'}
end

local newBal = tonumber(redis.call('GET', KEYS[1]) or '0')
if balRestore > 0 then
    newBal = redis.call('INCRBY', KEYS[1], balRestore)
end

local newCampSpent = tonumber(redis.call('GET', KEYS[3]) or '0')
if spentRollback > 0 then
    local advSpent = tonumber(redis.call('GET', KEYS[2]) or '0')
    if advSpent >= spentRollback then
        redis.call('DECRBY', KEYS[2], spentRollback)
    else
        redis.call('SET', KEYS[2], '0')
    end

    if newCampSpent >= spentRollback then
        newCampSpent = redis.call('DECRBY', KEYS[3], spentRollback)
    else
        redis.call('SET', KEYS[3], '0')
        newCampSpent = 0
    end
end

if replenishDaily == 1 then
    local campCap = tonumber(redis.call('GET', KEYS[4]) or '0')
    local status = redis.call('GET', KEYS[5])
    if status == 'PAUSED_DAILY_BUDGET' and newCampSpent < campCap and newBal > 0 then
        redis.call('SET', KEYS[5], 'ACTIVE')
        return {1, 'RESUMED_ACTIVE'}
    end
end

local status = redis.call('GET', KEYS[5])
if status == 'PAUSED_INSUFFICIENT_BALANCE' and newBal > 0 then
    local campCap = tonumber(redis.call('GET', KEYS[4]) or '0')
    if newCampSpent < campCap then
        redis.call('SET', KEYS[5], 'ACTIVE')
        return {1, 'RESUMED_ACTIVE'}
    end
end

return {1, 'REFUNDED'}
