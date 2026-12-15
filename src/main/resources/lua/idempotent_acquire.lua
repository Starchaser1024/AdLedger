-- Three-state API Idempotency Gate (ABSENT -> PROCESSING -> COMPLETED:<json>)
-- KEYS[1]: ad:idem:{prefix}:{idempotencyKey}
-- ARGV[1]: processingLockTtlSec

local cur = redis.call('GET', KEYS[1])
if not cur then
    redis.call('SET', KEYS[1], 'PROCESSING', 'EX', tonumber(ARGV[1]))
    return {1, ''}
end

if cur == 'PROCESSING' then
    return {2, ''}
end

if string.sub(cur, 1, 10) == 'COMPLETED:' then
    return {3, string.sub(cur, 11)}
end

redis.call('SET', KEYS[1], 'PROCESSING', 'EX', tonumber(ARGV[1]))
return {1, ''}
