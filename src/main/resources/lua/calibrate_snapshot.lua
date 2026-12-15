-- KEYS[1]: target key to calibrate (balance or spent snapshot)
-- ARGV[1]: deltaMicros (signed integer: expected - actual_baseline)

local delta = tonumber(ARGV[1])
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local updated = cur + delta
if updated < 0 then
    updated = 0
end
redis.call('SET', KEYS[1], tostring(updated))
return updated
