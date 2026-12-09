-- admit.lua: per-tenant admission, checked before anything is written.
--
-- KEYS[1]     bucket:{tenant}            HASH tokens, ts (token bucket)
-- KEYS[2..4]  backlog:{class}:{tenant}   LIST, for critical, high, normal
-- KEYS[5]     shed:{class}               STRING, overload flag for the job's
--                                        class; its value is a retry hint (ms)
-- ARGV[1] cost (cost units)  ARGV[2] now_ms  ARGV[3] rate (units/s)
-- ARGV[4] burst (units)      ARGV[5] backlog_cap (jobs)
--
-- Returns {1}                      admitted; cost charged to the bucket
--         {0, 'quota', wait_ms}    bucket short; wait_ms until enough refills
--         {0, 'backlog', 0}        tenant backlog at its cap; nothing charged
--         {0, 'overloaded', hint}  class is being shed (503); nothing charged
--         {0, 'too_large', 0}      cost exceeds burst; can never be admitted
-- Order: the tenant's own limits first, so a tenant over quota always gets
-- 429, then the shed flag, then the charge. One script, so a 503 never
-- costs the tenant quota.

local cost = tonumber(ARGV[1])
local now = tonumber(ARGV[2])
local rate = tonumber(ARGV[3])
local burst = tonumber(ARGV[4])
local cap = tonumber(ARGV[5])

if cost > burst then
  return {0, 'too_large', 0}
end

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = burst            -- unknown or expired bucket starts full
  ts = now
end
if now > ts then            -- a clock behind the stored ts refills nothing
  tokens = math.min(burst, tokens + (now - ts) * rate / 1000)
  ts = now
end

-- A full bucket carries no state, so let it expire once it would be full.
local ttl = math.ceil(burst * 1000 / rate) + 1000

if tokens < cost then
  redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(ts))
  redis.call('PEXPIRE', KEYS[1], ttl)
  return {0, 'quota', math.ceil((cost - tokens) * 1000 / rate)}
end

local backlog = redis.call('LLEN', KEYS[2]) + redis.call('LLEN', KEYS[3])
  + redis.call('LLEN', KEYS[4])
if backlog >= cap then
  return {0, 'backlog', 0}
end

local shed = redis.call('GET', KEYS[5])
if shed then
  return {0, 'overloaded', tonumber(shed) or 1000}
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens - cost), 'ts', tostring(ts))
redis.call('PEXPIRE', KEYS[1], ttl)
return {1}
