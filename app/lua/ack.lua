-- ack.lua: a finished delivery leaves Redis.
--
-- KEYS[1] ready  KEYS[2] inflight (HASH tenant -> jobs in ready)
-- KEYS[3] live   KEYS[4] deficit:{class}  KEYS[5] activeset:{class}
-- ARGV[1] group  ARGV[2] consumer  ARGV[3] entry id  ARGV[4] job_id
-- ARGV[5] tenant ARGV[6] cost delta (actual - estimated cost units; 0 if none)
--
-- Called after a fenced write in Postgres succeeded (complete), or after a
-- claim matched zero rows (job already terminal). Only the current owner may
-- ack, and every side effect happens only if this call deleted the entry, so
-- a repeated or stale ack changes nothing.
-- Cost correction: an underestimate is charged to the tenant's DRR deficit
-- (a debt, kept even if the tenant is idle); an overestimate is refunded only
-- while the tenant is active, so an idle tenant cannot bank credit.
-- Returns 1 acked, 0 not the owner, -1 gone or not pending.

local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #p == 0 then return -1 end
if p[1][2] ~= ARGV[2] then return 0 end
if redis.call('XACKDEL', KEYS[1], ARGV[1], 'IDS', 1, ARGV[3])[1] ~= 1 then
  return -1
end

if redis.call('HINCRBY', KEYS[2], ARGV[5], -1) <= 0 then
  redis.call('HDEL', KEYS[2], ARGV[5])
end
redis.call('SREM', KEYS[3], ARGV[4])

local delta = tonumber(ARGV[6])
if delta > 0 or (delta < 0 and redis.call('SISMEMBER', KEYS[5], ARGV[5]) == 1) then
  redis.call('HINCRBY', KEYS[4], ARGV[5], -delta)
end
return 1
