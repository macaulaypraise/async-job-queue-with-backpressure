-- dead.lua: a job that will not run again goes to the dead-letter stream.
--
-- KEYS[1] ready  KEYS[2] inflight  KEYS[3] live  KEYS[4] dlq (STREAM)
-- ARGV[1] group  ARGV[2] consumer  ARGV[3] entry id  ARGV[4] job_id
-- ARGV[5] tenant ARGV[6] class     ARGV[7] reason    ARGV[8] now_ms
-- ARGV[9] dlq maxlen               ARGV[10] failure chain (JSON)
--
-- Called after mark_dead() matched one row in Postgres (retries spent, poison,
-- or the attempt cap). Owner-only; side effects only if this call deleted the
-- entry. The DLQ is capped (approximate MAXLEN); Postgres keeps the full
-- record in jobs and job_failures.
-- Returns 1 dead-lettered, 0 not the owner, -1 gone or not pending.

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
redis.call('XADD', KEYS[4], 'MAXLEN', '~', ARGV[9], '*',
  'job_id', ARGV[4], 'tenant', ARGV[5], 'class', ARGV[6],
  'reason', ARGV[7], 'dead_at_ms', ARGV[8], 'failures', ARGV[10])
return 1
