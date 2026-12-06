-- retry.lua: a failed delivery waits out its backoff in the delayed set.
--
-- KEYS[1] ready  KEYS[2] inflight  KEYS[3] delayed
-- ARGV[1] group  ARGV[2] consumer  ARGV[3] entry id  ARGV[4] tenant
-- ARGV[5] due_ms ARGV[6] delayed member "class|tenant|job|cost|enq|deadline"
--
-- Called after requeue() matched one row in Postgres. The job stays in
-- `live`: Redis still holds it, now in `delayed`. Owner-only, and the move
-- happens only if this call deleted the entry, so the job is never in ready
-- and delayed at once.
-- Returns 1 moved, 0 not the owner, -1 gone or not pending.

local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #p == 0 then return -1 end
if p[1][2] ~= ARGV[2] then return 0 end
if redis.call('XACKDEL', KEYS[1], ARGV[1], 'IDS', 1, ARGV[3])[1] ~= 1 then
  return -1
end

if redis.call('HINCRBY', KEYS[2], ARGV[4], -1) <= 0 then
  redis.call('HDEL', KEYS[2], ARGV[4])
end
redis.call('ZADD', KEYS[3], ARGV[5], ARGV[6])
return 1
