-- promote.lua: move due retries from the delayed set back to their backlogs,
-- so a retry waits its turn under fair scheduling like any other job.
--
-- KEYS[1] delayed   ZSET, score = due time ms,
--                   member = "class|tenant|job_id|cost|enqueued_ms|deadline_ms"
-- KEYS[2] dlq       STREAM, receives members that cannot be parsed
-- ARGV[1] now_ms  ARGV[2] batch  ARGV[3] key prefix  ARGV[4] dlq maxlen
--
-- Backlog and ring keys depend on each member, so they are built here from the
-- prefix rather than passed in KEYS. This is safe on the single Redis node the
-- design assumes; it would not be on Redis Cluster (DESIGN.md 7).
-- The re-queued entry's enqueue time becomes its due time, so its sojourn is
-- measured from when it became ready again.
-- Returns the number of jobs moved.

local prefix = ARGV[3]
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1],
  'WITHSCORES', 'LIMIT', 0, tonumber(ARGV[2]))
local moved = 0
for i = 1, #due, 2 do
  local member, score = due[i], due[i + 1]
  redis.call('ZREM', KEYS[1], member)
  local cls, tenant, job, cost, _, deadline = string.match(member,
    '^([^|]+)|([^|]+)|([^|]+)|([^|]+)|([^|]+)|([^|]+)$')
  if cls == nil then
    -- Never written by our scripts; keep it visible rather than drop it.
    redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[4], '*',
      'reason', 'malformed_delayed_member', 'member', member)
  else
    local entry = job .. '|' .. cost .. '|' .. string.format('%d', tonumber(score))
      .. '|' .. deadline
    redis.call('RPUSH', prefix .. 'backlog:' .. cls .. ':' .. tenant, entry)
    if redis.call('SADD', prefix .. 'activeset:' .. cls, tenant) == 1 then
      redis.call('RPUSH', prefix .. 'active:' .. cls, tenant)
    end
    moved = moved + 1
  end
end
return moved
