-- relay_push.lua: put a committed job into its tenant backlog, once.
--
-- KEYS[1] live                     SET of job ids Redis holds
-- KEYS[2] backlog:{class}:{tenant} LIST (FIFO)
-- KEYS[3] active:{class}           LIST, ring of tenants with work
-- KEYS[4] activeset:{class}        SET, membership guard for the ring
-- ARGV[1] job_id  ARGV[2] tenant  ARGV[3] encoded backlog entry
--
-- Returns 1 pushed, 0 duplicate (already held: a relay re-run after a crash
-- between push and marking the outbox row).

if redis.call('SADD', KEYS[1], ARGV[1]) == 0 then
  return 0
end
redis.call('RPUSH', KEYS[2], ARGV[3])
if redis.call('SADD', KEYS[4], ARGV[2]) == 1 then
  redis.call('RPUSH', KEYS[3], ARGV[2])
end
return 1
