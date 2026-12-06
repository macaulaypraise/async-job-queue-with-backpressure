-- renew.lua: extend a lease, only for its current owner (docs/spikes.md SP2).
--
-- KEYS[1] ready   STREAM, consumer group ARGV[1]
-- ARGV[1] group  ARGV[2] consumer  ARGV[3] entry id
--
-- XCLAIM ... JUSTID resets the entry's idle time without counting a delivery.
-- A bare XCLAIM would steal the entry from a worker that legitimately
-- reclaimed it, so ownership is checked first, in the same atomic call.
-- Returns 1 renewed, 0 lost (another consumer owns it, or it is gone): the
-- worker must cancel its handler. Renewal is not a lock; Postgres fencing is.

local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #p == 0 or p[1][2] ~= ARGV[2] then
  return 0
end
redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'JUSTID')
return 1
