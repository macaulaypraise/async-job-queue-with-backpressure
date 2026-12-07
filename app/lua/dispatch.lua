-- dispatch.lua: hierarchical DRR from tenant backlogs into the ready stream.
--
-- The algorithm and its traps are described in app/services/fair_scheduler.py;
-- DrrModel there is this script in Python, and a property test holds the two
-- to the same output and the same state. Change both or neither.
--
-- KEYS[1] ready         STREAM, bounded hand-off to workers
-- KEYS[2] inflight      HASH tenant -> jobs in ready
-- KEYS[3] live          SET of job ids Redis holds
-- KEYS[4] classdeficit  HASH class -> class deficit
-- KEYS[5] classturn     HASH cur = class whose turn it is, credited = 0|1
-- ARGV[1] key prefix (per-class and per-tenant keys are built from it)
-- ARGV[2] now_ms  ARGV[3] ready bound  ARGV[4] batch  ARGV[5] tenant quantum
-- ARGV[6..8] class credit for critical, high, normal
-- ARGV[9] default weight  ARGV[10] default max in-flight
--
-- Returns { dispatched, expired, stop }
--   dispatched: { {job_id, tenant, class, cost, sojourn_ms}, ... }
--   expired:    { {job_id, tenant, class}, ... }
--   stop:       'ready_full' | 'batch' | 'idle'

local READY, INFLIGHT, LIVE, CLASSDEFICIT, CLASSTURN =
  KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
local prefix = ARGV[1]
local now = tonumber(ARGV[2])
local bound = tonumber(ARGV[3])
local batch = tonumber(ARGV[4])
local tq = tonumber(ARGV[5])
local credit = {critical = tonumber(ARGV[6]), high = tonumber(ARGV[7]),
                normal = tonumber(ARGV[8])}
local def_weight, def_cap = tonumber(ARGV[9]), tonumber(ARGV[10])
local NEXT = {critical = 'high', high = 'normal', normal = 'critical'}
local NCLASSES = 3

local function ring(c) return prefix .. 'active:' .. c end
local function rset(c) return prefix .. 'activeset:' .. c end
local function deficit(c) return prefix .. 'deficit:' .. c end
local function visit(c) return prefix .. 'visit:' .. c end
local function backlog(c, t) return prefix .. 'backlog:' .. c .. ':' .. t end

local out = {dispatched = {}, expired = {}, room = bound - redis.call('XLEN', READY),
             done = 0}

local cur = redis.call('HGET', CLASSTURN, 'cur') or 'critical'
local credited = redis.call('HGET', CLASSTURN, 'credited') == '1'

local function cfg(t)
  local v = redis.call('HMGET', prefix .. 'tenantcfg:' .. t, 'weight', 'max_inflight')
  return tonumber(v[1]) or def_weight, tonumber(v[2]) or def_cap
end

local function inflight(t)
  return tonumber(redis.call('HGET', INFLIGHT, t) or '0')
end

local function rotate(c)
  redis.call('LMOVE', ring(c), ring(c), 'LEFT', 'RIGHT')
  redis.call('DEL', visit(c))
end

-- Backlog empty: out of the ring and the set together (trap 7), and no
-- banked credit (trap 3).
local function leave(c, t)
  redis.call('LPOP', ring(c))
  redis.call('SREM', rset(c), t)
  redis.call('HDEL', deficit(c), t)
  redis.call('DEL', visit(c))
end

local function end_class_turn(zero)
  if zero then redis.call('HSET', CLASSDEFICIT, cur, 0) end
  cur = NEXT[cur]
  credited = false
end

-- Tenant-level DRR inside class c. Returns (why it ended, progressed).
local function serve(c)
  local progressed = false
  local misses = 0
  while true do
    if out.done >= batch then return 'batch', progressed end
    if out.room <= 0 then return 'ready_full', progressed end
    local n = redis.call('LLEN', ring(c))
    if n == 0 then return 'class_empty', progressed end
    if misses >= n then return 'no_eligible', progressed end
    local t = redis.call('LINDEX', ring(c), 0)
    local q = backlog(c, t)

    if redis.call('LLEN', q) == 0 then
      leave(c, t)
    else
      local weight, cap = cfg(t)
      local skip = false
      local resumed = redis.call('GET', visit(c)) == t
      if not resumed then
        if inflight(t) >= cap then
          rotate(c)                       -- capped: no credit (trap 2)
          misses = misses + 1
          skip = true
        else
          redis.call('HINCRBY', deficit(c), t, tq * weight)
          redis.call('SET', visit(c), t)
        end
      end

      -- The tenant's turn.
      while not skip do
        if out.done >= batch then return 'batch', progressed end
        if out.room <= 0 then return 'ready_full', progressed end
        local raw = redis.call('LINDEX', q, 0)
        if not raw then
          leave(c, t)
          break
        end
        local job, cost, enq, deadline =
          string.match(raw, '^([^|]+)|(%d+)|(%d+)|(%d+)$')
        cost, enq, deadline = tonumber(cost), tonumber(enq), tonumber(deadline)

        if deadline > 0 and deadline <= now then
          redis.call('LPOP', q)           -- expired: costs nothing (trap 4)
          redis.call('SREM', LIVE, job)
          table.insert(out.expired, {job, t, c})
          out.done = out.done + 1
          progressed, misses = true, 0
        elseif cost > tonumber(redis.call('HGET', deficit(c), t) or '0')
            or inflight(t) >= cap then
          rotate(c)
          if not resumed then misses = misses + 1 end  -- resumed: owed a fresh turn
          break
        elseif cost > tonumber(redis.call('HGET', CLASSDEFICIT, c) or '0') then
          return 'class_spent', progressed  -- the tenant keeps its turn
        else
          redis.call('LPOP', q)
          redis.call('HINCRBY', deficit(c), t, -cost)
          redis.call('HINCRBY', CLASSDEFICIT, c, -cost)
          redis.call('XADD', READY, '*', 'job_id', job, 'tenant', t, 'class', c,
                     'cost', cost, 'enqueued_ms', enq, 'deadline_ms', deadline)
          redis.call('HINCRBY', INFLIGHT, t, 1)
          out.room = out.room - 1
          out.done = out.done + 1
          table.insert(out.dispatched, {job, t, c, cost, math.max(0, now - enq)})
          progressed, misses = true, 0
        end
      end
    end
  end
end

local stop = 'idle'
local idle_classes = 0
while true do
  if out.done >= batch then stop = 'batch'; break end
  if out.room <= 0 then stop = 'ready_full'; break end
  if redis.call('LLEN', ring(cur)) == 0 then
    end_class_turn(true)
    idle_classes = idle_classes + 1
    if idle_classes >= NCLASSES then break end
  else
    local fresh = not credited
    if fresh then
      redis.call('HINCRBY', CLASSDEFICIT, cur, credit[cur])
      credited = true
    end
    local reason, progressed = serve(cur)
    if reason == 'batch' or reason == 'ready_full' then
      stop = reason
      break
    end
    end_class_turn(reason ~= 'class_spent')
    -- Only a fresh turn that did nothing counts (see fair_scheduler.py).
    if progressed then idle_classes = 0
    elseif fresh then idle_classes = idle_classes + 1 end
    if idle_classes >= NCLASSES then break end
  end
end

redis.call('HSET', CLASSTURN, 'cur', cur, 'credited', credited and 1 or 0)
return {out.dispatched, out.expired, stop}
