# Redis stream spikes (Stage 5)

The v2 lease protocol depends on four Redis stream behaviours that are
documented but were not yet proven on the versions this project runs. Each was
proven with `spikes/redis_streams.py` before any Lua was written on top of it.

```bash
make spikes          # against the compose Redis (HOST_REDIS_PORT, db 15)
```

**Environment of the recorded run:** Redis 8.12.1, redis-py 8.2.0 with
`protocol=2`, `decode_responses=True`. Result: **4/4 passed. No fallback
needed.** Re-run on the compose Redis after any Redis or redis-py upgrade.

## Summary

| Spike | Claim | Result | Fallback used |
| --- | --- | --- | --- |
| SP1 | `XREADGROUP … CLAIM <ms>` redelivers an unacknowledged entry to another consumer once it has been idle for `<ms>` | Pass | None (no XAUTOCLAIM loop) |
| SP2 | `XCLAIM <group> <me> 0 <id> JUSTID` resets idle time and leaves the delivery counter unchanged | Pass | None |
| SP3 | `XACKDEL` from Lua acknowledges and deletes; `XLEN` drops | Pass | None (no XACK + XDEL pair) |
| SP4 | `XNACK` makes an entry deliverable again at once | Pass, with a qualification (below) | None |

## SP1: XREADGROUP CLAIM

Observed:

```
c1 reads '>'                     -> [('…141-0', {'job': '1'})]
c2 CLAIM 100 at once             -> []                                   idle < 100 ms
c2 CLAIM 100 after 150 ms        -> [('…141-0', {'job': '1'}, 150, 1)]
PEL after reclaim                -> consumer c2, times_delivered 2
COUNT 1, idle old + new waiting  -> [('…292-0', {'job': 'old'}, 151, 1)]
next read                        -> [('…293-0', {'job': 'new'}, 0, 0)]
```

- **Reply shape:** with CLAIM, every entry is `(id, fields, idle_ms, earlier_deliveries)`, for new entries too.
  - `earlier_deliveries` counts deliveries *before* this one: it is 1 on the first reclaim, while the PEL then shows 2. It is 0 for a new entry.
- **Order:** an entry idle past the threshold is served before new entries, so one read call both reclaims and reads. No separate reaper loop is needed (DESIGN.md D6).
- **Pitfall:** call it as `redis.xreadgroup(..., claim_min_idle_time=ms)`. The wrapper tells redis-py's parser to keep the two extra fields. `execute_command("XREADGROUP", …, "CLAIM", …)` silently drops them (observed). `app/core/lua.py` and the worker must use the wrapper.
- **For the worker:** `earlier_deliveries > 0` means a reclaim (`lease_reclaims_total`). Never derive safety from it: Postgres `attempt` is the fencing token.

## SP2: XCLAIM JUSTID as a lease renewal

Observed:

```
before JUSTID   -> consumer c1, idle 121 ms, times_delivered 1
after  JUSTID   -> consumer c1, idle 0 ms,   times_delivered 1
bare XCLAIM by c2                -> owner c2, deliveries 2
renew.lua by owner c2 / by c1    -> 1 / 0; owner still c2
```

- JUSTID resets the idle time (the lease) and does not count a delivery.
- A **bare XCLAIM steals the entry** from its current owner and counts a delivery. A renewal must therefore check ownership first, atomically. The spike's Lua script reads the entry's owner with `XPENDING key group id id 1` and claims with JUSTID only if the caller owns it. This is the design of `renew.lua`.
- A worker whose entry was reclaimed gets 0 from renew and must cancel its handler; it must not reclaim the entry back.

## SP3: XACKDEL from Lua

Observed:

```
XACK alone               -> XLEN 1, PEL empty     (the v1 flaw 5 mechanism)
XACKDEL in Lua           -> reply [1], XLEN 0, PEL empty
XACKDEL of a gone id     -> reply [-1], no error
```

- `XACKDEL key group IDS 1 <id>` (default KEEPREF) acknowledges and deletes in one call, from inside a script. The ready stream's length is therefore the number of undelivered or in-flight entries, not a lifetime count.
- Acknowledging an id that is already gone returns `-1` instead of an error. So `ack.lua`, `retry.lua` and `dead.lua` are safe to repeat, which matters when a worker retries after a timeout.

## SP4: XNACK

Observed:

```
XNACK SILENT -> 1; consumer '', times_delivered 0                      undoes the delivery
XNACK FAIL   -> 1; consumer '', times_delivered 1                      unchanged
XNACK FATAL  -> 1; consumer '', times_delivered 9223372036854775807    LLONG_MAX
after XNACK: '>' only            -> []
after XNACK: CLAIM 60000 at once -> [('…722-0', {'job': '1'}, 1796507111723, 0)]
PEL after that CLAIM             -> consumer c2, times_delivered 1
```

- **Qualification:** a NACKed entry is not delivered by a plain `>` read. It is delivered at once to the next `XREADGROUP … CLAIM`, whatever the threshold, because XNACK clears its owner and sets its delivery time to 0. v2 workers always read with CLAIM, so for this design "deliverable again at once" holds.
- Its reported idle time is then milliseconds since the epoch (delivery time 0). Do not put idle time from a CLAIM read into a histogram without excluding NACKed entries.
- **Modes:**
  - SILENT undoes the delivery count, so the entry reads as never delivered.
  - FAIL keeps the count.
  - FATAL sets it to LLONG_MAX.
- **Graceful shutdown** (DESIGN.md 6.2) uses `XNACK SILENT` for entries read but not yet started, so a deploy does not count as a delivery.
- FATAL is not used: poison detection lives in Postgres (attempt cap, distinct failing workers), where it survives Redis data loss.

## Client decision: RESP2, pinned

redis-py 8 negotiates RESP3 by default:
- It still reshapes most replies back to the RESP2 form, unless `protocol=3` is passed explicitly; then XREADGROUP returns a dict keyed by stream.
- It falls back to RESP2 silently on a server without HELLO.

`app/core/redis_client.py` pins `protocol=2`, so there is one reply shape everywhere and no fallback path. Nothing in this design needs RESP3 (no client-side caching, no push messages). `tests/integration/test_redis_client.py` asserts `resp=2` and the XREADGROUP shape.

## What this changes in the plan

- No fallbacks are needed; DESIGN.md D6 stands as written.
- `renew.lua` = ownership check via XPENDING + `XCLAIM … JUSTID`, atomically.
- `ack.lua` / `retry.lua` / `dead.lua` use `XACKDEL … IDS 1 <id>`; a `-1` reply means already gone and is not an error.
- The worker reads with `xreadgroup(…, claim_min_idle_time=LEASE_MS)` and counts a reclaim when `earlier_deliveries > 0`.
- Shutdown releases unstarted entries with `XNACK … SILENT`.
