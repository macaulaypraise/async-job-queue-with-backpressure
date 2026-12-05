"""
Stage 5 spikes SP1-SP4: prove, on a live Redis >= 8.8, the stream behaviours
the v2 lease protocol depends on, before any Lua is written on top of them.

    make spikes                                  # compose Redis on HOST_REDIS_PORT
    SPIKE_REDIS_URL=redis://host:6379/15 uv run python spikes/redis_streams.py

Uses one scratch database (default 15) and FLUSHES it. It reads only
SPIKE_REDIS_URL, never REDIS_URL, so a dev setting cannot point it at real
data. Prints what it
observed, asserts each claim, and exits non-zero if any claim fails. The
outcomes are recorded in docs/spikes.md.

This is a throwaway proof, not application code: it sleeps on the wall clock
(the lease thresholds are tens of milliseconds) and is not part of pytest.
"""

import asyncio
import os
import sys
import time
from collections.abc import Awaitable, Callable

from redis.asyncio import Redis

_PORT = os.environ.get("HOST_REDIS_PORT", "6379")
URL = os.environ.get("SPIKE_REDIS_URL", f"redis://localhost:{_PORT}/15")
S, G = "spike:s", "g"
LLONG_MAX = 2**63 - 1

Spike = Callable[[Redis, Callable[[str], None]], Awaitable[None]]

# Ownership-checked renewal: the shape renew.lua will take (DESIGN.md 6.2).
RENEW_LUA = """
local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #p == 0 or p[1][2] ~= ARGV[2] then return 0 end
redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'JUSTID')
return 1
"""

# Ack-and-delete inside a script: the shape ack.lua will take.
ACKDEL_LUA = """
return redis.call('XACKDEL', KEYS[1], ARGV[1], 'IDS', 1, ARGV[2])
"""


async def fresh(r: Redis) -> None:
    await r.flushdb()
    await r.xgroup_create(S, G, id="0", mkstream=True)


async def pel(r: Redis, entry_id: str) -> dict | None:
    rows = await r.xpending_range(S, G, min=entry_id, max=entry_id, count=1)
    return rows[0] if rows else None


async def read(
    r: Redis, consumer: str, *, claim_ms: int | None = None, count: int = 10
):
    """XREADGROUP through the redis-py 8.2 wrapper the worker will use.

    With claim_min_idle_time the wrapper tells its parser to keep the two
    extra CLAIM fields; execute_command("XREADGROUP", ..., "CLAIM", ...)
    does not, and they are silently dropped (shown in SP1).
    """
    reply = await r.xreadgroup(
        G, consumer, {S: ">"}, count=count, claim_min_idle_time=claim_ms
    )
    return reply[0][1] if reply else []


def sleep_ms(ms: int) -> None:
    time.sleep(ms / 1000)


# ── SP1: XREADGROUP ... CLAIM ────────────────────────────────────────────────


async def sp1(r: Redis, note: Callable[[str], None]) -> None:
    await fresh(r)
    e1 = await r.xadd(S, {"job": "1"})
    first = await read(r, "c1")
    note(f"c1 reads '>'                     -> {first}")

    early = await read(r, "c2", claim_ms=100)
    note(f"c2 CLAIM 100 at once             -> {early}  (idle < 100 ms: nothing)")
    assert early == []

    sleep_ms(150)
    late = await read(r, "c2", claim_ms=100)
    note(f"c2 CLAIM 100 after 150 ms        -> {late}")
    assert len(late) == 1 and late[0][0] == e1
    assert len(late[0]) == 4, "claimed entries carry [id, fields, idle_ms, deliveries]"
    idle_ms, earlier = int(late[0][2]), int(late[0][3])
    # The 4th field counts deliveries before this one (the PEL then says 2).
    assert idle_ms >= 100 and earlier == 1
    owner = await pel(r, e1)
    note(f"PEL after reclaim                -> {owner}")
    assert owner["consumer"] == "c2" and owner["times_delivered"] == 2

    # Order: an idle pending entry before a new one?
    await fresh(r)
    old = await r.xadd(S, {"job": "old"})
    await read(r, "c1")
    new = await r.xadd(S, {"job": "new"})
    sleep_ms(150)
    one = await read(r, "c2", claim_ms=100, count=1)
    note(f"COUNT 1, idle old + new waiting  -> {one}")
    assert one[0][0] == old, "the idle pending entry is served before new entries"
    rest = await read(r, "c2", claim_ms=100, count=10)
    note(f"next read                        -> {rest}")
    assert rest[0][0] == new and int(rest[0][3]) == 0, "new entries report 0 deliveries"

    # Pitfall: the generic command path drops the CLAIM fields.
    await fresh(r)
    e3 = await r.xadd(S, {"job": "3"})
    await read(r, "c1")
    sleep_ms(150)
    generic = await r.execute_command(
        "XREADGROUP", "GROUP", G, "c2", "CLAIM", "100", "STREAMS", S, ">"
    )
    note(f"execute_command(... CLAIM ...)   -> {generic[0][1]}  (fields dropped)")
    assert generic[0][1][0][0] == e3 and len(generic[0][1][0]) == 2


# ── SP2: XCLAIM ... JUSTID as a renewal ──────────────────────────────────────


async def sp2(r: Redis, note: Callable[[str], None]) -> None:
    await fresh(r)
    e1 = await r.xadd(S, {"job": "1"})
    await read(r, "c1")
    sleep_ms(120)
    before = await pel(r, e1)
    await r.xclaim(S, G, "c1", 0, [e1], justid=True)
    after = await pel(r, e1)
    note(f"before JUSTID                    -> {before}")
    note(f"after  JUSTID                    -> {after}")
    assert before["time_since_delivered"] >= 100
    assert after["time_since_delivered"] < 50, "idle time reset"
    assert after["times_delivered"] == before["times_delivered"], "counter unchanged"
    assert after["consumer"] == "c1"

    # A bare XCLAIM is not a renewal: it steals the entry from its owner.
    stolen = await r.xclaim(S, G, "c2", 0, [e1])
    steal = await pel(r, e1)
    note(
        f"bare XCLAIM by c2                -> owner {steal['consumer']}, "
        f"deliveries {steal['times_delivered']} ({len(stolen)} entry returned)"
    )
    assert steal["consumer"] == "c2" and steal["times_delivered"] == 2

    # Ownership-checked renewal, atomically, in Lua.
    renew = r.register_script(RENEW_LUA)
    by_owner = await renew(keys=[S], args=[G, "c2", e1])
    by_old_owner = await renew(keys=[S], args=[G, "c1", e1])
    final = await pel(r, e1)
    note(
        f"renew.lua by owner c2 / by c1    -> {by_owner} / {by_old_owner}; "
        f"owner still {final['consumer']}"
    )
    assert (by_owner, by_old_owner) == (1, 0) and final["consumer"] == "c2"


# ── SP3: XACKDEL from Lua ────────────────────────────────────────────────────


async def sp3(r: Redis, note: Callable[[str], None]) -> None:
    await fresh(r)
    e1 = await r.xadd(S, {"job": "1"})
    await read(r, "c1")
    await r.xack(S, G, e1)
    note(
        f"XACK alone                       -> XLEN {await r.xlen(S)}, "
        f"PEL {await pel(r, e1)}  (v1 flaw 5: acked entries stay counted)"
    )
    assert await r.xlen(S) == 1

    await fresh(r)
    e2 = await r.xadd(S, {"job": "2"})
    await read(r, "c1")
    ackdel = r.register_script(ACKDEL_LUA)
    reply = await ackdel(keys=[S], args=[G, e2])
    note(
        f"XACKDEL in Lua                   -> reply {reply}, XLEN {await r.xlen(S)}, "
        f"PEL {await pel(r, e2)}"
    )
    assert reply == [1] and await r.xlen(S) == 0 and await pel(r, e2) is None

    again = await ackdel(keys=[S], args=[G, e2])
    note(f"XACKDEL of a gone id             -> reply {again}  (no error)")
    assert again == [-1]


# ── SP4: XNACK ───────────────────────────────────────────────────────────────


async def sp4(r: Redis, note: Callable[[str], None]) -> None:
    for mode, expect in (("SILENT", 0), ("FAIL", 1), ("FATAL", LLONG_MAX)):
        await fresh(r)
        e1 = await r.xadd(S, {"job": "1"})
        await read(r, "c1")
        n = await r.xnack(S, G, mode, e1)
        p = await pel(r, e1)
        note(f"XNACK {mode:<6}                     -> {n}; PEL {p}")
        assert n == 1 and p["times_delivered"] == expect
        assert not p["consumer"], "NACKed entries have no owner"

    # Released at once? Not to a plain '>' read; at once to CLAIM, any threshold.
    await fresh(r)
    e1 = await r.xadd(S, {"job": "1"})
    await read(r, "c1")
    await r.xnack(S, G, "SILENT", e1)
    plain = await read(r, "c2")
    claimed = await read(r, "c2", claim_ms=60_000)
    note(f"after XNACK: '>' only            -> {plain}")
    note(f"after XNACK: CLAIM 60000 at once -> {claimed}")
    assert plain == [] and claimed[0][0] == e1
    # The 4th field counts earlier deliveries; SILENT undid the only one.
    assert int(claimed[0][3]) == 0, "after SILENT the entry reads as never delivered"
    # Its idle field is ms since the epoch: XNACK set its delivery time to 0.
    assert int(claimed[0][2]) > 10**12
    after = await pel(r, e1)
    note(f"PEL after that CLAIM             -> {after}")
    assert after["consumer"] == "c2" and after["times_delivered"] == 1


async def main() -> int:
    r = Redis.from_url(URL, decode_responses=True, protocol=2)
    info = await r.info("server")
    version = info["redis_version"]
    print(f"Redis {version} at {URL}\n")
    failures = 0
    spikes: list[tuple[str, Spike]] = [
        ("SP1 XREADGROUP CLAIM redelivers idle entries", sp1),
        ("SP2 XCLAIM JUSTID renews without counting", sp2),
        ("SP3 XACKDEL from Lua acks and deletes", sp3),
        ("SP4 XNACK releases for immediate reclaim", sp4),
    ]
    try:
        for title, spike in spikes:
            print(title)
            try:
                await spike(r, lambda line: print("   ", line))
                print("    PASS\n")
            except AssertionError as e:
                failures += 1
                print(f"    FAIL: {e}\n")
    finally:
        await r.flushdb()
        await r.aclose()
    print(f"{len(spikes) - failures}/{len(spikes)} spikes passed on Redis {version}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
