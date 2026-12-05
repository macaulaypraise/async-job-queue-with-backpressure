import asyncio

from app.workers.runner import run_loop


async def test_loop_runs_busy_steps_back_to_back_and_stops():
    stop = asyncio.Event()
    calls = 0

    async def step() -> bool:
        nonlocal calls
        calls += 1
        if calls == 3:
            stop.set()
        return True  # always busy: no idle wait between calls

    # idle_seconds is huge: if the loop ever waited, the test would hang.
    await asyncio.wait_for(run_loop("t", step, stop, idle_seconds=3600), timeout=1)
    assert calls == 3


async def test_idle_wait_is_cut_short_by_stop():
    stop = asyncio.Event()

    async def step() -> bool:
        asyncio.get_running_loop().call_soon(stop.set)
        return False  # idle: the loop waits on stop_event, not on the clock

    await asyncio.wait_for(run_loop("t", step, stop, idle_seconds=3600), timeout=1)


async def test_failing_step_does_not_kill_the_loop():
    stop = asyncio.Event()
    calls = 0

    async def step() -> bool:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("boom")
        stop.set()
        return True

    await asyncio.wait_for(run_loop("t", step, stop, idle_seconds=0), timeout=1)
    assert calls == 2


async def test_stub_workers_report_no_work():
    from app.workers import dispatcher, promoter, reconciler, relay

    for module in (relay, dispatcher, promoter, reconciler):
        assert await module.step() is False
