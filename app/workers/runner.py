"""
Shared loop for the v2 background workers (relay, dispatcher, promoter,
reconciler).

Each worker exposes one coroutine, step(), that does at most one unit of
work and reports whether it did any. Production runs step() forever through
run_loop(); tests call step() directly in whatever order they choose, which
is what makes the Stage 8 stateful tests repeatable without sleeping.
"""

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable

import structlog

from app.config import get_settings

logger = structlog.get_logger()

# A step returns True when it did work, False when there was nothing to do.
Step = Callable[[], Awaitable[bool]]


async def run_loop(
    name: str,
    step: Step,
    stop_event: asyncio.Event,
    idle_seconds: float,
) -> None:
    """Call step() until stop_event is set; wait idle_seconds after an idle step."""
    logger.info("worker_started", worker=name)
    try:
        while not stop_event.is_set():
            try:
                did_work = await step()
            except Exception as e:  # a failed step must not kill the process
                logger.error("worker_step_error", worker=name, error=str(e))
                did_work = False
            if did_work:
                continue
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=idle_seconds)
            except TimeoutError:
                pass
    finally:
        logger.info("worker_stopped", worker=name)


def run(name: str, step: Step, idle_seconds: float = 1.0) -> None:
    """Process entry point: run_loop() with SIGTERM/SIGINT wired to a clean stop."""
    # Fail fast: a worker must not start on a configuration the API rejects.
    get_settings()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    async def _main() -> None:
        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop_event.set)
        await run_loop(name, step, stop_event, idle_seconds)

    asyncio.run(_main())
