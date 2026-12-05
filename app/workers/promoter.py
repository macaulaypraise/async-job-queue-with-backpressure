"""
Promoter: moves due retries from the delayed set back to their tenant
backlogs with promote.lua.

Stage 2 stub: the process starts, idles and stops cleanly on SIGTERM so the
Compose service exists and check-infra can see it. The real step() lands in
Stage 8.
"""

from app.workers.runner import run


async def step() -> bool:
    """Do one unit of work. Stub: there is never any work yet."""
    return False


if __name__ == "__main__":
    run("promoter", step)
