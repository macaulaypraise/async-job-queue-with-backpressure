"""
Reconciler: expires overdue QUEUED jobs and re-relays jobs that Postgres
holds but Redis has lost.

Stage 2 stub: the process starts, idles and stops cleanly on SIGTERM so the
Compose service exists and check-infra can see it. The real step() lands in
Stage 8.
"""

from app.workers.runner import run


async def step() -> bool:
    """Do one unit of work. Stub: there is never any work yet."""
    return False


if __name__ == "__main__":
    run("reconciler", step)
