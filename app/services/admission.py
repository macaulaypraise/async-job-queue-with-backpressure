"""Admission: the checks a submit passes before anything is written.

One admit.lua call checks, in order: the tenant's token bucket (429), the
tenant's backlog cap (429), then the class shed flag (503), and charges the
bucket only if all pass. The tenant's own limits come first, so a tenant
over quota always gets 429; and because the shed check runs before the
charge in the same script, a 503 never costs the tenant quota.

Every rejection carries retry_after_ms (DESIGN.md D8):
- quota: exact, the time until the bucket holds enough tokens
- backlog: a fixed 5 s, jittered; how fast the backlog drains is unknown here
- overloaded: the dispatcher's hint (the class's current wait), jittered
  +-20% so rejected clients do not return together, clamped to 1-60 s
- too_large: 0, a retry cannot succeed

Idempotent replays must be answered before this is called, so a replay
never pays quota (companion guide, common mistake 3).
"""

from __future__ import annotations

import random
from typing import TYPE_CHECKING

import structlog

from app.core import metrics
from app.core.exceptions import (
    AdmissionRejected,
    BacklogFull,
    CostExceedsBurst,
    Overloaded,
    QuotaExceeded,
)
from app.services.overload import MAX_RETRY_AFTER_MS, MIN_RETRY_AFTER_MS

if TYPE_CHECKING:
    from app.core.clock import Clock
    from app.core.lua import Scripts
    from app.models import Tenant

log = structlog.get_logger(__name__)

BACKLOG_RETRY_AFTER_MS = 5_000
JITTER = 0.2


def jittered(ms: int, rng: random.Random) -> int:
    """+-20%, clamped to the 1-60 s Retry-After range."""
    spread = ms * rng.uniform(1 - JITTER, 1 + JITTER)
    return max(MIN_RETRY_AFTER_MS, min(MAX_RETRY_AFTER_MS, round(spread)))


async def check(
    scripts: Scripts,
    tenant: Tenant,
    job_class: str,
    cost: int,
    clock: Clock,
    rng: random.Random,
) -> None:
    """Admit a job or raise an AdmissionRejected subclass. Charges on success."""
    r = await scripts.admit(
        str(tenant.id),
        job_class,
        cost,
        clock.now_ms(),
        tenant.rate,
        tenant.burst,
        tenant.backlog_cap,
    )
    if r.allowed:
        return

    error: AdmissionRejected
    match r.reason:
        case "quota":
            error = QuotaExceeded(max(MIN_RETRY_AFTER_MS, r.retry_after_ms))
        case "backlog":
            error = BacklogFull(jittered(BACKLOG_RETRY_AFTER_MS, rng))
        case "overloaded":
            error = Overloaded(jittered(r.retry_after_ms, rng))
        case "too_large":
            error = CostExceedsBurst(0)
        case other:
            raise RuntimeError(f"admit.lua returned an unknown reason: {other!r}")

    metrics.admission_rejections_total.labels(error.reason, job_class).inc()
    log.info(
        "admission.rejected",
        tenant_id=str(tenant.id),
        reason=error.reason,
        retry_after_ms=error.retry_after_ms,
        cost=cost,
        **{"class": job_class},
    )
    raise error
