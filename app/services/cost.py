"""Job cost in cost units: estimated at submit, corrected after completion.

DRR charges each job's cost against its tenant's deficit, so fairness is in
cost units, not job counts (DESIGN.md D7). The estimate is set by the
server, not the client, so a tenant cannot under-declare to jump ahead; the
correction after completion charges or refunds the difference (ack.lua).

- llm_call: payload["tokens"] (prompt plus expected output) / 1000, rounded
  up, at least 1. Rounding up keeps estimates on the high side: an
  over-estimate is refunded, an under-estimate becomes a debt.
- everything else: 1.
The estimate is capped at MAX_COST_UNITS so it always fits one DRR turn.
"""

from __future__ import annotations

import math
from typing import Any

TOKENS_PER_UNIT = 1_000
TOKEN_PRICED_TYPES = frozenset({"llm_call"})


def from_tokens(tokens: int) -> int:
    return max(1, math.ceil(tokens / TOKENS_PER_UNIT))


def estimate(job_type: str, payload: dict[str, Any], max_cost: int) -> int:
    if job_type not in TOKEN_PRICED_TYPES:
        return 1
    tokens = payload.get("tokens", 0)
    if isinstance(tokens, bool) or not isinstance(tokens, int) or tokens < 0:
        raise ValueError(f"{job_type} needs a non-negative integer 'tokens'")
    return min(from_tokens(tokens), max_cost)


def delta(estimated: int, actual: int | None) -> int:
    """The correction for ack.lua: positive charges, negative refunds."""
    return 0 if actual is None else actual - estimated
