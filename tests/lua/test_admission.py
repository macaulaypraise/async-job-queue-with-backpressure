"""services.admission: each rejection, its retry-after, and what it charges."""

import random
import uuid

import pytest
from structlog.testing import capture_logs

from app.core import metrics
from app.core.exceptions import (
    BacklogFull,
    CostExceedsBurst,
    Overloaded,
    QuotaExceeded,
)
from app.models import Tenant
from app.services import admission
from app.services.overload import ShedDecision, publish


@pytest.fixture
def tenant() -> Tenant:
    return Tenant(
        id=uuid.uuid4(),
        name="t",
        api_key_hash="0" * 64,
        tier="standard",
        weight=1,
        rate=1.0,  # 1 cost unit per second
        burst=10,
        backlog_cap=3,
        max_inflight=5,
    )


@pytest.fixture
def rng() -> random.Random:
    return random.Random(42)


async def shed(scripts, redis, normal=True, high=False, hint=7_000):
    flags = {"critical": False, "high": high, "normal": normal}
    await publish(
        redis,
        scripts.keys,
        ShedDecision(
            sample_ms=dict.fromkeys(flags),
            overloaded=flags,
            shed=flags,
            retry_after_ms={c: hint for c, on in flags.items() if on},
        ),
        interval_ms=10_000,
    )


def rejections(reason: str, job_class: str) -> float:
    return metrics.admission_rejections_total.labels(reason, job_class)._value.get()


async def test_admitted_job_is_charged(scripts, redis, clock, rng, tenant):
    await admission.check(scripts, tenant, "normal", 4, clock, rng)
    assert float(await redis.hget(scripts.keys.bucket(str(tenant.id)), "tokens")) == 6


async def test_over_quota_is_429_with_the_exact_wait(scripts, clock, rng, tenant):
    await admission.check(scripts, tenant, "normal", 8, clock, rng)  # 2 left
    before = rejections("quota", "normal")
    with capture_logs() as logs, pytest.raises(QuotaExceeded) as e:
        await admission.check(scripts, tenant, "normal", 5, clock, rng)
    assert (e.value.retry_after_ms, e.value.http_status) == (3_000, 429)
    assert rejections("quota", "normal") == before + 1
    [line] = [x for x in logs if x["event"] == "admission.rejected"]
    assert (line["tenant_id"], line["class"], line["reason"]) == (
        str(tenant.id),
        "normal",
        "quota",
    )


async def test_full_backlog_is_429_and_charges_nothing(
    scripts, redis, clock, rng, tenant
):
    for _ in range(3):
        await redis.rpush(scripts.keys.backlog("high", str(tenant.id)), "x")
    with pytest.raises(BacklogFull) as e:
        await admission.check(scripts, tenant, "normal", 1, clock, rng)
    assert 4_000 <= e.value.retry_after_ms <= 6_000
    assert await redis.exists(scripts.keys.bucket(str(tenant.id))) == 0


async def test_a_job_bigger_than_the_bucket_is_422_with_no_retry(
    scripts, clock, rng, tenant
):
    with pytest.raises(CostExceedsBurst) as e:
        await admission.check(scripts, tenant, "normal", 11, clock, rng)
    assert (e.value.retry_after_ms, e.value.http_status) == (0, 422)


async def test_shed_class_is_503_with_a_jittered_hint_and_no_charge(
    scripts, redis, clock, rng, tenant
):
    await shed(scripts, redis, normal=True, hint=7_000)
    with pytest.raises(Overloaded) as e:
        await admission.check(scripts, tenant, "normal", 1, clock, rng)
    assert e.value.http_status == 503
    assert 5_600 <= e.value.retry_after_ms <= 8_400
    assert await redis.exists(scripts.keys.bucket(str(tenant.id))) == 0


async def test_shedding_normal_still_admits_critical(
    scripts, redis, clock, rng, tenant
):
    """G6 at the door: the overload controller never sheds critical."""
    await shed(scripts, redis, normal=True, high=True)
    await admission.check(scripts, tenant, "critical", 1, clock, rng)
    with pytest.raises(Overloaded):
        await admission.check(scripts, tenant, "high", 1, clock, rng)


async def test_a_tenant_over_quota_gets_429_even_while_shedding(
    scripts, redis, clock, rng, tenant
):
    await admission.check(scripts, tenant, "normal", 10, clock, rng)  # empty
    await shed(scripts, redis, normal=True)
    with pytest.raises(QuotaExceeded):
        await admission.check(scripts, tenant, "normal", 1, clock, rng)


@pytest.mark.parametrize(
    ("hint", "low", "high"), [(100, 1_000, 1_000), (59_000, 47_200, 60_000)]
)
def test_jitter_stays_in_the_retry_after_range(hint, low, high):
    rng = random.Random(1)
    values = [admission.jittered(hint, rng) for _ in range(1_000)]
    assert low <= min(values) and max(values) <= high


async def test_shed_order(scripts, redis, clock, rng, tenant):
    """G6 end to end: controller -> flags -> admission.

    normal's wait goes over its target: normal is refused (503), critical
    and high are admitted. Then critical's wait goes over target: high is
    refused too, and critical is still admitted.
    """
    from app.services.overload import SojournController

    targets = {"critical": 1_000, "high": 5_000, "normal": 30_000}
    ctl = SojournController(targets, 10_000, clock.now_ms())
    idle = dict.fromkeys(targets)

    ctl.observe("normal", 31_000)
    clock.advance(10_000)
    await publish(redis, scripts.keys, ctl.tick(clock.now_ms(), idle), 10_000)
    with pytest.raises(Overloaded):
        await admission.check(scripts, tenant, "normal", 1, clock, rng)
    await admission.check(scripts, tenant, "high", 1, clock, rng)
    await admission.check(scripts, tenant, "critical", 1, clock, rng)

    ctl.observe("critical", 1_500)
    clock.advance(10_000)
    await publish(redis, scripts.keys, ctl.tick(clock.now_ms(), idle), 10_000)
    with pytest.raises(Overloaded):
        await admission.check(scripts, tenant, "high", 1, clock, rng)
    await admission.check(scripts, tenant, "critical", 1, clock, rng)
