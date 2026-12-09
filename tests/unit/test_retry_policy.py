"""Backoff with full jitter, and the retry-or-dead decision."""

import random

import pytest
from hypothesis import given
from hypothesis import strategies as st

from app.services.retry_policy import (
    POISON_WORKERS,
    attempt_exceeded,
    next_delay_ms,
    on_failure,
)

BASE, CAP = 1_000, 60_000


@given(retry=st.integers(0, 10_000), seed=st.integers())
def test_delay_is_within_the_capped_window(retry, seed):
    d = next_delay_ms(retry, random.Random(seed), BASE, CAP)
    assert 0 <= d < min(CAP, BASE * 2 ** min(retry, 32))


def test_delay_window_doubles_until_the_cap():
    rng = random.Random(0)
    for retry, window in [(0, 1_000), (1, 2_000), (3, 8_000), (6, 60_000)]:
        delays = [next_delay_ms(retry, rng, BASE, CAP) for _ in range(2_000)]
        assert max(delays) < window
        assert max(delays) > 0.9 * window  # jitter spans the whole window


def test_the_rng_makes_delays_reproducible():
    a = [next_delay_ms(4, random.Random(9), BASE, CAP) for _ in range(3)]
    b = [next_delay_ms(4, random.Random(9), BASE, CAP) for _ in range(3)]
    assert a == b


def decide(**over):
    args = {
        "retry_count": 0,
        "max_retries": 5,
        "attempt": 1,
        "max_attempts": 10,
        "distinct_failed_workers": 1,
        "rng": random.Random(0),
        "base_ms": BASE,
        "cap_ms": CAP,
    }
    args.update(over)
    return on_failure(**args)


def test_a_failure_with_retries_left_is_retried_with_a_delay():
    out = decide(retry_count=2)
    assert not out.dead and 0 <= out.delay_ms < 4_000


@pytest.mark.parametrize(
    ("over", "reason"),
    [
        ({"retry_count": 5}, "retries_exhausted"),
        ({"attempt": 10}, "attempt_cap"),
        ({"distinct_failed_workers": POISON_WORKERS}, "poison"),
        # Several reasons at once: the most specific one is recorded.
        ({"retry_count": 5, "distinct_failed_workers": 3}, "poison"),
        ({"retry_count": 5, "attempt": 10}, "attempt_cap"),
    ],
)
def test_dead_letter_reasons(over, reason):
    out = decide(**over)
    assert (out.dead, out.reason) == (True, reason)


def test_max_retries_of_zero_means_no_retry():
    assert decide(max_retries=0).reason == "retries_exhausted"


def test_claim_past_the_attempt_cap():
    assert not attempt_exceeded(10, 10)
    assert attempt_exceeded(11, 10)
