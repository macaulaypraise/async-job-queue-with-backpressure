"""SojournController: shed order (G6), the empty-interval rule, hysteresis."""

import pytest

from app.config import get_settings
from app.core.clock import FakeClock
from app.services.overload import (
    MAX_RETRY_AFTER_MS,
    MIN_RETRY_AFTER_MS,
    SojournController,
)

TARGETS = {"critical": 1_000, "high": 5_000, "normal": 30_000}
INTERVAL = 10_000
IDLE = {"critical": None, "high": None, "normal": None}


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def ctl(clock) -> SojournController:
    return SojournController(TARGETS, INTERVAL, clock.now_ms())


def close(ctl, clock, head_age=None):
    clock.advance(INTERVAL)
    assert ctl.due(clock.now_ms())
    return ctl.tick(clock.now_ms(), head_age or IDLE)


def test_an_idle_system_sheds_nothing(ctl, clock):
    d = close(ctl, clock)
    assert d.shed == {"critical": False, "high": False, "normal": False}
    assert d.retry_after_ms == {}


def test_the_minimum_decides_not_the_maximum(ctl, clock):
    """A burst that is draining has some jobs through quickly: not overload."""
    for ms in (90_000, 45_000, 29_000):
        ctl.observe("normal", ms)
    d = close(ctl, clock)
    assert d.sample_ms["normal"] == 29_000
    assert not d.overloaded["normal"]


def test_normal_over_target_sheds_only_normal(ctl, clock):
    ctl.observe("normal", 31_000)
    d = close(ctl, clock)
    assert d.shed == {"critical": False, "high": False, "normal": True}
    assert d.retry_after_ms == {"normal": 31_000}


def test_high_over_target_sheds_high_and_normal(ctl, clock):
    ctl.observe("high", 6_000)
    ctl.observe("normal", 2_000)
    d = close(ctl, clock)
    assert d.shed == {"critical": False, "high": True, "normal": True}
    # Each shed class is told its own current wait, clamped to at least 1 s.
    assert d.retry_after_ms == {"high": 6_000, "normal": 2_000}


def test_critical_over_target_is_never_shed_itself(ctl, clock):
    ctl.observe("critical", 1_500)
    d = close(ctl, clock)
    assert d.overloaded["critical"]
    assert d.shed == {"critical": False, "high": True, "normal": True}
    # No samples for high or normal: they get the worst overloaded wait.
    assert d.retry_after_ms == {"high": 1_500, "normal": 1_500}


def test_an_interval_with_no_dispatch_uses_the_head_of_line_age(ctl, clock):
    """Nothing dispatched is not 'no wait': a stuck class is overloaded."""
    d = close(ctl, clock, {"critical": None, "high": None, "normal": 40_000})
    assert d.sample_ms["normal"] == 40_000
    assert d.shed["normal"]


def test_a_dispatched_sample_beats_the_head_age(ctl, clock):
    ctl.observe("normal", 100)
    d = close(ctl, clock, {"critical": None, "high": None, "normal": 40_000})
    assert d.sample_ms["normal"] == 100
    assert not d.shed["normal"]


def test_a_flag_clears_after_one_interval_under_target(ctl, clock):
    ctl.observe("normal", 31_000)
    assert close(ctl, clock).shed["normal"]
    ctl.observe("normal", 29_000)
    assert not close(ctl, clock).shed["normal"]


def test_each_interval_starts_empty(ctl, clock):
    ctl.observe("normal", 31_000)
    close(ctl, clock)
    assert not close(ctl, clock).shed["normal"]  # no carry-over


def test_retry_after_is_clamped(ctl, clock):
    ctl.observe("normal", 3_600_000)  # an hour in the queue
    ctl.observe("critical", 1_001)
    d = close(ctl, clock)
    assert d.retry_after_ms["normal"] == MAX_RETRY_AFTER_MS
    ctl.observe("high", 5_001)
    ctl.observe("normal", 10)
    assert close(ctl, clock).retry_after_ms["normal"] == MIN_RETRY_AFTER_MS


def test_due_only_after_a_full_interval(ctl, clock):
    clock.advance(INTERVAL - 1)
    assert not ctl.due(clock.now_ms())
    clock.advance(1)
    assert ctl.due(clock.now_ms())


def test_a_missing_target_is_a_programming_error(clock):
    with pytest.raises(ValueError, match="normal"):
        SojournController({"critical": 1, "high": 1}, INTERVAL, clock.now_ms())


def test_settings_targets_are_accepted(clock):
    s = get_settings()
    ctl = SojournController(
        s.sojourn_target_ms.model_dump(), s.sojourn_interval_ms, clock.now_ms()
    )
    assert ctl.targets_ms == TARGETS
