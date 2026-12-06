import pytest

from app.core.clock import Clock, FakeClock, SystemClock


def test_fake_clock_moves_only_when_advanced():
    clock = FakeClock(start_ms=1_000)
    assert clock.now_ms() == 1_000
    clock.advance(250)
    assert clock.now_ms() == 1_250


def test_fake_clock_refuses_to_go_backwards():
    with pytest.raises(ValueError):
        FakeClock().advance(-1)


def test_system_clock_is_epoch_milliseconds():
    now = SystemClock().now_ms()
    assert 1_600_000_000_000 < now < 4_000_000_000_000


def test_both_satisfy_the_protocol():
    clocks: list[Clock] = [SystemClock(), FakeClock()]
    assert all(isinstance(c.now_ms(), int) for c in clocks)
