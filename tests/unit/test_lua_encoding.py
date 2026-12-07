import pytest

from app.core.lua import LUA_DIR, BacklogEntry, DelayedMember, Keys


def test_backlog_entry_round_trips():
    e = BacklogEntry(
        "4b1e...-uuid", cost=7, enqueued_ms=1_700_000_000_000, deadline_ms=0
    )
    assert BacklogEntry.decode(e.encode()) == e


def test_delayed_member_round_trips_and_matches_promote_lua_format():
    m = DelayedMember("normal", "tenant-uuid", BacklogEntry("job", 2, 10, 20))
    assert m.encode() == "normal|tenant-uuid|job|2|10|20"
    assert DelayedMember.decode(m.encode()) == m


def test_separator_in_a_field_is_rejected():
    with pytest.raises(ValueError):
        BacklogEntry("bad|id", 1, 1).encode()


def test_keys_share_one_prefix_and_never_touch_v1_keys():
    k = Keys()
    names = [
        k.live,
        k.ready,
        k.delayed,
        k.dlq,
        k.inflight,
        k.backlog("high", "t"),
        k.active("high"),
        k.activeset("high"),
        k.deficit("high"),
        k.bucket("t"),
        k.shed("high"),
    ]
    assert all(n.startswith("ajqb:") for n in names)
    assert not any(n.startswith("queue:") for n in names)


def test_every_script_file_is_present():
    assert {p.stem for p in LUA_DIR.glob("*.lua")} >= {
        "admit",
        "relay_push",
        "promote",
        "renew",
        "ack",
        "retry",
        "dead",
        "dispatch",
    }
