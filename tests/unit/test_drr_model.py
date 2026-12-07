"""DrrModel: one test per DRR trap (companion guide, Stage 6).

The property test holds dispatch.lua to this model, so these pin both.
Trap 7 (ring and set in step) is checked on Redis by that property test.
"""

from hypothesis import given
from hypothesis import strategies as st

from app.config import get_settings
from app.core.lua import BacklogEntry
from app.services.fair_scheduler import (
    BATCH,
    CLASSES,
    IDLE,
    READY_FULL,
    DispatchParams,
    DrrModel,
)

NOW = 10_000


def params(**over) -> DispatchParams:
    base = {
        "ready_bound": 100,
        "batch": 100,
        "tenant_quantum": 5,
        "class_credit": {"critical": 100, "high": 100, "normal": 100},
        "default_weight": 1,
        "default_max_inflight": 100,
    }
    base.update(over)
    return DispatchParams(**base)


def fill(m: DrrModel, tenant: str, costs, job_class="normal", deadline=0) -> None:
    for i, cost in enumerate(costs):
        m.push(
            tenant,
            job_class,
            BacklogEntry(f"{tenant}{i}{job_class}", cost, 0, deadline),
        )


def drain(m: DrrModel) -> None:
    for e in list(m.ready):
        m.ack(e.job_id)


def test_trap1_a_tenant_is_credited_once_per_turn_across_calls():
    m = DrrModel(params(ready_bound=1))
    fill(m, "a", [1, 1, 1])
    assert m.dispatch(NOW).stop == READY_FULL
    assert m.deficit["normal"]["a"] == 4  # credited 5, paid 1
    drain(m)
    m.dispatch(NOW)  # same turn resumes: no second credit
    assert m.deficit["normal"]["a"] == 3


def test_trap2_a_capped_tenant_is_not_credited():
    m = DrrModel(params(ready_bound=10))
    m.set_cfg("a", weight=1, max_inflight=1)
    fill(m, "a", [1, 1, 1])
    fill(m, "b", [1] * 50)
    m.dispatch(NOW)
    before = m.deficit["normal"]["a"]
    for _ in range(20):  # a stays capped (its job is never acked)
        for e in [e for e in m.ready if e.tenant == "b"]:
            m.ack(e.job_id)
        m.dispatch(NOW)
    assert m.deficit["normal"]["a"] == before


def test_trap3_an_emptied_backlog_leaves_no_credit():
    m = DrrModel(params())
    fill(m, "a", [1])
    m.dispatch(NOW)
    assert "a" not in m.deficit["normal"]
    assert "a" not in m.ring["normal"]


def test_trap4_expired_jobs_cost_nothing_and_never_start():
    m = DrrModel(params())
    fill(m, "a", [3, 3], deadline=NOW)  # due exactly now: expired
    fill(m, "b", [2])
    out = m.dispatch(NOW)
    assert [e.job_id for e in out.expired] == ["a0normal", "a1normal"]
    assert [d.job_id for d in out.dispatched] == ["b0normal"]
    assert not {"a0normal", "a1normal"} & m.live
    assert "a" not in m.deficit["normal"]  # left with its credit, not charged


@given(quanta=st.tuples(*[st.integers(1, 100)] * 3), max_cost=st.integers(1, 500))
def test_trap5_every_class_credit_covers_the_largest_job(quanta, max_cost):
    q = dict(zip(CLASSES, quanta, strict=True))
    credit = DispatchParams.class_credits(q, max_cost)
    assert min(credit.values()) >= max_cost
    # Ratios between classes are the configured quanta.
    unit = credit["critical"] // q["critical"]
    assert all(credit[c] == q[c] * unit for c in CLASSES)


def test_default_settings_credit_600_300_100():
    p = DispatchParams.from_settings(get_settings())
    assert p.class_credit == {"critical": 600, "high": 300, "normal": 100}


def test_trap6_a_call_is_bounded_by_batch():
    m = DrrModel(params(batch=3))
    fill(m, "a", [1] * 10)
    out = m.dispatch(NOW)
    assert (len(out.dispatched), out.stop) == (3, BATCH)


def test_trap6_a_call_with_only_capped_tenants_ends():
    m = DrrModel(params())
    for t in "abc":
        m.set_cfg(t, weight=1, max_inflight=1)
        fill(m, t, [1, 1])
    m.dispatch(NOW)  # one each, then all capped
    out = m.dispatch(NOW)
    assert (out.dispatched, out.stop) == ([], IDLE)


def test_a_job_the_tenant_cannot_afford_waits_for_its_next_turn():
    m = DrrModel(params(tenant_quantum=4))
    fill(m, "a", [3, 3])
    fill(m, "b", [1])
    out = m.dispatch(NOW)
    # a pays 3 of 4, rotates; b runs; a's second turn has 1 + 4 = 5.
    assert [d.job_id for d in out.dispatched] == ["a0normal", "b0normal", "a1normal"]


def test_classes_take_turns_in_order():
    m = DrrModel(params(class_credit={"critical": 2, "high": 2, "normal": 2}))
    for c in CLASSES:
        fill(m, "a", [1] * 3, job_class=c)
    out = m.dispatch(NOW)
    assert [d.job_class for d in out.dispatched] == (
        ["critical"] * 2 + ["high"] * 2 + ["normal"] * 2
    ) * 1 + ["critical", "high", "normal"]


def test_underestimated_cost_is_paid_back_before_the_next_job():
    """An ack that reports a higher actual cost leaves a debt. With b also
    waiting, a must sit out turns until fresh credit covers the debt."""

    def calls_until_a_runs_again(delta: int) -> int:
        m = DrrModel(params(ready_bound=1))
        fill(m, "a", [1] * 5)
        fill(m, "b", [5] * 50)
        m.dispatch(NOW)  # a0
        m.ack(m.ready[0].job_id, cost_delta=delta)
        for n in range(1, 50):
            out = m.dispatch(NOW)
            drain(m)
            if any(d.tenant == "a" for d in out.dispatched):
                return n
        raise AssertionError("a never ran again")

    assert calls_until_a_runs_again(0) == 1  # its turn had credit left
    assert calls_until_a_runs_again(12) > 2  # 5 - 1 - 12 = -8: two turns owed
