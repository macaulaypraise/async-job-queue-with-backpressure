"""Scheduling guarantees G4, G5, G7 and work conservation (DESIGN.md 9.1).

Run on DrrModel, which the property test holds dispatch.lua to; the model
is fast enough to dispatch tens of thousands of jobs per test.
"""

import random
from collections import defaultdict

from app.core.lua import BacklogEntry
from app.services.fair_scheduler import CLASSES, DispatchParams, DrrModel

NOW = 1_000_000
QUANTUM, MAX_COST = 100, 20


def params(**over) -> DispatchParams:
    base = {
        "ready_bound": 8,
        "batch": 64,
        "tenant_quantum": QUANTUM,
        "class_credit": DispatchParams.class_credits(
            {"critical": 60, "high": 30, "normal": 10}, MAX_COST
        ),
        "default_weight": 1,
        "default_max_inflight": 1000,
    }
    base.update(over)
    return DispatchParams(**base)


class Feeder:
    """Keeps tenants backlogged with random costs."""

    def __init__(self, m: DrrModel, seed: int) -> None:
        self.m, self.rng, self.n = m, random.Random(seed), 0

    def top_up(self, tenant: str, job_class: str = "normal", depth: int = 50) -> None:
        q = self.m.backlog.get((job_class, tenant))
        while q is None or len(q) < depth:
            self.n += 1
            cost = self.rng.randint(1, MAX_COST)
            self.m.push(tenant, job_class, BacklogEntry(f"j{self.n}", cost, NOW))
            q = self.m.backlog[(job_class, tenant)]


def drain(m: DrrModel) -> None:
    for e in list(m.ready):
        m.ack(e.job_id)


def test_drr_share_bound():
    """G4: weights 1, 2, 4, all backlogged, mixed costs. After every dispatch
    the gap in served / weight between any two tenants stays below
    QUANTUM + 2 x MAX_COST / min weight: one turn's credit plus the most a
    tenant can be ahead or behind by carrying deficit. It does not grow."""
    weights = {"a": 1, "b": 2, "c": 4}
    bound = QUANTUM + 2 * MAX_COST / min(weights.values())
    for seed in range(5):
        m = DrrModel(params())
        for t, w in weights.items():
            m.set_cfg(t, weight=w, max_inflight=1000)
        feed = Feeder(m, seed)
        served = dict.fromkeys(weights, 0)
        worst = 0.0
        for _ in range(2000):
            for t in weights:
                feed.top_up(t)
            for d in m.dispatch(NOW).dispatched:
                served[d.tenant] += d.cost
                norm = [served[t] / w for t, w in weights.items()]
                worst = max(worst, max(norm) - min(norm))
            drain(m)
        assert worst <= bound, f"seed {seed}: gap {worst:.1f} > {bound}"
        total = sum(served.values())
        shares = {t: served[t] / total for t in weights}
        for t, w in weights.items():  # long-run share matches weight share
            assert abs(shares[t] - w / 7) < 0.01, shares


def test_jain_index_is_one_for_backlogged_tenants():
    weights = {"a": 1, "b": 1, "c": 2, "d": 2, "e": 4}  # the demo tenants
    m = DrrModel(params())
    for t, w in weights.items():
        m.set_cfg(t, weight=w, max_inflight=1000)
    feed = Feeder(m, 7)
    served = dict.fromkeys(weights, 0)
    for _ in range(2000):
        for t in weights:
            feed.top_up(t)
        for d in m.dispatch(NOW).dispatched:
            served[d.tenant] += d.cost
        drain(m)
    x = [served[t] / w for t, w in weights.items()]
    jain = sum(x) ** 2 / (len(x) * sum(v * v for v in x))
    assert jain > 0.999


def test_no_starvation():
    """G5: with every class backlogged, normal is served within one class
    cycle, and over time each class gets its quantum's share of cost."""
    m = DrrModel(params())
    feed = Feeder(m, 3)
    credit = m.params.class_credit
    served = defaultdict(int)
    before_first_normal = None
    for _ in range(3000):
        for c in CLASSES:
            feed.top_up("a", c)
        for d in m.dispatch(NOW).dispatched:
            if d.job_class == "normal" and before_first_normal is None:
                before_first_normal = served["critical"] + served["high"]
            served[d.job_class] += d.cost
        drain(m)
    assert before_first_normal is not None
    assert before_first_normal <= credit["critical"] + credit["high"]
    total = sum(served.values())
    for c, q in {"critical": 0.6, "high": 0.3, "normal": 0.1}.items():
        assert abs(served[c] / total - q) < 0.01, dict(served)


def test_work_conserving():
    """A lone tenant with the smallest weight, in the smallest class, still
    fills every free ready slot."""
    m = DrrModel(params())
    feed = Feeder(m, 11)
    for _ in range(500):
        feed.top_up("a", "normal")
        free = m.params.ready_bound - len(m.ready)
        assert len(m.dispatch(NOW).dispatched) == free
        drain(m)


def test_expired_never_starts():
    """G7: across random deadlines, nothing past its deadline is dispatched,
    and every expired job leaves Redis's live set."""
    rng = random.Random(5)
    m = DrrModel(params(ready_bound=4))
    now = NOW
    for i in range(3000):
        deadline = rng.choice([0, now - 1, now, now + 50, now + 5000])
        m.push(
            rng.choice("abc"),
            rng.choice(CLASSES),
            BacklogEntry(f"j{i}", rng.randint(1, MAX_COST), now, deadline),
        )
        if i % 3 == 0:
            now += rng.randint(0, 100)
            deadlines = {e.job_id: e.deadline_ms for q in m.backlog.values() for e in q}
            out = m.dispatch(now)
            for d in out.dispatched:
                assert not 0 < deadlines[d.job_id] <= now
            for e in out.expired:
                assert 0 < deadlines[e.job_id] <= now
                assert e.job_id not in m.live
            drain(m)


def test_capped_tenant_does_not_bank_credit():
    """Trap 2 end to end: a tenant held at its cap while another works gains
    nothing; released, its first turn is at most one quantum."""
    m = DrrModel(params())
    m.set_cfg("a", weight=1, max_inflight=1)
    feed = Feeder(m, 13)
    feed.top_up("a")
    feed.top_up("b")
    m.dispatch(NOW)
    held = [e for e in m.ready if e.tenant == "a"]
    assert len(held) == 1
    deficit_when_capped = m.deficit["normal"]["a"]
    for _ in range(200):
        feed.top_up("b")
        for e in [e for e in m.ready if e.tenant == "b"]:
            m.ack(e.job_id)
        m.dispatch(NOW)
        assert m.deficit["normal"]["a"] == deficit_when_capped
    m.set_cfg("a", weight=1, max_inflight=1000)
    m.ack(held[0].job_id)
    drain(m)
    burst = 0
    while True:
        out = m.dispatch(NOW)
        mine = [d for d in out.dispatched if d.tenant == "a"]
        burst += sum(d.cost for d in mine)
        drain(m)
        if any(d.tenant == "b" for d in out.dispatched[len(mine) :]) or len(mine) < len(
            out.dispatched
        ):
            break
    assert burst <= QUANTUM + deficit_when_capped
