"""Cost estimate and correction."""

import pytest

from app.config import get_settings
from app.services import cost

MAX = get_settings().max_cost_units


@pytest.mark.parametrize(
    ("tokens", "units"), [(0, 1), (1, 1), (1_000, 1), (1_001, 2), (42_500, 43)]
)
def test_llm_cost_is_thousands_of_tokens_rounded_up(tokens, units):
    assert cost.estimate("llm_call", {"tokens": tokens}, MAX) == units


def test_llm_cost_is_capped_so_one_job_fits_one_turn():
    assert cost.estimate("llm_call", {"tokens": 10_000_000}, MAX) == MAX


@pytest.mark.parametrize("tokens", [-1, "500", 1.5, True, None])
def test_bad_token_counts_are_rejected(tokens):
    with pytest.raises(ValueError, match="tokens"):
        cost.estimate("llm_call", {"tokens": tokens}, MAX)


def test_a_missing_token_count_costs_one_unit():
    assert cost.estimate("llm_call", {}, MAX) == 1


def test_other_jobs_cost_one_unit_whatever_the_payload_says():
    assert cost.estimate("sleep", {"tokens": 99_000, "cost_units": 50}, MAX) == 1


def test_delta_charges_underestimates_and_refunds_overestimates():
    assert cost.delta(3, 5) == 2
    assert cost.delta(3, 1) == -2
    assert cost.delta(3, None) == 0
