from app.config import Settings
from app.core.api_keys import KEY_PREFIX, generate_api_key, hash_api_key
from app.scripts.seed_tenants import DEMO_TENANTS


def test_keys_are_prefixed_random_and_long():
    keys = {generate_api_key() for _ in range(100)}
    assert len(keys) == 100
    assert all(k.startswith(KEY_PREFIX) and len(k) >= 40 for k in keys)


def test_hash_is_stable_sha256_hex():
    assert hash_api_key("ajqb_x") == hash_api_key("ajqb_x")
    assert hash_api_key("ajqb_x") != hash_api_key("ajqb_y")
    assert len(hash_api_key("ajqb_x")) == 64


def test_demo_tenants_fit_the_default_limits():
    settings = Settings(_env_file=None)
    assert len(DEMO_TENANTS) == 5
    assert len({t.name for t in DEMO_TENANTS}) == 5
    assert len({t.weight for t in DEMO_TENANTS}) > 1, "weights must differ"
    for t in DEMO_TENANTS:
        # A bucket smaller than one job's maximum cost could never admit it.
        assert t.burst >= settings.max_cost_units, t.name
        assert t.weight > 0 and t.rate > 0 and t.max_inflight > 0
