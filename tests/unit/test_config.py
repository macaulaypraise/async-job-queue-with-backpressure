import os
import subprocess
import sys
from pathlib import Path

import pytest
from pydantic import BaseModel, ValidationError

from app.config import Settings, get_settings

REPO_ROOT = Path(__file__).resolve().parents[2]


def make(**overrides) -> Settings:
    """Settings from defaults plus overrides, ignoring any local .env file."""
    return Settings(_env_file=None, **overrides)


# ── Defaults ─────────────────────────────────────────────────────────────────


def test_defaults_load_and_are_valid():
    s = make()
    assert s.class_quanta.critical == 60
    assert s.class_quanta.high == 30
    assert s.class_quanta.normal == 10
    assert s.sojourn_target_ms.critical == 1000
    assert s.sojourn_target_ms.high == 5000
    assert s.sojourn_target_ms.normal == 30000
    assert s.tenant_quantum >= s.max_cost_units
    assert s.lease_renew_ms == s.lease_ms // 3
    assert s.tenant_defaults.max_inflight == 20


def test_get_settings_loads_in_the_test_environment():
    get_settings.cache_clear()
    assert get_settings().app_env == "test"


def test_priority_weights_sum_to_100():
    s = make()
    assert s.weight_critical + s.weight_high + s.weight_normal == 100


def test_watermark_relationship():
    s = make()
    assert s.high_watermark > s.low_watermark


# ── Environment parsing ──────────────────────────────────────────────────────


def test_nested_values_come_from_double_underscore_env(monkeypatch):
    monkeypatch.setenv("SOJOURN_TARGET_MS__HIGH", "7000")
    monkeypatch.setenv("TENANT_DEFAULTS__MAX_INFLIGHT", "5")
    monkeypatch.setenv("CLASS_QUANTA__NORMAL", "15")
    s = make()
    assert s.sojourn_target_ms.high == 7000
    assert s.sojourn_target_ms.critical == 1000  # untouched siblings keep defaults
    assert s.tenant_defaults.max_inflight == 5
    assert s.class_quanta.normal == 15


def test_unknown_env_file_keys_are_ignored(tmp_path, monkeypatch):
    """A .env copied from .env.example carries HOST_*_PORT for compose."""
    env_file = tmp_path / ".env"
    env_file.write_text("HOST_API_PORT=8000\nHOST_GRAFANA_PORT=3000\n")
    monkeypatch.chdir(tmp_path)
    Settings()  # must not raise extra_forbidden


def test_unknown_app_env_is_rejected():
    with pytest.raises(ValidationError, match="app_env"):
        make(app_env="staging")


def test_non_positive_values_are_rejected():
    with pytest.raises(ValidationError, match="lease_ms"):
        make(lease_ms=0)


# ── Relationships ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"tenant_quantum": 50, "max_cost_units": 100}, "TENANT_QUANTUM"),
        ({"ready_bound": 2, "worker_count": 4}, "READY_BOUND"),
        (
            {"sojourn_target_ms": {"critical": 5000, "high": 5000, "normal": 30000}},
            "SOJOURN_TARGET_MS",
        ),
        ({"lease_ms": 2000}, "LEASE_MS"),
        ({"max_attempts": 5, "max_retries": 5}, "MAX_ATTEMPTS"),
        ({"backoff_base_ms": 90000, "backoff_cap_ms": 60000}, "BACKOFF_BASE_MS"),
        (
            {"tenant_defaults": {"burst": 50}, "max_cost_units": 100},
            "TENANT_DEFAULTS__BURST",
        ),
        ({"stuck_after_s": 30, "lease_ms": 30000}, "STUCK_AFTER_S"),
        ({"high_watermark": 100, "low_watermark": 100}, "HIGH_WATERMARK"),
        ({"weight_critical": 50}, "must be 100"),
    ],
)
def test_invalid_relationship_is_rejected_with_a_named_reason(overrides, expected):
    with pytest.raises(ValidationError, match=expected):
        make(**overrides)


def test_every_problem_is_reported_at_once():
    with pytest.raises(ValidationError) as exc:
        make(tenant_quantum=10, max_attempts=1, stuck_after_s=1)
    message = str(exc.value)
    for name in ("TENANT_QUANTUM", "MAX_ATTEMPTS", "STUCK_AFTER_S"):
        assert name in message


# ── Startup gate ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "entry",
    [
        ["-c", "import app.main"],  # the API (uvicorn imports this module)
        ["-m", "app.workers.relay"],  # every v2 worker goes through runner.run()
    ],
)
def test_process_refuses_to_start_on_bad_config(entry, tmp_path):
    env = {**os.environ, "TENANT_QUANTUM": "50", "MAX_COST_UNITS": "100"}
    result = subprocess.run(
        [sys.executable, *entry],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0
    assert "TENANT_QUANTUM (50) must be >= MAX_COST_UNITS (100)" in result.stderr


# ── .env.example ─────────────────────────────────────────────────────────────


def _documented_keys() -> set[str]:
    keys = set()
    for line in (REPO_ROOT / ".env.example").read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            keys.add(line.split("=", 1)[0].lower())
    return keys


def test_env_example_loads_and_matches_the_defaults(monkeypatch):
    for key in _documented_keys():  # the env example must win over CI/test env
        monkeypatch.delenv(key.upper(), raising=False)
    from_file = Settings(_env_file=REPO_ROOT / ".env.example")
    assert from_file.model_dump() == make().model_dump()


def test_every_setting_is_documented_in_env_example():
    documented = _documented_keys()
    missing = []
    for name, field in Settings.model_fields.items():
        sub = field.annotation
        if isinstance(sub, type) and issubclass(sub, BaseModel):
            missing += [
                f"{name}__{child}"
                for child in sub.model_fields
                if f"{name}__{child}" not in documented
            ]
        elif name not in documented:
            missing.append(name)
    assert not missing, f"add to .env.example: {[m.upper() for m in missing]}"
