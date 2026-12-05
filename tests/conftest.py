"""Root test configuration: environment and settings only.

Fixtures that need Redis or Postgres live in tests/integration/conftest.py,
so tests/unit runs with no services up.
"""

import os

from dotenv import load_dotenv

from app.config import get_settings

# ── 1. Load test environment variables ───────────────────────────────────────
load_dotenv(".env.test", override=True)

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL")

if not TEST_DATABASE_URL or not TEST_REDIS_URL:
    raise RuntimeError(
        "Missing required test environment variables. "
        "Ensure .env.test is loaded or variables are exported in CI."
    )

os.environ["DATABASE_URL"] = TEST_DATABASE_URL
os.environ["REDIS_URL"] = TEST_REDIS_URL
os.environ["APP_ENV"] = "test"

# ── 2. Reload settings ───────────────────────────────────────────────────────
get_settings.cache_clear()
settings = get_settings()
