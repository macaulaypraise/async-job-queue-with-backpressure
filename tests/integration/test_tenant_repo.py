"""Tenant lookup by key hash and limit updates."""

import uuid

import pytest

from app.repositories import tenant_repo
from tests.integration.factories import add, make_tenant


async def test_lookup_by_key_hash(db):
    t = make_tenant()
    await add(db, t)
    assert (await tenant_repo.get_by_api_key_hash(db, t.api_key_hash)).id == t.id
    assert await tenant_repo.get_by_api_key_hash(db, "0" * 64) is None


async def test_update_limits_changes_only_the_named_fields(db):
    t = make_tenant()
    await add(db, t)
    updated = await tenant_repo.update_limits(db, t.id, weight=4, rate=12.5)
    await db.commit()
    assert (updated.weight, updated.rate, updated.burst) == (4, 12.5, 100)
    await db.refresh(t)
    assert (t.weight, t.rate) == (4, 12.5)


async def test_update_limits_rejects_fields_that_are_not_limits(db):
    t = make_tenant()
    await add(db, t)
    with pytest.raises(ValueError, match="api_key_hash"):
        await tenant_repo.update_limits(db, t.id, api_key_hash="x")


async def test_update_limits_of_an_unknown_tenant_returns_none(db):
    assert await tenant_repo.update_limits(db, uuid.uuid4(), weight=2) is None


async def test_list_all_is_ordered_by_name(db):
    a, b = make_tenant("b"), make_tenant("a")
    await add(db, a, b)
    assert [t.name for t in await tenant_repo.list_all(db)] == sorted([a.name, b.name])
