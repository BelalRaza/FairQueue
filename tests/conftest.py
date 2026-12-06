"""Shared fixtures. Tests always run against a real MongoDB, in a *_test database."""

from collections.abc import AsyncIterator

import httpx
import pytest
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings, get_settings
from app.db import JOBS, SCHEDULER_STATE, SCHEDULES, TENANTS, ensure_indexes, make_client
from app.main import create_app
from app.seed import seed


@pytest.fixture
def settings() -> Settings:
    s = get_settings()
    # Guard: never wipe the real database.
    assert s.mongo_db.endswith("_test"), f"tests must use a *_test database, got {s.mongo_db!r}"
    return s


@pytest.fixture
def fast_settings(settings: Settings) -> Settings:
    """Short leases and backoff, so lease and retry tests take seconds instead of minutes."""
    return settings.model_copy(update={
        "lease_seconds": 2.0,
        "heartbeat_seconds": 0.5,
        "backoff_base_seconds": 0.2,
        "backoff_cap_seconds": 1.0,
        "idle_poll_min_seconds": 0.01,
        "idle_poll_max_seconds": 0.05,
    })


@pytest.fixture
async def db(settings: Settings) -> AsyncIterator[AsyncDatabase]:
    # A fresh client per test: async clients are bound to the event loop they run on.
    client = make_client(settings)
    database = client[settings.mongo_db]
    await ensure_indexes(database)
    for name in (JOBS, TENANTS, SCHEDULES, SCHEDULER_STATE):
        await database[name].delete_many({})
    yield database
    await client.close()


@pytest.fixture
async def seeded_db(db: AsyncDatabase, settings: Settings) -> AsyncDatabase:
    await seed(db, settings)
    return db


@pytest.fixture
def keys(settings: Settings) -> dict[str, str]:
    return {"alpha": settings.demo_key_alpha, "beta": settings.demo_key_beta, "gamma": settings.demo_key_gamma}


@pytest.fixture
async def api(seeded_db: AsyncDatabase, settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(db=seeded_db, settings=settings)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        yield client
