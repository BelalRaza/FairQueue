"""Shared fixtures. Tests always run against a real MongoDB, in a *_test database."""

from collections.abc import AsyncIterator

import pytest
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings, get_settings
from app.db import JOBS, SCHEDULER_STATE, SCHEDULES, TENANTS, ensure_indexes, make_client


@pytest.fixture
def settings() -> Settings:
    s = get_settings()
    # Guard: never wipe the real database.
    assert s.mongo_db.endswith("_test"), f"tests must use a *_test database, got {s.mongo_db!r}"
    return s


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
