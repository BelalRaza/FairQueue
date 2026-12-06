"""Seed the demo tenants (weights 1, 1, 3) and the fairness state document.

Idempotent: every write is an upsert keyed by a fixed _id, so running it twice changes nothing.
"""

import asyncio
import logging

from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings, get_settings
from app.db import FAIRNESS_DOC_ID, SCHEDULER_STATE, TENANTS, ensure_indexes, make_client, wait_for_mongo
from app.logsetup import setup_logging
from app.security import hash_api_key

log = logging.getLogger("app.seed")


def demo_tenants(settings: Settings) -> list[tuple[str, int, str]]:
    """(tenant_id, weight, api_key) for each demo tenant."""
    return [
        ("alpha", 1, settings.demo_key_alpha),
        ("beta", 1, settings.demo_key_beta),
        ("gamma", 3, settings.demo_key_gamma),
    ]


async def seed(db: AsyncDatabase, settings: Settings) -> None:
    await ensure_indexes(db)
    for tenant_id, weight, key in demo_tenants(settings):
        # Pipeline update: created_at is set once from the DB clock; updated_at on every run.
        await db[TENANTS].update_one(
            {"_id": tenant_id},
            [{"$set": {
                "name": tenant_id,
                "weight": weight,
                "api_key_hash": hash_api_key(key),
                "created_at": {"$ifNull": ["$created_at", "$$NOW"]},
                "updated_at": "$$NOW",
            }}],
            upsert=True,
        )
    await db[SCHEDULER_STATE].update_one(
        {"_id": FAIRNESS_DOC_ID},
        {"$setOnInsert": {"vclock": 0.0, "vtime": {}}},
        upsert=True,
    )


async def main() -> None:
    settings = get_settings()
    setup_logging(settings.log_level)
    client = make_client(settings)
    db = client[settings.mongo_db]
    try:
        await wait_for_mongo(db, settings.mongo_startup_timeout_seconds)
        await seed(db, settings)
        count = await db[TENANTS].count_documents({})
        log.info("seed complete: %d tenants, fairness state ready", count)
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
