"""Phase 0: foundation checks, plus spikes R3 and R8 kept as permanent tests (docs/03-decision-log.md)."""

from datetime import timedelta

import httpx
from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.db import FAIRNESS_DOC_ID, JOBS, SCHEDULER_STATE, TENANTS, db_now, ensure_indexes
from app.main import create_app
from app.security import hash_api_key
from app.seed import seed


async def test_db_clock__db_now_returns_timezone_aware_server_time(db: AsyncDatabase) -> None:
    now = await db_now(db)
    assert now.tzinfo is not None
    # Cross-check against $$NOW written by the server itself.
    await db[JOBS].update_one({"_id": "clock-probe"}, [{"$set": {"t": "$$NOW"}}], upsert=True)
    doc = await db[JOBS].find_one({"_id": "clock-probe"})
    assert abs(doc["t"] - now) < timedelta(seconds=5)


async def test_indexes__ensure_indexes_is_idempotent_and_claim_index_is_partial(db: AsyncDatabase) -> None:
    await ensure_indexes(db)  # second run must not fail
    info = await db[JOBS].index_information()
    assert info["claim_pending"]["key"] == [("tenant_id", 1), ("priority", -1), ("run_at", 1), ("_id", 1)]
    assert info["claim_pending"]["partialFilterExpression"] == {"status": "pending"}
    assert info["idempotency_key_unique"]["unique"] is True
    assert info["cron_tick_unique"]["unique"] is True


async def test_seed__running_twice_gives_three_hashed_tenants_and_one_state_doc(
    db: AsyncDatabase, settings: Settings
) -> None:
    await seed(db, settings)
    await seed(db, settings)
    tenants = await db[TENANTS].find().sort("_id").to_list()
    assert [(t["_id"], t["weight"]) for t in tenants] == [("alpha", 1), ("beta", 1), ("gamma", 3)]
    alpha = tenants[0]
    assert alpha["api_key_hash"] == hash_api_key(settings.demo_key_alpha)
    assert alpha["api_key_hash"] != settings.demo_key_alpha  # stored hashed, not plain
    assert await db[SCHEDULER_STATE].count_documents({"_id": FAIRNESS_DOC_ID}) == 1


async def test_health__returns_200_when_db_is_up(db: AsyncDatabase, settings: Settings) -> None:
    app = create_app(db=db, settings=settings)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "api": "up", "db": "up"}


async def test_errors__unknown_route_uses_error_envelope(db: AsyncDatabase, settings: Settings) -> None:
    app = create_app(db=db, settings=settings)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        resp = await client.get("/nope")
    assert resp.status_code == 404
    assert resp.json()["error"]["code"] == "not_found"


async def test_spike_r3__find_one_and_update_accepts_pipeline_update_and_sort(db: AsyncDatabase) -> None:
    """R3: one atomic op can pick the best job (sort) and claim it with a server-side pipeline."""
    for i, prio in enumerate([1, 5, 3]):
        await db[JOBS].insert_one({"_id": f"j{i}", "status": "pending", "priority": prio, "fence": 0, "attempts": 0})
    lease_ms = 30_000
    claimed = await db[JOBS].find_one_and_update(
        {"status": "pending"},
        [{"$set": {
            "status": "running",
            "fence": {"$add": ["$fence", 1]},
            "attempts": {"$add": ["$attempts", 1]},
            "started_at": "$$NOW",
            "lease_until": {"$add": ["$$NOW", lease_ms]},
        }}],
        sort=[("priority", -1), ("_id", 1)],
        return_document=ReturnDocument.AFTER,
    )
    assert claimed["_id"] == "j1" and claimed["priority"] == 5
    assert claimed["status"] == "running" and claimed["fence"] == 1 and claimed["attempts"] == 1
    assert claimed["lease_until"] - claimed["started_at"] == timedelta(milliseconds=lease_ms)


async def test_spike_r8__expr_now_filter_rejects_write_on_expired_lease(db: AsyncDatabase) -> None:
    """R8: the LIVE filter's `lease_until > $$NOW` check works inside a single update."""
    now = await db_now(db)
    await db[JOBS].insert_many([
        {"_id": "expired", "status": "running", "fence": 1, "lease_until": now - timedelta(seconds=5)},
        {"_id": "live", "status": "running", "fence": 1, "lease_until": now + timedelta(seconds=60)},
    ])

    def live(job_id: str, token: int) -> dict:
        return {"_id": job_id, "fence": token, "status": "running", "$expr": {"$gt": ["$lease_until", "$$NOW"]}}

    expired = await db[JOBS].update_one(live("expired", 1), {"$set": {"result": "late"}})
    fresh = await db[JOBS].update_one(live("live", 1), {"$set": {"result": "ok"}})
    stale_token = await db[JOBS].update_one(live("live", 0), {"$set": {"result": "zombie"}})
    assert (expired.matched_count, fresh.matched_count, stale_token.matched_count) == (0, 1, 0)
    assert (await db[JOBS].find_one({"_id": "live"}))["result"] == "ok"
