"""Phase 5 gate: cron exactly one job per tick across 3 schedulers, one catch-up job, schedule API isolation."""

import asyncio
from datetime import timedelta

import httpx
from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.cron import run_cron_once
from app.db import JOBS, SCHEDULES, db_now
from tests.helpers import auth

SCHEDULE = {"name": "nightly", "cron": "* * * * *", "job": {"type": "echo", "payload": {"from": "cron"}}}


async def _make_due(db: AsyncDatabase, schedule_id: str, ago: timedelta) -> None:
    await db[SCHEDULES].update_one({"_id": ObjectId(schedule_id)}, {"$set": {"next_run_at": (await db_now(db)) - ago}})


async def test_cron__three_schedulers_one_job_per_tick(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, settings: Settings
) -> None:
    s = (await api.post("/schedules", json=SCHEDULE, headers=auth(keys["alpha"]))).json()
    for rnd in range(20):
        await _make_due(seeded_db, s["id"], timedelta(seconds=1 + rnd))  # a fresh, distinct due tick
        created = await asyncio.gather(*(run_cron_once(seeded_db, settings) for _ in range(3)))
        assert sum(created) == 1, rnd
        sched = await seeded_db[SCHEDULES].find_one({"_id": ObjectId(s["id"])})
        assert sched["next_run_at"] > await db_now(seeded_db), rnd
    jobs = await seeded_db[JOBS].find({"schedule_id": ObjectId(s["id"])}).to_list(None)
    assert len(jobs) == 20 and len({j["schedule_tick"] for j in jobs}) == 20
    assert all(j["tenant_id"] == "alpha" and j["payload"] == {"from": "cron"} for j in jobs)


async def test_cron__missed_ticks_one_catch_up(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, settings: Settings
) -> None:
    s = (await api.post("/schedules", json=SCHEDULE, headers=auth(keys["alpha"]))).json()
    await _make_due(seeded_db, s["id"], timedelta(minutes=30))  # 30 ticks missed while everything was down
    for _ in range(3):
        await run_cron_once(seeded_db, settings)
    assert await seeded_db[JOBS].count_documents({"schedule_id": ObjectId(s["id"])}) == 1


async def test_cron__disabled_schedule_creates_nothing(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, settings: Settings
) -> None:
    s = (await api.post("/schedules", json=SCHEDULE, headers=auth(keys["alpha"]))).json()
    r = await api.patch(f"/schedules/{s['id']}", json={"enabled": False}, headers=auth(keys["alpha"]))
    assert r.status_code == 200 and r.json()["enabled"] is False
    await _make_due(seeded_db, s["id"], timedelta(seconds=5))
    assert await run_cron_once(seeded_db, settings) == 0


async def test_schedules__validation_and_isolation(api: httpx.AsyncClient, keys: dict[str, str]) -> None:
    bad = await api.post("/schedules", json={**SCHEDULE, "cron": "every minute"}, headers=auth(keys["alpha"]))
    assert bad.status_code == 422
    bad_type = await api.post("/schedules", json={**SCHEDULE, "job": {"type": "nope"}}, headers=auth(keys["alpha"]))
    assert bad_type.status_code == 422
    s = (await api.post("/schedules", json=SCHEDULE, headers=auth(keys["alpha"]))).json()
    assert (await api.get("/schedules", headers=auth(keys["beta"]))).json()["items"] == []
    assert (await api.delete(f"/schedules/{s['id']}", headers=auth(keys["beta"]))).status_code == 404
    assert (await api.patch(f"/schedules/{s['id']}", json={"enabled": False}, headers=auth(keys["beta"]))).status_code == 404
    assert (await api.delete(f"/schedules/{s['id']}", headers=auth(keys["alpha"]))).status_code == 204
    assert (await api.delete(f"/schedules/{s['id']}", headers=auth(keys["alpha"]))).status_code == 404
