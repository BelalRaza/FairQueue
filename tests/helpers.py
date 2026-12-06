"""Small test helpers. No long fixed sleeps: wait for a condition, with a timeout."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.db import JOBS, db_now


def auth(key: str) -> dict[str, str]:
    return {"X-API-Key": key}


async def wait_for(
    condition: Callable[[], Awaitable[bool]], timeout: float = 10.0, interval: float = 0.05, what: str = "condition"
) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if await condition():
            return
        if loop.time() >= deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {what}")
        await asyncio.sleep(interval)


async def insert_job(
    db: AsyncDatabase, tenant_id: str, *, type_: str = "echo", payload: dict[str, Any] | None = None,
    priority: int = 5, run_at: datetime | None = None, max_attempts: int = 3, timeout_seconds: int = 300,
) -> ObjectId:
    """Insert a ready pending job directly (bypasses the API). run_at defaults to 1 s ago on the DB clock."""
    now = await db_now(db)
    doc = {
        "_id": ObjectId(), "tenant_id": tenant_id, "type": type_, "payload": payload or {}, "priority": priority,
        "status": "pending", "run_at": run_at or now - timedelta(seconds=1), "attempts": 0,
        "max_attempts": max_attempts, "timeout_seconds": timeout_seconds, "fence": 0, "lease_until": None,
        "worker_id": None, "cancel_requested": False, "result": None, "last_error": None, "errors": [],
        "parents": [], "waiting_on": [], "on_parent_failure": "cancel", "canceled_by": None,
        "propagated": True, "needs_reconcile": False, "created_at": now, "updated_at": now,
        "started_at": None, "finished_at": None,
    }
    await db[JOBS].insert_one(doc)
    return doc["_id"]
