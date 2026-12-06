"""Lease recovery: run inside every worker's maintenance loop. No separate cleanup service.

An expired lease is a FAILED ATTEMPT (CLAUDE.md #13): backoff and retry, dead when attempts are used
up (this is what stops a poison job that keeps killing workers), or canceled if a cancel was requested.

Each recovery is a compare-and-set keyed to the run's fence, with expiry checked by the DB clock in
the same filter. It is the exact complement of the LIVE filter (lease_until > $$NOW), so a job is
always either writable by its holder or recoverable, never both. Two workers racing to recover the
same job: one matches, the other matches nothing.
"""

import logging
import random
from typing import Any

from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.fencing import FINALIZE_CANCEL, failure_fields
from app.core.propagation import deliver_if_pending
from app.db import JOBS, db_now

log = logging.getLogger(__name__)

RECOVERY_BATCH = 100


def expired_filter(job_id: Any, fence: int) -> dict[str, Any]:
    return {"_id": job_id, "fence": fence, "status": "running", "$expr": {"$lte": ["$lease_until", "$$NOW"]}}


async def recover_expired(
    db: AsyncDatabase, settings: Settings, rng: random.Random | None = None, limit: int = RECOVERY_BATCH
) -> list[tuple[Any, str]]:
    """Recover up to `limit` expired leases. Returns [(job_id, "retry" | "dead" | "canceled")]."""
    now = await db_now(db)
    candidates = await db[JOBS].find(
        {"status": "running", "lease_until": {"$lte": now}},
        {"fence": 1, "attempts": 1, "max_attempts": 1, "worker_id": 1},
    ).sort("lease_until", 1).limit(limit).to_list(None)
    recovered: list[tuple[Any, str]] = []
    for job in candidates:
        outcome = await _recover_one(db, job, settings, rng)
        if outcome is not None:
            recovered.append((job["_id"], outcome))
    return recovered


async def _recover_one(db: AsyncDatabase, job: dict[str, Any], settings: Settings, rng: random.Random | None) -> str | None:
    jobs = db[JOBS]
    fence = int(job["fence"])
    canceled = await jobs.update_one({**expired_filter(job["_id"], fence), "cancel_requested": True}, FINALIZE_CANCEL)
    if canceled.matched_count:
        outcome = "canceled"
    else:
        holder = job.get("worker_id")
        fields, retry, delay_ms = failure_fields(
            job, f"lease expired (held by {holder})", holder, permanent=False, settings=settings, rng=rng
        )
        failed = await jobs.update_one(
            {**expired_filter(job["_id"], fence), "cancel_requested": {"$ne": True}}, [{"$set": fields}]
        )
        if not failed.matched_count:
            return None  # another worker recovered it first, or it is no longer expired
        outcome = "retry" if retry else "dead"
    log.warning("event=lease_expired job=%s token=%s attempt=%s/%s next=%s",
                job["_id"], fence, job["attempts"], job["max_attempts"], outcome)
    if outcome != "retry":
        await deliver_if_pending(db, job["_id"])
    return outcome
