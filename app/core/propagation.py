"""Outcome delivery (the outbox). A terminal job carries propagated:false until its outcome has
reached its children; marking it delivered is keyed to the run that produced it (CLAUDE.md #7).

Phase 2 scope: jobs cannot have children yet (POST /jobs takes no parents until Phase 4), so
delivery is only "mark complete". If a job DOES have children, it is left undelivered and logged;
Phase 4 adds the unblock / cascade step here, before the mark.
"""

import logging
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.db import JOBS

log = logging.getLogger(__name__)

TERMINAL = ("succeeded", "dead", "canceled")


async def deliver(db: AsyncDatabase, job_id: ObjectId, fence: int, status: str) -> bool:
    """Deliver run (fence, status)'s outcome to the children, then mark it delivered. Idempotent.

    Returns True when the outcome is known to be delivered (by us or by someone before us).
    """
    if await db[JOBS].find_one({"parents": job_id}, {"_id": 1}) is not None:
        log.warning("event=propagation_deferred job=%s reason=children_need_phase4", job_id)
        return False
    marked = await db[JOBS].update_one(
        {"_id": job_id, "fence": fence, "status": status, "propagated": False},
        {"$set": {"propagated": True}},
    )
    if marked.matched_count:
        return True
    # 0 matched: already delivered by someone else, or the job has moved on to a newer run.
    current = await db[JOBS].find_one({"_id": job_id}, {"fence": 1, "status": 1, "propagated": 1})
    return bool(current and current.get("fence") == fence and current.get("status") == status
                and current.get("propagated") is True)


async def deliver_if_pending(db: AsyncDatabase, job_id: ObjectId) -> bool:
    """Deliver whatever finished run of this job is still undelivered (used right after a terminal write)."""
    doc: dict[str, Any] | None = await db[JOBS].find_one(
        {"_id": job_id, "status": {"$in": list(TERMINAL)}, "propagated": False}, {"fence": 1, "status": 1}
    )
    if doc is None:
        return True
    return await deliver(db, job_id, int(doc["fence"]), doc["status"])
