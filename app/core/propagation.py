"""Outcome delivery (the outbox): a finished job's outcome reaches its children exactly once.

A terminal write sets propagated:false in the same update (CLAUDE.md #7). Delivery then applies the
outcome to every child and marks the run delivered with {_id, fence:F, status:S, propagated:false},
so a slow, stale deliverer can never mark a NEWER run's outcome as delivered.

Per child (one atomic update each, all idempotent):
  parent succeeded, or failed with child policy "continue"
      -> remove parent from waiting_on; blocked -> pending when the list becomes empty (CLAUDE.md #10)
  parent dead/canceled, child policy "cancel"
      -> blocked -> canceled, canceled_by=parent, propagated:false IN THE SAME WRITE (the child now
         owns its subtree's cascade; maintenance resumes from it after a crash)
  parent dead/canceled, child policy "hold" -> nothing (stays blocked; a replayed parent can unblock it)

The cascade is a BFS with a `seen` set (diamond-safe); the status:"blocked" filter makes a second,
concurrent cascade a no-op. The graph is acyclic and only blocked jobs are touched, so it terminates.
"""

import logging
from collections import deque
from datetime import timedelta
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.db import JOBS, db_now

log = logging.getLogger(__name__)

TERMINAL = ("succeeded", "dead", "canceled")
FAILED = ("dead", "canceled")


def _resolve_update(parent_id: ObjectId) -> list[dict[str, Any]]:
    return [
        {"$set": {"waiting_on": {"$setDifference": ["$waiting_on", [parent_id]]}, "updated_at": "$$NOW"}},
        {"$set": {"status": {"$cond": [{"$eq": [{"$size": "$waiting_on"}, 0]}, "pending", "$status"]}}},
    ]


async def apply_to_child(db: AsyncDatabase, parent_id: ObjectId, parent_status: str, child: dict[str, Any]) -> bool:
    """Apply one parent's terminal outcome to one child. Returns True if the child was cascade-canceled."""
    jobs = db[JOBS]
    policy = child.get("on_parent_failure", "cancel")
    if parent_status == "succeeded" or (parent_status in FAILED and policy == "continue"):
        await jobs.update_one({"_id": child["_id"], "status": "blocked", "waiting_on": parent_id},
                              _resolve_update(parent_id))
        return False
    if parent_status in FAILED and policy == "cancel":
        canceled = await jobs.update_one(
            {"_id": child["_id"], "status": "blocked"},
            [{"$set": {"status": "canceled", "canceled_by": parent_id, "finished_at": "$$NOW",
                       "updated_at": "$$NOW", "propagated": False}}],
        )
        return bool(canceled.modified_count)
    return False  # hold


async def deliver(db: AsyncDatabase, job_id: ObjectId, fence: int, status: str) -> bool:
    """Deliver run (fence, status)'s outcome to its children (cascading), then mark it delivered.

    Returns True when this run's outcome is known to be delivered (by us or earlier).
    """
    jobs = db[JOBS]
    queue: deque[tuple[ObjectId, int, str]] = deque([(job_id, fence, status)])
    seen: set[ObjectId] = set()
    while queue:
        pid, pfence, pstatus = queue.popleft()
        if pid in seen:
            continue
        seen.add(pid)
        # Only an undelivered outcome of THIS run is applied. Safe to check first: replay only accepts
        # propagated:true, so while this is false the job cannot move on to a newer run.
        if await jobs.find_one({"_id": pid, "fence": pfence, "status": pstatus, "propagated": False}, {"_id": 1}) is None:
            continue
        async for child in jobs.find({"parents": pid, "status": "blocked"},
                                     {"on_parent_failure": 1, "fence": 1}):
            if await apply_to_child(db, pid, pstatus, child):
                log.info("event=cascade_cancel job=%s canceled_by=%s", child["_id"], pid)
                queue.append((child["_id"], int(child.get("fence", 0)), "canceled"))
        await jobs.update_one({"_id": pid, "fence": pfence, "status": pstatus, "propagated": False},
                              {"$set": {"propagated": True}})
    current = await jobs.find_one({"_id": job_id}, {"fence": 1, "status": 1, "propagated": 1})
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


async def reconcile_child(db: AsyncDatabase, child_id: ObjectId) -> None:
    """Recheck a newly inserted child against parents that may have finished before it existed.

    Runs right after the insert (API) and, if the API died first, from maintenance. Each step is the
    same idempotent per-child update the parents' own delivery uses, so whichever runs second sees
    the other. Clears needs_reconcile last.
    """
    jobs = db[JOBS]
    child = await jobs.find_one({"_id": child_id}, {"waiting_on": 1, "on_parent_failure": 1, "status": 1})
    if child is None:
        return
    if child.get("status") == "blocked":
        async for parent in jobs.find({"_id": {"$in": child.get("waiting_on") or []}, "status": {"$in": list(TERMINAL)}},
                                      {"status": 1}):
            if await apply_to_child(db, parent["_id"], parent["status"], child):
                await deliver_if_pending(db, child_id)
                break
    await jobs.update_one({"_id": child_id, "needs_reconcile": True}, {"$set": {"needs_reconcile": False}})


async def repair(db: AsyncDatabase, grace_seconds: float, limit: int = 100) -> dict[str, int]:
    """Maintenance: finish outcome deliveries and child rechecks that a crash left behind."""
    cutoff = (await db_now(db)) - timedelta(seconds=grace_seconds)
    jobs = db[JOBS]
    delivered = reconciled = 0
    async for doc in jobs.find({"propagated": False, "finished_at": {"$lte": cutoff}}, {"fence": 1, "status": 1}).limit(limit):
        if doc.get("status") in TERMINAL:
            await deliver(db, doc["_id"], int(doc.get("fence", 0)), doc["status"])
            delivered += 1
    async for doc in jobs.find({"needs_reconcile": True, "created_at": {"$lte": cutoff}}, {"_id": 1}).limit(limit):
        await reconcile_child(db, doc["_id"])
        reconciled += 1
    return {"delivered": delivered, "reconciled": reconciled}
