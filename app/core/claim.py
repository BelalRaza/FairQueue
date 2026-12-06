"""The fair, atomic claim: pick a tenant, claim its job and charge the tenant, in ONE short transaction.

Invariants (CLAUDE.md #1, #2, #6):
- The job itself is claimed by exactly ONE find_one_and_update. We never find a job and then
  update it.
- The fairness state (one `scheduler_state` doc) is written LAST in the same transaction. Two
  concurrent claims therefore both write that doc; one gets a write conflict, aborts (its job
  claim rolls back with it) and retries. Scheduling decisions are serialized, and a claim is
  never counted without being charged, or charged without being counted.
- The caller may start the handler only after claim_next() has returned (commit confirmed) AND
  a fenced heartbeat has succeeded.

Fairness is virtual time (stride scheduling, unit cost per claim):
  effective start S = max(vtime[tenant], vclock); serve the lowest S;
  charge: vtime[tenant] = S + 1/weight, vclock = S.
Lifting an idle tenant's old vtime to vclock is what stops it from banking credit.
"""

import asyncio
import logging
import random
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

from app.config import Settings
from app.db import FAIRNESS_DOC_ID, JOBS, SCHEDULER_STATE, TENANTS, db_now

log = logging.getLogger(__name__)

TXN_MAX_ATTEMPTS = 10
COMMIT_MAX_ATTEMPTS = 3

# Inside one tenant: higher priority first, then the job that has been ready longest.
CLAIM_SORT: list[tuple[str, int]] = [("priority", -1), ("run_at", 1), ("_id", 1)]


@dataclass
class ClaimStats:
    """Optional counters for experiments (R7): transactions tried, conflicts, and give-ups."""

    transactions: int = 0
    conflicts: int = 0
    gave_up: int = 0


class ClaimUncertain(Exception):
    """The commit's outcome is unknown. The caller must NOT run the handler; lease expiry recovers the job."""


@dataclass(frozen=True)
class Claim:
    job: dict[str, Any]
    token: int
    tenant_id: str


def claim_filter(tenant_id: str, now: datetime) -> dict[str, Any]:
    """Ready jobs of one tenant. `now` is DB time (read just before the transaction).

    If `now` is a few ms stale, that only makes us more conservative: we never claim early.
    """
    return {"tenant_id": tenant_id, "status": "pending", "run_at": {"$lte": now}}


def claim_update(worker_id: str, lease_ms: int) -> list[dict[str, Any]]:
    return [{"$set": {
        "status": "running",
        "fence": {"$add": [{"$ifNull": ["$fence", 0]}, 1]},        # the new fencing token
        "attempts": {"$add": [{"$ifNull": ["$attempts", 0]}, 1]},  # every claim is one attempt
        "lease_until": {"$add": ["$$NOW", lease_ms]},               # lease measured on the DB clock
        "worker_id": {"$literal": worker_id},
        "started_at": "$$NOW",
        "updated_at": "$$NOW",
    }}]


def fairness_order(tenants: list[dict[str, Any]], state: dict[str, Any]) -> list[tuple[float, str, int]]:
    """(effective start S, tenant_id, weight), lowest S first; ties broken by tenant id."""
    vclock = float(state.get("vclock", 0.0))
    vtime: dict[str, float] = state.get("vtime") or {}
    ranked = [
        (max(float(vtime.get(t["_id"], 0.0)), vclock), t["_id"], max(1, int(t.get("weight", 1))))
        for t in tenants
    ]
    ranked.sort()
    return ranked


async def claim_next(
    db: AsyncDatabase, settings: Settings, worker_id: str, rng: random.Random | None = None,
    stats: ClaimStats | None = None,
) -> Claim | None:
    """Claim the next job fairly, or return None if nothing is ready (or contention persisted)."""
    rng = rng or random.Random()
    for attempt in range(TXN_MAX_ATTEMPTS):
        now = await db_now(db)
        if stats is not None:
            stats.transactions += 1
        try:
            return await _claim_once(db, settings, worker_id, now)
        except PyMongoError as exc:
            if exc.has_error_label("TransientTransactionError"):
                if stats is not None:
                    stats.conflicts += 1
                # Another claim committed first (write conflict on scheduler_state or the job).
                # Back off with jitter instead of retrying in a tight loop.
                await asyncio.sleep(rng.uniform(0, min(0.2, 0.005 * (2 ** attempt))))
                continue
            raise
    if stats is not None:
        stats.gave_up += 1
    log.info("event=claim_contention worker=%s attempts=%s", worker_id, TXN_MAX_ATTEMPTS)
    return None


async def _claim_once(db: AsyncDatabase, settings: Settings, worker_id: str, now: datetime) -> Claim | None:
    lease_ms = int(settings.lease_seconds * 1000)
    async with db.client.start_session() as session:
        await session.start_transaction(read_concern=ReadConcern("snapshot"), write_concern=WriteConcern("majority"))
        try:
            state = await db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID}, session=session) or {}
            tenants = await db[TENANTS].find({}, {"weight": 1}, session=session).to_list(None)
            for start_tag, tenant_id, weight in fairness_order(tenants, state):
                job = await db[JOBS].find_one_and_update(
                    claim_filter(tenant_id, now),
                    claim_update(worker_id, lease_ms),
                    sort=CLAIM_SORT,
                    return_document=ReturnDocument.AFTER,
                    session=session,
                )
                if job is None:
                    continue  # nothing ready for this tenant: one indexed probe, nothing written
                # Charge LAST, in the same transaction.
                await db[SCHEDULER_STATE].update_one(
                    {"_id": FAIRNESS_DOC_ID},
                    {"$set": {f"vtime.{tenant_id}": start_tag + 1.0 / weight, "vclock": start_tag}},
                    upsert=True,
                    session=session,
                )
                if settings.test_pause_before_commit_seconds:
                    log.warning("event=paused_before_commit job=%s tenant=%s", job["_id"], tenant_id)
                    await asyncio.sleep(settings.test_pause_before_commit_seconds)
                await _commit(session)
                return Claim(job=job, token=int(job["fence"]), tenant_id=tenant_id)
            await session.abort_transaction()
            return None
        except BaseException:
            if session.in_transaction:
                try:
                    await session.abort_transaction()
                except PyMongoError:
                    pass
            raise


async def _commit(session: AsyncClientSession) -> None:
    for attempt in range(COMMIT_MAX_ATTEMPTS):
        try:
            await session.commit_transaction()
            return
        except PyMongoError as exc:
            if not exc.has_error_label("UnknownTransactionCommitResult"):
                raise
            if attempt + 1 == COMMIT_MAX_ATTEMPTS:
                raise ClaimUncertain("commit outcome unknown after retries") from exc
