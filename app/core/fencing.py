"""Fenced writes: every write a worker makes about a job it holds.

Each write is ONE update whose filter carries the whole rule (CLAUDE.md invariant #3):

    {_id, fence: <my token>, status: "running", lease_until > $$NOW}

So a worker whose lease ran out (by the DB clock), or whose job was claimed again (a newer
fence), changes nothing, even in the gap before another worker or maintenance reacts.

Values that come from users or handlers are wrapped in $literal, because these are pipeline
updates: a string such as "$foo" would otherwise be read as a field path.
"""

import logging
import random
from enum import Enum
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.retry import backoff_seconds
from app.db import JOBS

log = logging.getLogger(__name__)

MAX_ERRORS_KEPT = 10
MAX_ERROR_MESSAGE = 2000


class WriteOutcome(str, Enum):
    OK = "ok"              # the write applied
    CANCELED = "canceled"  # a cancel was requested: job finalized as canceled, our write discarded
    LOST = "lost"          # lease expired or job claimed again: nothing written


def live_filter(job_id: ObjectId, token: int) -> dict[str, Any]:
    return {"_id": job_id, "fence": token, "status": "running", "$expr": {"$gt": ["$lease_until", "$$NOW"]}}


FINALIZE_CANCEL = [{"$set": {
    "status": "canceled",
    "lease_until": None,
    "finished_at": "$$NOW",
    "updated_at": "$$NOW",
    "propagated": False,  # outbox: the cancel must still reach this job's children
}}]


async def _fenced_write(db: AsyncDatabase, job_id: ObjectId, token: int, update: list[dict[str, Any]]) -> WriteOutcome:
    jobs = db[JOBS]
    applied = await jobs.update_one({**live_filter(job_id, token), "cancel_requested": {"$ne": True}}, update)
    if applied.matched_count:
        return WriteOutcome.OK
    canceled = await jobs.update_one({**live_filter(job_id, token), "cancel_requested": True}, FINALIZE_CANCEL)
    if canceled.matched_count:
        return WriteOutcome.CANCELED
    return WriteOutcome.LOST


async def heartbeat(db: AsyncDatabase, job_id: ObjectId, token: int, lease_ms: int) -> WriteOutcome:
    """Renew the lease, measured from the DB clock. Fails once the lease has already expired."""
    return await _fenced_write(db, job_id, token, [{"$set": {
        "lease_until": {"$add": ["$$NOW", lease_ms]},
        "updated_at": "$$NOW",
    }}])


async def complete(db: AsyncDatabase, job_id: ObjectId, token: int, result: Any) -> WriteOutcome:
    return await _fenced_write(db, job_id, token, [{"$set": {
        "status": "succeeded",
        "result": {"$literal": result},
        "lease_until": None,
        "finished_at": "$$NOW",
        "updated_at": "$$NOW",
        "propagated": False,  # outbox: children still have to learn about this success
    }}])


def failure_fields(
    job: dict[str, Any], message: str, worker_id: str | None, permanent: bool, settings: Settings,
    rng: random.Random | None = None,
) -> tuple[dict[str, Any], bool, int]:
    """The $set for a failed run: (fields, will_retry, delay_ms). Shared by fail() and lease recovery.

    `job` must be the snapshot taken with this run's fence: `attempts` only changes on a claim, and the
    fence check in the filter guarantees no other claim happened since, so the snapshot is accurate.
    """
    attempt = int(job["attempts"])
    message = message[:MAX_ERROR_MESSAGE]
    error = {"at": "$$NOW", "worker_id": {"$literal": worker_id}, "attempt": attempt, "message": {"$literal": message}}
    errors = {"$slice": [{"$concatArrays": [{"$ifNull": ["$errors", []]}, [error]]}, -MAX_ERRORS_KEPT]}
    retry = not permanent and attempt < int(job["max_attempts"])
    if retry:
        delay_ms = int(1000 * backoff_seconds(attempt, settings.backoff_base_seconds, settings.backoff_cap_seconds, rng,
                                              jitter_min=settings.backoff_jitter_min))
        fields: dict[str, Any] = {"status": "pending", "run_at": {"$add": ["$$NOW", delay_ms]}, "lease_until": None}
    else:
        delay_ms = 0
        fields = {
            "status": "dead",
            "lease_until": None,
            "finished_at": "$$NOW",
            "propagated": False,  # outbox: children must learn about the failure
        }
    fields.update({"last_error": {"$literal": message}, "errors": errors, "updated_at": "$$NOW"})
    return fields, retry, delay_ms


async def fail(
    db: AsyncDatabase,
    job: dict[str, Any],
    token: int,
    message: str,
    worker_id: str,
    permanent: bool,
    settings: Settings,
    rng: random.Random | None = None,
) -> WriteOutcome:
    """Record a failed run: back to pending with a backoff delay, or dead if no attempts are left."""
    fields, retry, delay_ms = failure_fields(job, message, worker_id, permanent, settings, rng)
    outcome = await _fenced_write(db, job["_id"], token, [{"$set": fields}])
    log.info(
        "event=failed job=%s token=%s attempt=%s/%s permanent=%s next=%s delay_ms=%s write=%s",
        job["_id"], token, job["attempts"], job["max_attempts"], permanent, "retry" if retry else "dead",
        delay_ms, outcome.value,
    )
    return outcome


async def release(db: AsyncDatabase, job_id: ObjectId, token: int) -> WriteOutcome:
    """Give the job back on a clean shutdown (SIGTERM): pending now, and the attempt is refunded.

    The fence is NOT lowered (it only ever grows); the next claim raises it again.
    """
    return await _fenced_write(db, job_id, token, [{"$set": {
        "status": "pending",
        "attempts": {"$max": [0, {"$subtract": ["$attempts", 1]}]},
        "run_at": "$$NOW",
        "lease_until": None,
        "worker_id": None,
        "updated_at": "$$NOW",
    }}])
