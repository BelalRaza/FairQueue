"""MongoDB client, collection and index setup, and the database clock.

Rule: every time-based decision (lease start/end/expiry, run_at, cron) uses the DATABASE
server's clock, either as $$NOW inside an update or through db_now() below. Never use the
local wall clock for these.
"""

import asyncio
import logging
from datetime import datetime

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, IndexModel
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

from app.config import Settings

log = logging.getLogger(__name__)

JOBS = "jobs"
TENANTS = "tenants"
SCHEDULES = "schedules"
SCHEDULER_STATE = "scheduler_state"
FAIRNESS_DOC_ID = "fairness"

# Each index serves one named query (see docs/02-architecture.md §4).
JOB_INDEXES = [
    # The claim: equality (tenant) -> sort (priority desc, run_at asc, _id) -> range (run_at).
    # Partial: holds only waiting jobs, so millions of finished jobs never slow the claim.
    IndexModel(
        [("tenant_id", ASCENDING), ("priority", DESCENDING), ("run_at", ASCENDING), ("_id", ASCENDING)],
        name="claim_pending",
        partialFilterExpression={"status": "pending"},
    ),
    # Maintenance: find running jobs whose lease has expired.
    IndexModel(
        [("lease_until", ASCENDING)],
        name="running_by_lease",
        partialFilterExpression={"status": "running"},
    ),
    # Find a job's children without scanning (multikey on the parents array).
    IndexModel([("parents", ASCENDING)], name="children_by_parent"),
    # Exactly one job per (tenant, Idempotency-Key).
    IndexModel(
        [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
        name="idempotency_key_unique",
        unique=True,
        partialFilterExpression={"idempotency_key": {"$type": "string"}},
    ),
    # Exactly one job per (schedule, tick).
    IndexModel(
        [("schedule_id", ASCENDING), ("schedule_tick", ASCENDING)],
        name="cron_tick_unique",
        unique=True,
        partialFilterExpression={"schedule_id": {"$exists": True}},
    ),
    # Listing, DLQ and stats.
    IndexModel([("tenant_id", ASCENDING), ("status", ASCENDING), ("_id", DESCENDING)], name="tenant_status"),
    IndexModel([("tenant_id", ASCENDING), ("type", ASCENDING), ("_id", DESCENDING)], name="tenant_type"),
    IndexModel([("tenant_id", ASCENDING), ("_id", DESCENDING)], name="tenant_recent"),
    # Maintenance: finished jobs whose outcome has not reached their children yet (outbox).
    IndexModel(
        [("finished_at", ASCENDING)],
        name="unpropagated",
        partialFilterExpression={"propagated": False},
    ),
    # Maintenance: children whose parent recheck the API never completed.
    IndexModel(
        [("created_at", ASCENDING)],
        name="needs_reconcile",
        partialFilterExpression={"needs_reconcile": True},
    ),
]

TENANT_INDEXES = [IndexModel([("api_key_hash", ASCENDING)], name="api_key_hash_unique", unique=True)]

SCHEDULE_INDEXES = [
    IndexModel([("enabled", ASCENDING), ("next_run_at", ASCENDING)], name="due"),
    IndexModel([("tenant_id", ASCENDING), ("_id", DESCENDING)], name="tenant_recent"),
]


def make_client(settings: Settings) -> AsyncMongoClient:
    return AsyncMongoClient(
        settings.mongo_uri,
        tz_aware=True,
        serverSelectionTimeoutMS=settings.mongo_server_selection_timeout_ms,
    )


async def wait_for_mongo(db: AsyncDatabase, timeout_s: float) -> None:
    """Retry 'ping' with backoff, so a slow or restarting MongoDB does not crash the process."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s  # monotonic: only measures how long we have waited
    delay = 0.5
    while True:
        try:
            await db.command("ping")
            return
        except PyMongoError as exc:
            if loop.time() >= deadline:
                raise
            log.warning("mongo not ready (%s); retrying in %.1fs", type(exc).__name__, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)


async def ensure_indexes(db: AsyncDatabase) -> None:
    """Create collections and indexes. Idempotent; safe to call from every process at startup."""
    await db[JOBS].create_indexes(JOB_INDEXES)
    await db[TENANTS].create_indexes(TENANT_INDEXES)
    await db[SCHEDULES].create_indexes(SCHEDULE_INDEXES)
    if SCHEDULER_STATE not in await db.list_collection_names():
        try:
            await db.create_collection(SCHEDULER_STATE)
        except PyMongoError:
            pass  # another process created it first


async def db_now(db: AsyncDatabase) -> datetime:
    """The database server's current time (timezone-aware UTC). Never the local clock."""
    reply = await db.command("hello", codec_options=db.codec_options)
    return reply["localTime"]
