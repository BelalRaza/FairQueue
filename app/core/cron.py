"""Cron: runs in every worker. Exactly one job per due tick, at most one catch-up job after downtime.

For each enabled schedule with next_run_at = T <= now (DB clock):
  1. INSERT the job with (schedule_id, schedule_tick=T). The unique index makes duplicates fail, so
     three workers racing on the same tick create one job (never check-then-insert).
  2. THEN compare-and-set next_run_at: {_id, next_run_at: T} -> first tick AFTER now. Losers match 0.
Insert-before-advance: a crash between the steps loses nothing; the next pass re-inserts (deduped)
and advances. After downtime T is old: one job for T, then jump past now -> at most one catch-up.
"""

import logging
from datetime import datetime, timezone
from typing import Any

from croniter import croniter
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import DuplicateKeyError

from app.config import Settings
from app.db import JOBS, SCHEDULES, db_now

log = logging.getLogger(__name__)


def next_tick_after(expr: str, after: datetime) -> datetime:
    nxt = croniter(expr, after.astimezone(timezone.utc)).get_next(datetime)
    return nxt if nxt.tzinfo else nxt.replace(tzinfo=timezone.utc)


def job_from_template(schedule: dict[str, Any], tick: datetime, now: datetime, settings: Settings) -> dict[str, Any]:
    t = schedule["job"]
    return {
        "tenant_id": schedule["tenant_id"], "type": t["type"], "payload": t.get("payload") or {},
        "priority": t.get("priority", 5), "status": "pending", "run_at": now, "attempts": 0,
        "max_attempts": t.get("max_attempts") or settings.default_max_attempts,
        "timeout_seconds": t.get("timeout_seconds") or settings.default_timeout_seconds,
        "fence": 0, "lease_until": None, "worker_id": None, "cancel_requested": False, "result": None,
        "last_error": None, "errors": [], "parents": [], "waiting_on": [], "on_parent_failure": "cancel",
        "canceled_by": None, "propagated": True, "needs_reconcile": False,
        "schedule_id": schedule["_id"], "schedule_tick": tick,
        "created_at": now, "updated_at": now, "started_at": None, "finished_at": None,
    }


async def run_cron_once(db: AsyncDatabase, settings: Settings, limit: int = 100) -> int:
    """Process due schedules once. Returns how many jobs THIS call created."""
    now = await db_now(db)
    created = 0
    due = await db[SCHEDULES].find({"enabled": True, "next_run_at": {"$lte": now}}).limit(limit).to_list(None)
    for schedule in due:
        tick = schedule["next_run_at"]
        try:
            await db[JOBS].insert_one(job_from_template(schedule, tick, now, settings))
            created += 1
            log.info("event=cron_job schedule=%s tick=%s", schedule["_id"], tick.isoformat())
        except DuplicateKeyError:
            pass  # another worker created this tick's job
        await db[SCHEDULES].update_one(
            {"_id": schedule["_id"], "next_run_at": tick},
            {"$set": {"next_run_at": next_tick_after(schedule["cron"], now)}},
        )
    return created
