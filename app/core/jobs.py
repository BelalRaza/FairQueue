"""Job documents: building new ones and turning stored ones into API responses."""

from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from bson.errors import InvalidId

from app.config import Settings
from app.models import JobCreate, JobOut


def parse_object_id(raw: str) -> ObjectId | None:
    """None for anything that is not a valid ObjectId. The API turns that into 404, never 422."""
    try:
        return ObjectId(raw)
    except (InvalidId, TypeError):
        return None


def new_job_doc(tenant_id: str, body: JobCreate, now: datetime, settings: Settings) -> dict[str, Any]:
    """A pending job. `now` must come from the database clock (db_now)."""
    run_at = body.run_at if body.run_at is not None else now + timedelta(seconds=body.delay_seconds or 0)
    return {
        "_id": ObjectId(),
        "tenant_id": tenant_id,
        "type": body.type,
        "payload": body.payload,
        "priority": body.priority,
        "status": "pending",
        "run_at": run_at,
        "attempts": 0,
        "max_attempts": body.max_attempts or settings.default_max_attempts,
        "timeout_seconds": body.timeout_seconds or settings.default_timeout_seconds,
        "fence": 0,
        "lease_until": None,
        "worker_id": None,
        "cancel_requested": False,
        "result": None,
        "last_error": None,
        "errors": [],
        "parents": [],
        "waiting_on": [],
        "on_parent_failure": "cancel",
        "canceled_by": None,
        # propagated:false exists ONLY on finished jobs whose outcome has not reached children yet.
        "propagated": True,
        "needs_reconcile": False,
        "created_at": now,
        "updated_at": now,
        "started_at": None,
        "finished_at": None,
    }


def job_out(doc: dict[str, Any], children: list[ObjectId]) -> JobOut:
    return JobOut(
        id=str(doc["_id"]),
        tenant_id=doc["tenant_id"],
        type=doc["type"],
        payload=doc.get("payload") or {},
        priority=doc["priority"],
        status=doc["status"],
        run_at=doc["run_at"],
        attempts=doc.get("attempts", 0),
        max_attempts=doc["max_attempts"],
        timeout_seconds=doc["timeout_seconds"],
        fencing_token=doc.get("fence", 0),
        result=doc.get("result"),
        last_error=doc.get("last_error"),
        errors=doc.get("errors") or [],
        parents=[str(p) for p in doc.get("parents") or []],
        children=[str(c) for c in children],
        on_parent_failure=doc.get("on_parent_failure", "cancel"),
        cancel_requested=bool(doc.get("cancel_requested")),
        canceled_by=str(doc["canceled_by"]) if doc.get("canceled_by") else None,
        worker_id=doc.get("worker_id"),
        lease_until=doc.get("lease_until"),
        created_at=doc["created_at"],
        updated_at=doc["updated_at"],
        started_at=doc.get("started_at"),
        finished_at=doc.get("finished_at"),
    )
