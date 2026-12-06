"""Dead-letter queue: list dead jobs and replay them. Every query filters on tenant_id."""

from typing import Annotated

from bson import ObjectId
from fastapi import APIRouter, Query
from pymongo import ReturnDocument

from app.api.deps import DbDep
from app.auth import TenantDep
from app.core.jobs import job_out, parse_object_id
from app.core.propagation import deliver
from app.db import JOBS
from app.errors import AppError
from app.models import JobOut, JobPage

router = APIRouter(tags=["dlq"])

REPLAY_RACE_RETRIES = 3


def _not_found() -> AppError:
    return AppError(404, "not_found", "Job not found")


@router.get("/dlq", response_model=JobPage)
async def list_dlq(
    tenant: TenantDep, db: DbDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[str | None, Query(description="next_cursor from the previous page")] = None,
) -> JobPage:
    """Dead jobs, newest first, keyset-paginated on _id (index tenant_status)."""
    query: dict = {"tenant_id": tenant.id, "status": "dead"}
    if cursor is not None:
        after = parse_object_id(cursor)
        if after is None:
            raise AppError(422, "validation_error", "Invalid cursor", [{"loc": ["query", "cursor"], "msg": "not a cursor", "type": "value_error"}])
        query["_id"] = {"$lt": after}
    docs = await db[JOBS].find(query).sort("_id", -1).limit(limit + 1).to_list(None)
    page, more = docs[:limit], len(docs) > limit
    ids = [d["_id"] for d in page]
    children: dict[ObjectId, list[ObjectId]] = {i: [] for i in ids}
    async for child in db[JOBS].find({"tenant_id": tenant.id, "parents": {"$in": ids}}, {"parents": 1}):
        for parent in child["parents"]:
            if parent in children:
                children[parent].append(child["_id"])
    return JobPage(
        items=[job_out(d, children[d["_id"]]) for d in page],
        next_cursor=str(page[-1]["_id"]) if more else None,
    )


@router.post("/dlq/{job_id}/replay", response_model=JobOut)
async def replay(job_id: str, tenant: TenantDep, db: DbDep) -> JobOut:
    """dead → pending with attempts reset. Replay-first: deliver the dead run's outcome before requeueing.

    Keyed to the dead run's fence F (CLAUDE.md #8): the requeue only matches
    {status: dead, fence: F, propagated: true}. A job that isn't dead → 409; a second replay → 409.
    """
    oid = parse_object_id(job_id)
    if oid is None:
        raise _not_found()
    jobs = db[JOBS]
    for _ in range(REPLAY_RACE_RETRIES):
        doc = await jobs.find_one({"_id": oid, "tenant_id": tenant.id}, {"status": 1, "fence": 1, "propagated": 1})
        if doc is None:
            raise _not_found()
        if doc["status"] != "dead":
            raise AppError(409, "conflict", f"Only dead jobs can be replayed; this job is {doc['status']}",
                           {"status": doc["status"]})
        fence = int(doc["fence"])
        if doc.get("propagated") is False and not await deliver(db, oid, fence, "dead"):
            raise AppError(409, "conflict", "The failure is still being delivered to dependent jobs; retry shortly")
        replayed = await jobs.find_one_and_update(
            {"_id": oid, "tenant_id": tenant.id, "status": "dead", "fence": fence, "propagated": True},
            [{"$set": {
                "status": "pending", "attempts": 0, "run_at": "$$NOW", "lease_until": None,
                "finished_at": None, "cancel_requested": False, "updated_at": "$$NOW",
            }}],
            return_document=ReturnDocument.AFTER,
        )
        if replayed is not None:
            children = [c["_id"] async for c in jobs.find({"parents": oid, "tenant_id": tenant.id}, {"_id": 1})]
            return job_out(replayed, children)
        # Changed between our read and our write (e.g. a concurrent replay): look again.
    raise AppError(409, "conflict", "Job changed during replay; try again")
