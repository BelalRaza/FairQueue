"""Job endpoints. Every query filters on the caller's tenant_id (tenant isolation)."""

from typing import Any

import hashlib
import json
from typing import Annotated

from fastapi import APIRouter, Header, Query
from pymongo.errors import DuplicateKeyError
from fastapi.responses import JSONResponse
from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase

from app.api.deps import DbDep, SettingsDep
from app.auth import TenantDep
from app.core.jobs import job_out, new_job_doc, parse_object_id
from app.core.propagation import TERMINAL, deliver_if_pending, reconcile_child
from app.db import JOBS, db_now
from app.errors import AppError
from app.models import JobCreate, JobOut, JobPage, JobStatus, StatsOut, StatusCounts

router = APIRouter(tags=["jobs"])

MAX_CHILDREN_LISTED = 1000


def _not_found() -> AppError:
    # Same answer for "does not exist", "belongs to another tenant" and "not a valid id".
    return AppError(404, "not_found", "Job not found")


@router.post("/jobs", status_code=201, response_model=JobOut, responses={200: {"model": JobOut, "description": "Same Idempotency-Key and body: the original job"}, 409: {"description": "Idempotency-Key reused with a different body"}})
async def create_job(
    body: JobCreate, tenant: TenantDep, db: DbDep, settings: SettingsDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=200)] = None,
) -> Any:
    now = await db_now(db)  # run_at / delay_seconds are measured on the DB clock
    parents = await resolve_parents(db, tenant.id, body.depends_on)
    doc = new_job_doc(tenant.id, body, now, settings, parents)
    if idempotency_key is not None:
        # Exactly once by the unique index (tenant_id, idempotency_key), never check-then-insert.
        doc["idempotency_key"] = idempotency_key
        doc["request_fingerprint"] = hashlib.sha256(
            json.dumps(body.model_dump(mode="json"), sort_keys=True).encode()).hexdigest()
        try:
            await db[JOBS].insert_one(doc)
        except DuplicateKeyError:
            existing = await db[JOBS].find_one({"tenant_id": tenant.id, "idempotency_key": idempotency_key})
            if existing is None:  # pragma: no cover - the winner's insert is committed before the error
                raise
            if existing.get("request_fingerprint") != doc["request_fingerprint"]:
                raise AppError(409, "conflict", "Idempotency-Key was already used with a different request body")
            out = job_out(existing, await _children(db, tenant.id, existing["_id"]))
            return JSONResponse(status_code=200, content=out.model_dump(mode="json"))
    else:
        await db[JOBS].insert_one(doc)
    if parents:
        # Recheck parents that finished before this child existed; clears needs_reconcile.
        await reconcile_child(db, doc["_id"])
        doc = await db[JOBS].find_one({"_id": doc["_id"]}) or doc
    return job_out(doc, children=[])


async def resolve_parents(db: AsyncDatabase, tenant_id: str, raw_ids: list[str]) -> list[Any]:
    """Parent ids must be valid ids of EXISTING jobs of the same tenant; anything else is 422."""
    wanted: list[Any] = []
    bad: list[str] = []
    for raw in dict.fromkeys(raw_ids):  # dedupe, keep order
        oid = parse_object_id(raw)
        (wanted.append(oid) if oid is not None else bad.append(raw))
    if wanted:
        found = {d["_id"] async for d in db[JOBS].find({"_id": {"$in": wanted}, "tenant_id": tenant_id}, {"_id": 1})}
        bad += [str(o) for o in wanted if o not in found]
    if bad:
        raise AppError(422, "validation_error", "Unknown parent job(s)",
                       [{"loc": ["body", "depends_on"], "msg": f"unknown job {b}", "type": "value_error"} for b in bad])
    return wanted


@router.get("/jobs", response_model=JobPage)
async def list_jobs(
    tenant: TenantDep, db: DbDep,
    status: JobStatus | None = None,
    type: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[str | None, Query(description="next_cursor from the previous page")] = None,
) -> JobPage:
    """Newest first, keyset pagination on _id (stable under inserts; no skip/offset)."""
    query: dict[str, Any] = {"tenant_id": tenant.id}
    if status is not None:
        query["status"] = status
    if type is not None:
        query["type"] = type
    if cursor is not None:
        after = parse_object_id(cursor)
        if after is None:
            raise AppError(422, "validation_error", "Invalid cursor",
                           [{"loc": ["query", "cursor"], "msg": "not a cursor", "type": "value_error"}])
        query["_id"] = {"$lt": after}
    docs = await db[JOBS].find(query).sort("_id", -1).limit(limit + 1).to_list(None)
    page = docs[:limit]
    return JobPage(items=[job_out(d, []) for d in page],
                   next_cursor=str(page[-1]["_id"]) if len(docs) > limit else None)


@router.get("/stats", response_model=StatsOut)
async def stats(tenant: TenantDep, db: DbDep) -> StatsOut:
    """Job counts by status for the caller's tenant."""
    counts = {s: 0 for s in ("blocked", "pending", "running", "succeeded", "dead", "canceled")}
    async for row in await db[JOBS].aggregate([
        {"$match": {"tenant_id": tenant.id}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}},
    ]):
        counts[row["_id"]] = row["n"]
    return StatsOut(tenant_id=tenant.id, counts=StatusCounts(**counts), total=sum(counts.values()))


@router.get("/jobs/{job_id}", response_model=JobOut)
async def get_job(job_id: str, tenant: TenantDep, db: DbDep) -> JobOut:
    oid = parse_object_id(job_id)
    if oid is None:
        raise _not_found()
    doc = await db[JOBS].find_one({"_id": oid, "tenant_id": tenant.id})
    if doc is None:
        raise _not_found()
    children = [
        c["_id"]
        async for c in db[JOBS].find({"parents": oid, "tenant_id": tenant.id}, {"_id": 1}).limit(MAX_CHILDREN_LISTED)
    ]
    return job_out(doc, children)


CANCEL_RACE_RETRIES = 5

_CANCEL_NOW = [{"$set": {
    "status": "canceled",
    "finished_at": "$$NOW",
    "updated_at": "$$NOW",
    "propagated": False,  # outbox: the cancel still has to reach this job's children
}}]


async def _children(db: AsyncDatabase, tenant_id: str, oid: Any) -> list[Any]:
    return [c["_id"] async for c in db[JOBS].find({"parents": oid, "tenant_id": tenant_id}, {"_id": 1}).limit(MAX_CHILDREN_LISTED)]


@router.post(
    "/jobs/{job_id}/cancel",
    response_model=JobOut,
    responses={202: {"model": JobOut, "description": "Running: cancel requested; the worker stops it"},
               409: {"description": "Already finished"}},
)
async def cancel_job(job_id: str, tenant: TenantDep, db: DbDep) -> Any:
    """pending/blocked → canceled now (200). running → cancel requested (202). finished → 409."""
    oid = parse_object_id(job_id)
    if oid is None:
        raise _not_found()
    jobs = db[JOBS]
    for _ in range(CANCEL_RACE_RETRIES):  # the job can change state between our conditional writes
        doc = await jobs.find_one_and_update(
            {"_id": oid, "tenant_id": tenant.id, "status": {"$in": ["pending", "blocked"]}},
            _CANCEL_NOW, return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            await deliver_if_pending(db, oid)
            doc = await jobs.find_one({"_id": oid, "tenant_id": tenant.id}) or doc
            return job_out(doc, await _children(db, tenant.id, oid))
        doc = await jobs.find_one_and_update(
            {"_id": oid, "tenant_id": tenant.id, "status": "running"},
            {"$set": {"cancel_requested": True}, "$currentDate": {"updated_at": True}},
            return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            out = job_out(doc, await _children(db, tenant.id, oid))
            return JSONResponse(status_code=202, content=out.model_dump(mode="json"))
        doc = await jobs.find_one({"_id": oid, "tenant_id": tenant.id}, {"status": 1})
        if doc is None:
            raise _not_found()
        if doc["status"] in TERMINAL:
            raise AppError(409, "conflict", f"Job is already {doc['status']}", {"status": doc["status"]})
    raise AppError(409, "conflict", "Job kept changing state; try again")
