"""Job endpoints. Every query filters on the caller's tenant_id (tenant isolation)."""

from typing import Any

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase

from app.api.deps import DbDep, SettingsDep
from app.auth import TenantDep
from app.core.jobs import job_out, new_job_doc, parse_object_id
from app.core.propagation import TERMINAL, deliver_if_pending
from app.db import JOBS, db_now
from app.errors import AppError
from app.models import JobCreate, JobOut

router = APIRouter(tags=["jobs"])

MAX_CHILDREN_LISTED = 1000


def _not_found() -> AppError:
    # Same answer for "does not exist", "belongs to another tenant" and "not a valid id".
    return AppError(404, "not_found", "Job not found")


@router.post("/jobs", status_code=201, response_model=JobOut)
async def create_job(body: JobCreate, tenant: TenantDep, db: DbDep, settings: SettingsDep) -> JobOut:
    now = await db_now(db)  # run_at / delay_seconds are measured on the DB clock
    doc = new_job_doc(tenant.id, body, now, settings)
    await db[JOBS].insert_one(doc)
    return job_out(doc, children=[])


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
