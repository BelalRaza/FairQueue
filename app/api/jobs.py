"""Job endpoints. Every query filters on the caller's tenant_id (tenant isolation)."""

from fastapi import APIRouter

from app.api.deps import DbDep, SettingsDep
from app.auth import TenantDep
from app.core.jobs import job_out, new_job_doc, parse_object_id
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
