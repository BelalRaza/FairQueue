"""Schedules: create, list, enable/disable, delete. Every query filters on tenant_id."""

from typing import Annotated, Any

from fastapi import APIRouter, Query, Response
from pymongo import ReturnDocument

from app.api.deps import DbDep
from app.auth import TenantDep
from app.core.cron import next_tick_after
from app.core.jobs import parse_object_id
from app.db import SCHEDULES, db_now
from app.errors import AppError
from app.models import ScheduleCreate, ScheduleOut, SchedulePage, ScheduleUpdate

router = APIRouter(tags=["schedules"])


def _out(d: dict[str, Any]) -> ScheduleOut:
    return ScheduleOut(id=str(d["_id"]), tenant_id=d["tenant_id"], name=d.get("name", ""), cron=d["cron"],
                       job=d["job"], enabled=d["enabled"], next_run_at=d["next_run_at"], created_at=d["created_at"])


def _not_found() -> AppError:
    return AppError(404, "not_found", "Schedule not found")


@router.post("/schedules", status_code=201, response_model=ScheduleOut)
async def create_schedule(body: ScheduleCreate, tenant: TenantDep, db: DbDep) -> ScheduleOut:
    now = await db_now(db)
    doc = {"tenant_id": tenant.id, "name": body.name, "cron": body.cron, "job": body.job.model_dump(),
           "enabled": body.enabled, "next_run_at": next_tick_after(body.cron, now), "created_at": now}
    await db[SCHEDULES].insert_one(doc)
    return _out(doc)


@router.get("/schedules", response_model=SchedulePage)
async def list_schedules(tenant: TenantDep, db: DbDep, limit: Annotated[int, Query(ge=1, le=200)] = 50,
                         cursor: str | None = None) -> SchedulePage:
    query: dict[str, Any] = {"tenant_id": tenant.id}
    if cursor is not None:
        after = parse_object_id(cursor)
        if after is None:
            raise AppError(422, "validation_error", "Invalid cursor")
        query["_id"] = {"$lt": after}
    docs = await db[SCHEDULES].find(query).sort("_id", -1).limit(limit + 1).to_list(None)
    page = docs[:limit]
    return SchedulePage(items=[_out(d) for d in page], next_cursor=str(page[-1]["_id"]) if len(docs) > limit else None)


@router.patch("/schedules/{schedule_id}", response_model=ScheduleOut)
async def update_schedule(schedule_id: str, body: ScheduleUpdate, tenant: TenantDep, db: DbDep) -> ScheduleOut:
    oid = parse_object_id(schedule_id)
    update: dict[str, Any] = {"enabled": body.enabled}
    if body.enabled:  # re-enabling starts from the next future tick: no burst of old ticks
        doc = await db[SCHEDULES].find_one({"_id": oid, "tenant_id": tenant.id}) if oid else None
        if doc is None:
            raise _not_found()
        update["next_run_at"] = next_tick_after(doc["cron"], await db_now(db))
    doc = await db[SCHEDULES].find_one_and_update({"_id": oid, "tenant_id": tenant.id}, {"$set": update},
                                                  return_document=ReturnDocument.AFTER) if oid else None
    if doc is None:
        raise _not_found()
    return _out(doc)


@router.delete("/schedules/{schedule_id}", status_code=204)
async def delete_schedule(schedule_id: str, tenant: TenantDep, db: DbDep) -> Response:
    oid = parse_object_id(schedule_id)
    if oid is None or not (await db[SCHEDULES].delete_one({"_id": oid, "tenant_id": tenant.id})).deleted_count:
        raise _not_found()
    return Response(status_code=204)
