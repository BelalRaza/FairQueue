"""POST /workflows: many jobs with dependencies, created all-or-nothing in one transaction."""

from typing import Any

from bson import ObjectId
from fastapi import APIRouter
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

from app.api.deps import DbDep, SettingsDep
from app.api.jobs import resolve_parents
from app.auth import TenantDep
from app.core.dag import find_cycle
from app.core.jobs import job_out, new_job_doc
from app.core.propagation import reconcile_child
from app.db import JOBS, db_now
from app.errors import AppError
from app.models import WorkflowCreate, WorkflowOut

router = APIRouter(tags=["workflows"])


def _err(msg: str, loc: list[Any]) -> AppError:
    return AppError(422, "validation_error", msg, [{"loc": loc, "msg": msg, "type": "value_error"}])


@router.post("/workflows", status_code=201, response_model=WorkflowOut)
async def create_workflow(body: WorkflowCreate, tenant: TenantDep, db: DbDep, settings: SettingsDep) -> WorkflowOut:
    keys = [j.key for j in body.jobs]
    dupes = sorted({k for k in keys if keys.count(k) > 1})
    if dupes:
        raise _err(f"duplicate job keys: {dupes}", ["body", "jobs"])
    local = set(keys)
    graph = {j.key: [d for d in dict.fromkeys(j.depends_on) if d in local] for j in body.jobs}
    cycle = find_cycle(graph)
    if cycle:
        raise AppError(422, "validation_error", "Workflow has a dependency loop: " + " -> ".join(cycle),
                       [{"loc": ["body", "jobs"], "msg": "dependency loop", "type": "cycle", "path": cycle}])
    external = sorted({d for j in body.jobs for d in j.depends_on if d not in local})
    ext_ids = await resolve_parents(db, tenant.id, external)  # 422 for unknown / other tenant's / invalid
    ext_map = dict(zip(external, ext_ids))

    ids = {k: ObjectId() for k in keys}
    now = await db_now(db)
    docs = []
    for j in body.jobs:
        parents = [ids[d] if d in local else ext_map[d] for d in dict.fromkeys(j.depends_on)]
        doc = new_job_doc(tenant.id, j, now, settings, parents, job_id=ids[j.key])
        # Only parents OUTSIDE the workflow can already be finished; local parents are brand new.
        doc["needs_reconcile"] = any(d not in local for d in j.depends_on)
        doc["workflow_key"] = j.key
        docs.append(doc)

    async with db.client.start_session() as session:
        await session.start_transaction(read_concern=ReadConcern("snapshot"), write_concern=WriteConcern("majority"))
        try:
            await db[JOBS].insert_many(docs, session=session)
            await session.commit_transaction()
        except BaseException:
            if session.in_transaction:
                await session.abort_transaction()
            raise
    for doc in docs:
        if doc["needs_reconcile"]:
            await reconcile_child(db, doc["_id"])
    stored = {d["_id"]: d async for d in db[JOBS].find({"_id": {"$in": list(ids.values())}, "tenant_id": tenant.id})}
    children: dict[ObjectId, list[ObjectId]] = {i: [] for i in ids.values()}
    for d in stored.values():
        for p in d["parents"]:
            if p in children:
                children[p].append(d["_id"])
    return WorkflowOut(jobs={k: job_out(stored[i], children[i]) for k, i in ids.items()})
