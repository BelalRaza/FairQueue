"""Phase 4 gate: dependencies, exactly-once unblock, cascade policies, crash repair, replay-first, workflows."""

import asyncio
from typing import Any

import httpx
import pytest
from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.claim import claim_next
from app.core.dag import find_cycle
from app.core.fencing import complete, fail
from app.core.propagation import deliver, deliver_if_pending, repair
from app.db import JOBS, db_now
from tests.helpers import auth


async def post(api: httpx.AsyncClient, key: str, **body: Any) -> dict[str, Any]:
    body.setdefault("type", "echo")
    r = await api.post("/jobs", json=body, headers=auth(key))
    assert r.status_code == 201, r.text
    return r.json()


async def get(db: AsyncDatabase, job_id: str) -> dict[str, Any]:
    return await db[JOBS].find_one({"_id": ObjectId(job_id)})


async def finish(db: AsyncDatabase, settings: Settings, job_id: str, ok: bool = True) -> None:
    """Claim a specific job and finish it (succeeded, or dead via a permanent failure), then deliver."""
    oid = ObjectId(job_id)
    await db[JOBS].update_one({"_id": oid}, {"$set": {"priority": 9}})  # make sure this one is claimed next
    claim = await claim_next(db, settings, "w")
    assert claim is not None and claim.job["_id"] == oid, "expected to claim the given job"
    if ok:
        await complete(db, oid, claim.token, {"ok": True})
    else:
        await fail(db, claim.job, claim.token, "boom", "w", True, settings)
    await deliver_if_pending(db, oid)


async def test_dag__child_waits_for_parent_then_becomes_pending(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    p = await post(api, keys["alpha"])
    c = await post(api, keys["alpha"], depends_on=[p["id"]])
    assert c["status"] == "blocked" and c["parents"] == [p["id"]]
    assert (await api.get(f"/jobs/{p['id']}", headers=auth(keys["alpha"]))).json()["children"] == [c["id"]]
    await finish(seeded_db, fast_settings, p["id"])
    doc = await get(seeded_db, c["id"])
    assert (doc["status"], doc["waiting_on"], doc["needs_reconcile"]) == ("pending", [], False)


async def test_dag__unknown_or_foreign_parent_422(api: httpx.AsyncClient, keys: dict[str, str]) -> None:
    b_job = await post(api, keys["beta"])
    for parent in (str(ObjectId()), b_job["id"], "not-an-id"):
        r = await api.post("/jobs", json={"type": "echo", "depends_on": [parent]}, headers=auth(keys["alpha"]))
        assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error", parent


async def test_dag__parent_already_finished_child_not_stuck(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    p = await post(api, keys["alpha"])
    await finish(seeded_db, fast_settings, p["id"])
    c = await post(api, keys["alpha"], depends_on=[p["id"]])  # the recheck after insert resolves it
    assert c["status"] == "pending"


async def test_dag__simultaneous_parents_unblock_child_exactly_once(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    for rnd in range(20):
        p1, p2 = await post(api, keys["alpha"]), await post(api, keys["alpha"])
        c = await post(api, keys["alpha"], depends_on=[p1["id"], p2["id"]])
        claims = [await claim_next(seeded_db, fast_settings, "w") for _ in range(2)]
        claims = [cl for cl in claims if cl is not None]
        assert {str(cl.job["_id"]) for cl in claims} == {p1["id"], p2["id"]}, rnd
        await complete(seeded_db, claims[0].job["_id"], claims[0].token, {})
        await deliver_if_pending(seeded_db, claims[0].job["_id"])
        assert (await get(seeded_db, c["id"]))["status"] == "blocked", rnd  # never early
        await complete(seeded_db, claims[1].job["_id"], claims[1].token, {})
        # Both parents' deliveries race (and repeat) on two "workers" at once.
        await asyncio.gather(*(deliver_if_pending(seeded_db, cl.job["_id"]) for cl in claims * 2))
        doc = await get(seeded_db, c["id"])
        assert (doc["status"], doc["waiting_on"]) == ("pending", []), rnd
        claimed = await claim_next(seeded_db, fast_settings, "w")
        assert claimed is not None and str(claimed.job["_id"]) == c["id"], rnd
        assert await claim_next(seeded_db, fast_settings, "w") is None, rnd  # unblocked exactly once


async def test_cascade__cancel_policy_diamond_each_job_once_with_cause(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    a = await post(api, keys["alpha"], type="fail")
    b = await post(api, keys["alpha"], depends_on=[a["id"]])
    c = await post(api, keys["alpha"], depends_on=[a["id"]])
    d = await post(api, keys["alpha"], depends_on=[b["id"], c["id"]])
    await finish(seeded_db, fast_settings, a["id"], ok=False)
    docs = {k: await get(seeded_db, j["id"]) for k, j in {"a": a, "b": b, "c": c, "d": d}.items()}
    assert docs["a"]["status"] == "dead"
    assert [docs[k]["status"] for k in "bcd"] == ["canceled"] * 3
    assert docs["b"]["canceled_by"] == ObjectId(a["id"]) and docs["c"]["canceled_by"] == ObjectId(a["id"])
    assert docs["d"]["canceled_by"] in (ObjectId(b["id"]), ObjectId(c["id"]))
    assert all(docs[k]["propagated"] is True for k in "abcd")  # every outcome delivered
    got = (await api.get(f"/jobs/{d['id']}", headers=auth(keys["alpha"]))).json()
    assert got["canceled_by"] in (b["id"], c["id"])


async def test_cascade__hold_keeps_child_blocked_until_replayed_parent_succeeds(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    a = await post(api, keys["alpha"], type="fail")
    h = await post(api, keys["alpha"], depends_on=[a["id"]], on_parent_failure="hold")
    await finish(seeded_db, fast_settings, a["id"], ok=False)
    assert (await get(seeded_db, h["id"]))["status"] == "blocked"
    assert (await api.post(f"/dlq/{a['id']}/replay", headers=auth(keys["alpha"]))).status_code == 200
    await seeded_db[JOBS].update_one({"_id": ObjectId(a["id"])}, {"$set": {"type": "echo"}})  # "fixed" now
    await finish(seeded_db, fast_settings, a["id"])
    assert (await get(seeded_db, h["id"]))["status"] == "pending"


async def test_cascade__continue_runs_child_after_parent_failure(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    a = await post(api, keys["alpha"], type="fail")
    k = await post(api, keys["alpha"], depends_on=[a["id"]], on_parent_failure="continue")
    await finish(seeded_db, fast_settings, a["id"], ok=False)
    assert (await get(seeded_db, k["id"]))["status"] == "pending"


async def test_cascade__continue_still_waits_for_the_other_parents(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    a = await post(api, keys["alpha"], type="fail")
    b = await post(api, keys["alpha"])
    k = await post(api, keys["alpha"], depends_on=[a["id"], b["id"]], on_parent_failure="continue")
    await finish(seeded_db, fast_settings, a["id"], ok=False)
    doc = await get(seeded_db, k["id"])
    assert (doc["status"], doc["waiting_on"]) == ("blocked", [ObjectId(b["id"])])  # a resolved, b still open
    await finish(seeded_db, fast_settings, b["id"])
    doc = await get(seeded_db, k["id"])
    assert (doc["status"], doc["waiting_on"]) == ("pending", [])


async def test_dag__unblocked_child_keeps_its_own_run_at(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    p = await post(api, keys["alpha"])
    c = await post(api, keys["alpha"], depends_on=[p["id"]], delay_seconds=3600)
    await finish(seeded_db, fast_settings, p["id"])
    doc = await get(seeded_db, c["id"])
    assert doc["status"] == "pending" and doc["run_at"] > await db_now(seeded_db)
    assert await claim_next(seeded_db, fast_settings, "w") is None  # unblocked, but not due: never runs early
    assert (await get(seeded_db, c["id"]))["status"] == "pending"


async def test_dag__api_crash_after_child_insert_repaired_by_maintenance(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    p = await post(api, keys["alpha"])
    await finish(seeded_db, fast_settings, p["id"])  # parent finished and delivered: it will never look again
    child_id = ObjectId()
    # What the API wrote before "dying": the child, with its repair marker in the same insert, no recheck.
    template = await get(seeded_db, p["id"])
    await seeded_db[JOBS].insert_one({**template, "_id": child_id, "status": "blocked", "parents": [ObjectId(p["id"])],
                                      "waiting_on": [ObjectId(p["id"])], "needs_reconcile": True, "fence": 0,
                                      "attempts": 0, "propagated": True, "result": None, "finished_at": None})
    assert await repair(seeded_db, grace_seconds=0) == {"delivered": 0, "reconciled": 1}
    doc = await seeded_db[JOBS].find_one({"_id": child_id})
    assert (doc["status"], doc["needs_reconcile"]) == ("pending", False)


async def test_cascade__crash_mid_bfs_continues_from_canceled_child(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    a = await post(api, keys["alpha"])
    b = await post(api, keys["alpha"], depends_on=[a["id"]])
    d = await post(api, keys["alpha"], depends_on=[b["id"]])
    # State after a crash mid-cascade: A dead and delivered; B canceled by that cascade (marker set in the
    # same write), but B's own delivery to D never happened.
    await seeded_db[JOBS].update_one({"_id": ObjectId(a["id"])}, {"$set": {"status": "dead", "propagated": True}})
    await seeded_db[JOBS].update_one({"_id": ObjectId(b["id"])}, [{"$set": {
        "status": "canceled", "canceled_by": ObjectId(a["id"]), "propagated": False, "finished_at": "$$NOW"}}])
    assert (await get(seeded_db, d["id"]))["status"] == "blocked"
    assert (await repair(seeded_db, grace_seconds=0))["delivered"] == 1
    doc = await get(seeded_db, d["id"])
    assert (doc["status"], doc["canceled_by"]) == ("canceled", ObjectId(b["id"]))


async def test_replay__failure_reaches_children_before_requeue(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    a = await post(api, keys["alpha"])
    c = await post(api, keys["alpha"], depends_on=[a["id"]])
    # A died, and the worker crashed before delivering that outcome (propagated:false).
    await seeded_db[JOBS].update_one({"_id": ObjectId(a["id"])}, [{"$set": {
        "status": "dead", "fence": 1, "propagated": False, "finished_at": "$$NOW"}}])
    r = await api.post(f"/dlq/{a['id']}/replay", headers=auth(keys["alpha"]))
    assert r.status_code == 200 and r.json()["status"] == "pending"
    assert (await get(seeded_db, c["id"]))["status"] == "canceled"  # the failure was delivered first


async def test_replay__stale_propagator_cannot_touch_children_of_newer_run(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    a = await post(api, keys["alpha"])
    c = await post(api, keys["alpha"], depends_on=[a["id"]])
    await seeded_db[JOBS].update_one({"_id": ObjectId(a["id"])}, {"$set": {"status": "running", "fence": 2}})
    assert await deliver(seeded_db, ObjectId(a["id"]), 1, "dead") is False  # run 1's late deliverer
    assert (await get(seeded_db, c["id"]))["status"] == "blocked"  # child NOT canceled


def test_dag__cycle_detection_returns_loop_path() -> None:
    assert find_cycle({"a": ["b"], "b": ["c"], "c": ["a"]}) == ["a", "b", "c", "a"]
    assert find_cycle({"a": ["a"]}) == ["a", "a"]
    assert find_cycle({"a": [], "b": ["a"], "c": ["a", "b"]}) is None
    chain = {f"n{i}": [f"n{i + 1}"] for i in range(499)} | {"n499": []}
    assert find_cycle(chain) is None  # 500 deep: iterative, no recursion limit


async def test_dag__cycle_422_with_path(api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase) -> None:
    body = {"jobs": [{"key": "a", "type": "echo", "depends_on": ["b"]}, {"key": "b", "type": "echo", "depends_on": ["c"]},
                     {"key": "c", "type": "echo", "depends_on": ["a"]}]}
    r = await api.post("/workflows", json=body, headers=auth(keys["alpha"]))
    assert r.status_code == 422 and "a -> b -> c -> a" in r.json()["error"]["message"]
    assert await seeded_db[JOBS].count_documents({}) == 0


async def test_dag__self_dependency_422(api: httpx.AsyncClient, keys: dict[str, str]) -> None:
    body = {"jobs": [{"key": "a", "type": "echo", "depends_on": ["a"]}]}
    r = await api.post("/workflows", json=body, headers=auth(keys["alpha"]))
    assert r.status_code == 422 and "a -> a" in r.json()["error"]["message"]


async def test_workflow__all_or_nothing(api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase) -> None:
    bad = {"jobs": [{"key": "a", "type": "echo"}, {"key": "b", "type": "echo", "depends_on": [str(ObjectId())]}]}
    assert (await api.post("/workflows", json=bad, headers=auth(keys["alpha"]))).status_code == 422
    assert await seeded_db[JOBS].count_documents({}) == 0  # nothing half-created
    ok = {"jobs": [{"key": "extract", "type": "echo"}, {"key": "load", "type": "echo", "depends_on": ["extract"]},
                   {"key": "report", "type": "echo", "depends_on": ["extract", "load"]}]}
    r = await api.post("/workflows", json=ok, headers=auth(keys["alpha"]))
    assert r.status_code == 201, r.text
    jobs = r.json()["jobs"]
    assert [jobs[k]["status"] for k in ("extract", "load", "report")] == ["pending", "blocked", "blocked"]
    assert sorted(jobs["extract"]["children"]) == sorted([jobs["load"]["id"], jobs["report"]["id"]])
    assert await seeded_db[JOBS].count_documents({}) == 3


@pytest.mark.parametrize("n", [501])
async def test_workflow__more_than_500_jobs_422(api: httpx.AsyncClient, keys: dict[str, str], n: int) -> None:
    body = {"jobs": [{"key": f"j{i}", "type": "echo"} for i in range(n)]}
    assert (await api.post("/workflows", json=body, headers=auth(keys["alpha"]))).status_code == 422
