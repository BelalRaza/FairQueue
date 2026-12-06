"""Phase 1 gate: one job end to end, auth / isolation / validation, the transactional claim, explain() proof."""

import asyncio
from datetime import datetime, timedelta
from typing import Any

import httpx
import pytest
from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.claim import claim_next
from app.core.fencing import WriteOutcome
from app.db import FAIRNESS_DOC_ID, JOBS, SCHEDULER_STATE, db_now
from app.tools.explain_claim import build_dataset, build_worst_case, explain_claim, summarize
from app.worker.handlers import HANDLERS
from app.worker.main import Worker
from tests.helpers import auth, insert_job


async def test_api__echo_job_runs_end_to_end_and_result_is_readable(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    # "$not-a-field-path" proves results are stored literally, not evaluated by the update pipeline.
    payload = {"msg": "hello", "items": [1, 2, 3], "note": "$not-a-field-path"}
    resp = await api.post("/jobs", json={"type": "echo", "payload": payload}, headers=auth(keys["alpha"]))
    assert resp.status_code == 201, resp.text
    created = resp.json()
    assert (created["status"], created["attempts"], created["fencing_token"]) == ("pending", 0, 0)

    assert await Worker(seeded_db, fast_settings, "w-test").run_once() is True

    got = (await api.get(f"/jobs/{created['id']}", headers=auth(keys["alpha"]))).json()
    assert got["status"] == "succeeded"
    assert got["result"] == payload
    assert (got["attempts"], got["fencing_token"], got["worker_id"]) == (1, 1, "w-test")
    assert got["finished_at"] is not None and got["lease_until"] is None


async def test_auth__missing_or_wrong_key_returns_401(api: httpx.AsyncClient) -> None:
    for headers in ({}, auth("wrong-key")):
        for resp in (await api.get(f"/jobs/{ObjectId()}", headers=headers),
                     await api.post("/jobs", json={"type": "echo"}, headers=headers)):
            assert resp.status_code == 401, resp.text
            assert resp.json()["error"]["code"] == "unauthorized"


async def test_isolation__other_tenants_job_and_invalid_id_return_identical_404(
    api: httpx.AsyncClient, keys: dict[str, str]
) -> None:
    job = (await api.post("/jobs", json={"type": "echo"}, headers=auth(keys["alpha"]))).json()
    responses = [
        await api.get(f"/jobs/{job['id']}", headers=auth(keys["beta"])),   # someone else's job
        await api.get(f"/jobs/{ObjectId()}", headers=auth(keys["alpha"])),  # does not exist
        await api.get("/jobs/not-an-object-id", headers=auth(keys["alpha"])),  # not even an id
    ]
    assert [r.status_code for r in responses] == [404, 404, 404]
    assert len({r.text for r in responses}) == 1  # indistinguishable answers
    assert (await api.get(f"/jobs/{job['id']}", headers=auth(keys["alpha"]))).status_code == 200


@pytest.mark.parametrize("body", [
    pytest.param({"type": "echo", "priority": 10}, id="priority-above-9"),
    pytest.param({"type": "echo", "priority": -1}, id="priority-below-0"),
    pytest.param({"type": "echo", "max_attempts": 11}, id="max-attempts-above-10"),
    pytest.param({"type": "echo", "max_attempts": 0}, id="max-attempts-zero"),
    pytest.param({"type": "nope"}, id="unknown-type"),
    pytest.param({"payload": {}}, id="missing-type"),
    pytest.param({"type": "echo", "run_at": "2030-01-01T00:00:00Z", "delay_seconds": 5}, id="run-at-and-delay"),
    pytest.param({"type": "echo", "payload": {"blob": "x" * (64 * 1024)}}, id="payload-over-64kb"),
    pytest.param({"type": "echo", "payload": {"$where": 1}}, id="dollar-key-in-payload"),
    pytest.param({"type": "echo", "surprise": 1}, id="unknown-field"),
])
async def test_validation__bad_job_body_returns_422_in_error_envelope(
    api: httpx.AsyncClient, keys: dict[str, str], body: dict[str, Any]
) -> None:
    resp = await api.post("/jobs", json=body, headers=auth(keys["alpha"]))
    assert resp.status_code == 422, resp.text
    error = resp.json()["error"]
    assert error["code"] == "validation_error" and error["details"]


async def test_delay__delay_seconds_uses_db_clock_and_job_is_not_claimed_early(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    before = await db_now(seeded_db)
    job = (await api.post("/jobs", json={"type": "echo", "delay_seconds": 60}, headers=auth(keys["alpha"]))).json()
    run_at = datetime.fromisoformat(job["run_at"])
    assert timedelta(seconds=59) <= run_at - before <= timedelta(seconds=65)
    assert await claim_next(seeded_db, fast_settings, "w-early") is None


async def test_claim__job_claim_and_fairness_charge_commit_together(
    seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    alpha_job = await insert_job(seeded_db, "alpha")
    await insert_job(seeded_db, "gamma")
    # All tenants start at S=0; the tie goes to the lowest id (alpha). beta has no job: probed, nothing written.
    first = await claim_next(seeded_db, fast_settings, "w1")
    assert first is not None and first.tenant_id == "alpha" and first.job["_id"] == alpha_job
    state = await seeded_db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID})
    assert state["vtime"] == {"alpha": 1.0} and state["vclock"] == 0.0

    second = await claim_next(seeded_db, fast_settings, "w2")
    assert second is not None and second.tenant_id == "gamma"
    state = await seeded_db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID})
    assert state["vtime"]["gamma"] == pytest.approx(1 / 3)  # weight 3 -> one third of a unit per claim

    doc = await seeded_db[JOBS].find_one({"_id": alpha_job})
    assert (doc["status"], doc["fence"], doc["attempts"], doc["worker_id"]) == ("running", 1, 1, "w1")
    assert doc["lease_until"] > await db_now(seeded_db)


async def test_worker__handler_not_started_when_lease_expired_before_first_heartbeat(
    seeded_db: AsyncDatabase, fast_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rule: start the handler only after the commit is confirmed AND the lease is still valid."""
    calls: list[dict[str, Any]] = []

    async def spy(payload: dict[str, Any]) -> Any:
        calls.append(payload)
        return payload

    monkeypatch.setitem(HANDLERS, "echo", spy)
    job_id = await insert_job(seeded_db, "alpha")
    one_ms_lease = fast_settings.model_copy(update={"lease_seconds": 0.001})
    claim = await claim_next(seeded_db, one_ms_lease, "w-slow")
    assert claim is not None
    await asyncio.sleep(0.05)  # the 1 ms lease is over (by DB time) before the worker's first heartbeat

    outcome = await Worker(seeded_db, one_ms_lease, "w-slow").execute(claim)

    assert outcome is WriteOutcome.LOST
    assert calls == []  # the handler never started
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert doc["status"] == "running" and doc["result"] is None  # left for lease-expiry recovery


async def test_retries__failure_with_attempts_left_goes_back_to_pending_with_backoff(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    job = (await api.post("/jobs", json={"type": "fail", "max_attempts": 3}, headers=auth(keys["alpha"]))).json()
    before = await db_now(seeded_db)
    assert await Worker(seeded_db, fast_settings, "w-f").run_once() is True
    doc = await seeded_db[JOBS].find_one({"_id": ObjectId(job["id"])})
    assert (doc["status"], doc["attempts"]) == ("pending", 1)
    delay = (doc["run_at"] - before).total_seconds()
    base = fast_settings.backoff_base_seconds
    assert 0.5 * base - 0.05 <= delay <= base + 0.5  # first retry: base * [0.5, 1.0], plus a little run time
    assert doc["errors"][0]["attempt"] == 1 and doc["errors"][0]["worker_id"] == "w-f"


async def test_retries__permanent_error_goes_to_dead_without_retry(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    body = {"type": "fail", "payload": {"permanent": True, "message": "bad input"}, "max_attempts": 5}
    job = (await api.post("/jobs", json=body, headers=auth(keys["alpha"]))).json()
    assert await Worker(seeded_db, fast_settings, "w-p").run_once() is True
    got = (await api.get(f"/jobs/{job['id']}", headers=auth(keys["alpha"]))).json()
    assert (got["status"], got["attempts"], len(got["errors"])) == ("dead", 1, 1)
    assert got["last_error"] == "PermanentError: bad input"


async def test_dsa__claim_query_uses_partial_index_without_sort_or_collscan(seeded_db: AsyncDatabase) -> None:
    now = await db_now(seeded_db)
    await build_dataset(seeded_db, 3000, now)
    summary = summarize(await explain_claim(seeded_db, "alpha", now))
    assert "claim_pending" in summary["index_used"], summary
    assert not summary["has_sort_stage"], summary
    assert not summary["has_collscan"], summary
    assert summary["docs_examined"] <= 2, summary  # LIMIT 1 straight off the index order


async def test_dsa__claim_scan_seeks_past_delayed_jobs_instead_of_walking_them(seeded_db: AsyncDatabase) -> None:
    """2,000 delayed jobs at priorities 1-9 and one ready job at priority 0: about one key per priority level."""
    now = await db_now(seeded_db)
    await build_worst_case(seeded_db, "worst", now, delayed=2000)
    summary = summarize(await explain_claim(seeded_db, "worst", now))
    assert summary["n_returned"] == 1 and summary["docs_examined"] == 1, summary
    assert summary["keys_examined"] <= 11, summary  # 10 priority levels + 1, not ~2,000


async def test_errors__db_outage_returns_503_db_unavailable_not_500(settings: Settings) -> None:
    """Found in the Phase 1 gate: POST /jobs during a Mongo outage answered 500 internal_error."""
    from pymongo import AsyncMongoClient

    from app.main import create_app

    dead = AsyncMongoClient("mongodb://127.0.0.1:1/?directConnection=true", serverSelectionTimeoutMS=200, tz_aware=True)
    app = create_app(db=dead[settings.mongo_db], settings=settings)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for resp in (await client.post("/jobs", json={"type": "echo"}, headers=auth(settings.demo_key_alpha)),
                         await client.get(f"/jobs/{ObjectId()}", headers=auth(settings.demo_key_alpha))):
                assert resp.status_code == 503, resp.text
                assert resp.json()["error"]["code"] == "db_unavailable"
                assert resp.headers["retry-after"] == "2"
    finally:
        await dead.close()
