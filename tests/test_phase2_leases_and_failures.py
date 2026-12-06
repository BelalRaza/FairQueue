"""Phase 2 gate: claiming under load, leases, fencing, clock skew, retries, DLQ, replay, cancel, shutdown."""

import asyncio
import pathlib
import random
import re
import time
from datetime import timedelta
from typing import Any

import httpx
import pytest
from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.claim import ClaimStats, claim_next
from app.core.fencing import WriteOutcome, complete, fail, heartbeat
from app.core.propagation import deliver
from app.core.recovery import recover_expired
from app.core.retry import backoff_seconds
from app.db import JOBS, db_now
from app.worker.handlers import HANDLERS
from app.worker.main import Worker
from tests.helpers import auth, insert_job, wait_for

CLAIM_ROUNDS = 20
CLAIMERS = 50
JOBS_PER_ROUND = 100


@pytest.fixture
def short_lease(fast_settings: Settings) -> Settings:
    """A 1 s lease, so expiry tests wait about a second (by DB time), not 30."""
    return fast_settings.model_copy(update={"lease_seconds": 1.0, "heartbeat_seconds": 0.3})


async def _wait_until_expired(db: AsyncDatabase, job_id: ObjectId) -> None:
    async def expired() -> bool:
        doc = await db[JOBS].find_one({"_id": job_id}, {"lease_until": 1})
        return doc["lease_until"] is not None and await db_now(db) > doc["lease_until"]
    await wait_for(expired, timeout=10, what="lease to expire by DB time")


async def _wait_until_due(db: AsyncDatabase, job_id: ObjectId) -> None:
    async def due() -> bool:
        doc = await db[JOBS].find_one({"_id": job_id}, {"run_at": 1})
        return await db_now(db) >= doc["run_at"]
    await wait_for(due, timeout=10, what="retry run_at to pass")


# ---------------------------------------------------------------- claiming (R7)

async def test_claiming__50_concurrent_claimers_each_job_exactly_once(
    seeded_db: AsyncDatabase, fast_settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    report: list[str] = []
    for rnd in range(CLAIM_ROUNDS):
        await seeded_db[JOBS].delete_many({})
        ids = [await insert_job(seeded_db, random.choice(["alpha", "beta", "gamma"]), priority=random.randint(0, 9))
               for _ in range(JOBS_PER_ROUND)]
        claimed: list[ObjectId] = []
        stats = ClaimStats()

        async def claimer(n: int) -> None:
            rng = random.Random(rnd * 1000 + n)
            while True:
                claim = await claim_next(seeded_db, fast_settings, f"c{n}", rng, stats)
                if claim is not None:
                    claimed.append(claim.job["_id"])
                elif await seeded_db[JOBS].count_documents({"status": "pending"}) == 0:
                    return

        loop = asyncio.get_running_loop()
        started = loop.time()
        await asyncio.wait_for(asyncio.gather(*(claimer(n) for n in range(CLAIMERS))), timeout=120)
        elapsed = loop.time() - started

        assert len(claimed) == len(set(claimed)), f"round {rnd}: a job was claimed twice"
        assert set(claimed) == set(ids), f"round {rnd}: missing {set(ids) - set(claimed)}"
        docs = await seeded_db[JOBS].find({}, {"status": 1, "fence": 1, "attempts": 1}).to_list(None)
        assert all((d["status"], d["fence"], d["attempts"]) == ("running", 1, 1) for d in docs)
        report.append(f"round {rnd:2d}: {JOBS_PER_ROUND} jobs in {elapsed:5.2f}s  txns={stats.transactions} "
                      f"conflicts={stats.conflicts} gave_up={stats.gave_up}")
    with capsys.disabled():
        print("\n[R7] " + "\n[R7] ".join(report))


# ---------------------------------------------------------------- leases and fencing

async def test_lease__expired_worker_write_rejected_before_reclaim(
    seeded_db: AsyncDatabase, short_lease: Settings
) -> None:
    """The gap: the lease is over by DB time but nobody has recovered the job yet."""
    job_id = await insert_job(seeded_db, "alpha")
    claim = await claim_next(seeded_db, short_lease, "A")
    assert claim is not None and claim.token == 1
    await _wait_until_expired(seeded_db, job_id)

    assert await heartbeat(seeded_db, job_id, 1, 30_000) is WriteOutcome.LOST
    assert await complete(seeded_db, job_id, 1, {"by": "A"}) is WriteOutcome.LOST
    assert await fail(seeded_db, claim.job, 1, "boom", "A", False, short_lease) is WriteOutcome.LOST

    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["fence"], doc["attempts"], doc["result"], doc["errors"]) == ("running", 1, 1, None, [])


async def test_lease__reclaimed_after_expiry_not_before(seeded_db: AsyncDatabase, short_lease: Settings) -> None:
    job_id = await insert_job(seeded_db, "alpha")
    assert await claim_next(seeded_db, short_lease, "A") is not None

    assert await recover_expired(seeded_db, short_lease) == []  # lease still valid: nothing to recover
    assert await claim_next(seeded_db, short_lease, "B") is None  # and nobody can claim it

    await _wait_until_expired(seeded_db, job_id)
    assert await recover_expired(seeded_db, short_lease) == [(job_id, "retry")]
    assert await recover_expired(seeded_db, short_lease) == []  # a second sweep finds nothing

    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["attempts"], doc["lease_until"]) == ("pending", 1, None)
    assert doc["errors"][0]["message"] == "lease expired (held by A)" and doc["errors"][0]["attempt"] == 1

    await _wait_until_due(seeded_db, job_id)  # lease expiry is a failure: it waits out the backoff
    again = await claim_next(seeded_db, short_lease, "B")
    assert again is not None and again.token == 2 and again.job["attempts"] == 2


async def test_fencing__zombie_heartbeat_complete_fail_rejected_new_result_kept(
    seeded_db: AsyncDatabase, short_lease: Settings, fast_settings: Settings
) -> None:
    job_id = await insert_job(seeded_db, "alpha")
    a = await claim_next(seeded_db, short_lease, "A")  # token 1, then A "freezes"
    await _wait_until_expired(seeded_db, job_id)
    await recover_expired(seeded_db, short_lease)
    await _wait_until_due(seeded_db, job_id)
    b = await claim_next(seeded_db, fast_settings, "B")
    assert a is not None and b is not None and (a.token, b.token) == (1, 2)

    async def zombie_writes() -> list[WriteOutcome]:
        return [await heartbeat(seeded_db, job_id, 1, 30_000),
                await complete(seeded_db, job_id, 1, {"by": "A"}),
                await fail(seeded_db, a.job, 1, "zombie", "A", True, short_lease)]

    assert await zombie_writes() == [WriteOutcome.LOST] * 3  # while B is still running
    assert await complete(seeded_db, job_id, 2, {"by": "B"}) is WriteOutcome.OK
    assert await zombie_writes() == [WriteOutcome.LOST] * 3  # after B finished

    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["result"], doc["fence"], doc["attempts"]) == ("succeeded", {"by": "B"}, 2, 2)
    assert [e["message"] for e in doc["errors"]] == ["lease expired (held by A)"]  # no zombie error recorded


@pytest.mark.parametrize("skew_seconds", [60, -60])
async def test_clock_skew__worker_clock_plus_minus_60s_follows_db_lease(
    seeded_db: AsyncDatabase, fast_settings: Settings, monkeypatch: pytest.MonkeyPatch, skew_seconds: int
) -> None:
    real_time = time.time
    monkeypatch.setattr(time, "time", lambda: real_time() + skew_seconds)  # the worker's wall clock is off
    now = await db_now(seeded_db)
    due = await insert_job(seeded_db, "alpha")
    later = await insert_job(seeded_db, "beta", run_at=now + timedelta(seconds=30))

    claim = await claim_next(seeded_db, fast_settings, "skewed")
    assert claim is not None and claim.job["_id"] == due
    assert await claim_next(seeded_db, fast_settings, "skewed") is None  # +60 s skew must not run `later` early
    lease = (claim.job["lease_until"] - await db_now(seeded_db)).total_seconds()
    assert fast_settings.lease_seconds - 0.5 <= lease <= fast_settings.lease_seconds + 0.01
    assert (await seeded_db[JOBS].find_one({"_id": later}))["status"] == "pending"


def test_clock_skew__no_wall_clock_calls_in_app_code() -> None:
    """Static half of the skew proof: lease, run_at and cron decisions can't read the local clock."""
    forbidden = re.compile(r"datetime\.(now|utcnow|today)\(|\btime\.time\(|\bdate\.today\(")
    hits = [f"{path}:{n}: {line.strip()}"
            for path in pathlib.Path("app").rglob("*.py")
            for n, line in enumerate(path.read_text().splitlines(), 1) if forbidden.search(line)]
    assert hits == []


# ---------------------------------------------------------------- retries and DLQ

def test_retries__backoff_growth_jitter_range_cap() -> None:
    rng = random.Random(42)
    base, cap = 2.0, 300.0
    for n in range(1, 13):
        ceiling = min(cap, base * 2 ** (n - 1))
        samples = [backoff_seconds(n, base, cap, rng) for _ in range(2000)]
        assert all(0.5 * ceiling <= s <= ceiling for s in samples), n
        assert min(samples) < 0.52 * ceiling and max(samples) > 0.98 * ceiling, n  # jitter spans [0.5, 1.0]
    assert [min(cap, base * 2 ** (n - 1)) for n in (1, 2, 3, 8, 9)] == [2, 4, 8, 256, 300]
    assert backoff_seconds(1000, base, cap, rng) <= cap  # no overflow for huge attempt numbers


def test_retries__jitter_range_is_configurable() -> None:
    rng = random.Random(7)
    samples = [backoff_seconds(3, 2.0, 300.0, rng, jitter_min=0.8) for _ in range(2000)]  # ceiling 8 s
    assert all(6.4 <= s <= 8.0 for s in samples) and min(samples) < 6.5
    assert backoff_seconds(3, 2.0, 300.0, rng, jitter_min=1.0) == 8.0  # 1.0 turns jitter off
    assert Settings(backoff_jitter_min=0.8).backoff_jitter_min == 0.8  # read from BACKOFF_JITTER_MIN
    with pytest.raises(ValueError):
        Settings(backoff_jitter_min=1.5)


async def test_retries__timeout_counts_as_failed_attempt(seeded_db: AsyncDatabase, fast_settings: Settings) -> None:
    job_id = await insert_job(seeded_db, "alpha", type_="sleep", payload={"seconds": 30}, timeout_seconds=1)
    loop = asyncio.get_running_loop()
    started = loop.time()
    assert await Worker(seeded_db, fast_settings, "w-t").run_once() is True
    assert loop.time() - started < 5  # stopped at the limit, not after 30 s
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["attempts"], doc["last_error"]) == ("pending", 1, "timed out after 1s")


async def test_dlq__exhausted_job_dead_with_history(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    job = (await api.post("/jobs", json={"type": "fail", "max_attempts": 3}, headers=auth(keys["alpha"]))).json()
    worker = Worker(seeded_db, fast_settings, "w-d")

    async def step_until_dead() -> bool:
        await worker.run_once()
        return (await seeded_db[JOBS].find_one({"_id": ObjectId(job["id"])}))["status"] == "dead"
    await wait_for(step_until_dead, timeout=20, what="job to exhaust 3 attempts")

    dlq = (await api.get("/dlq", headers=auth(keys["alpha"]))).json()
    assert [j["id"] for j in dlq["items"]] == [job["id"]] and dlq["next_cursor"] is None
    dead = dlq["items"][0]
    assert (dead["attempts"], dead["fencing_token"]) == (3, 3)
    assert [(e["attempt"], e["worker_id"]) for e in dead["errors"]] == [(1, "w-d"), (2, "w-d"), (3, "w-d")]
    assert all(e["at"] and e["message"].startswith("RuntimeError") for e in dead["errors"])
    assert (await api.get("/dlq", headers=auth(keys["beta"]))).json()["items"] == []  # tenant isolation


async def test_dlq__errors_capped_at_last_10(seeded_db: AsyncDatabase, fast_settings: Settings) -> None:
    job_id = await insert_job(seeded_db, "alpha", type_="fail", max_attempts=10)
    await seeded_db[JOBS].update_one({"_id": job_id}, {"$set": {"errors": [
        {"at": await db_now(seeded_db), "worker_id": "old", "attempt": i, "message": f"old {i}"} for i in range(10)]}})
    claim = await claim_next(seeded_db, fast_settings, "w")
    assert await fail(seeded_db, claim.job, claim.token, "newest", "w", False, fast_settings) is WriteOutcome.OK
    errors = (await seeded_db[JOBS].find_one({"_id": job_id}))["errors"]
    assert len(errors) == 10 and errors[0]["message"] == "old 1" and errors[-1]["message"] == "newest"


async def test_dlq__second_replay_409_no_extra_work(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    body = {"type": "fail", "payload": {"permanent": True}, "max_attempts": 3}
    job = (await api.post("/jobs", json=body, headers=auth(keys["alpha"]))).json()
    worker = Worker(seeded_db, fast_settings, "w-r")
    assert await worker.run_once() is True

    first = await api.post(f"/dlq/{job['id']}/replay", headers=auth(keys["alpha"]))
    assert first.status_code == 200, first.text
    replayed = first.json()
    assert (replayed["status"], replayed["attempts"], replayed["fencing_token"]) == ("pending", 0, 1)
    assert len(replayed["errors"]) == 1  # history kept

    second = await api.post(f"/dlq/{job['id']}/replay", headers=auth(keys["alpha"]))
    assert second.status_code == 409 and second.json()["error"]["code"] == "conflict"
    assert await seeded_db[JOBS].count_documents({}) == 1  # no extra work created

    assert (await api.post(f"/dlq/{job['id']}/replay", headers=auth(keys["beta"]))).status_code == 404
    assert await worker.run_once() is True  # runs again and dies again
    doc = await seeded_db[JOBS].find_one({"_id": ObjectId(job["id"])})
    assert (doc["status"], doc["fence"], doc["attempts"], len(doc["errors"])) == ("dead", 2, 1, 2)  # token kept growing


async def test_outbox__delivery_mark_is_keyed_to_the_run_fence_and_status(
    seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    """A stale deliverer for an older run must not mark a newer run's outcome as delivered."""
    job_id = await insert_job(seeded_db, "alpha")
    await seeded_db[JOBS].update_one({"_id": job_id}, {"$set": {"status": "dead", "fence": 2, "propagated": False}})
    assert await deliver(seeded_db, job_id, 1, "dead") is False        # older run
    assert await deliver(seeded_db, job_id, 2, "succeeded") is False   # wrong outcome
    assert (await seeded_db[JOBS].find_one({"_id": job_id}))["propagated"] is False
    assert await deliver(seeded_db, job_id, 2, "dead") is True
    assert await deliver(seeded_db, job_id, 2, "dead") is True         # idempotent
    assert (await seeded_db[JOBS].find_one({"_id": job_id}))["propagated"] is True


async def test_lease__poison_job_ends_dead_when_lease_expiry_uses_last_attempt(
    seeded_db: AsyncDatabase, short_lease: Settings
) -> None:
    job_id = await insert_job(seeded_db, "alpha", max_attempts=1)
    assert await claim_next(seeded_db, short_lease, "A") is not None
    await _wait_until_expired(seeded_db, job_id)
    assert await recover_expired(seeded_db, short_lease) == [(job_id, "dead")]
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["attempts"], doc["propagated"]) == ("dead", 1, True)  # outcome delivered (no children)
    assert doc["last_error"] == "lease expired (held by A)" and doc["finished_at"] is not None


# ---------------------------------------------------------------- cancel

async def test_cancel__running_job_later_writes_rejected_final_canceled(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handler_started = asyncio.Event()

    async def slow(payload: dict[str, Any]) -> Any:
        handler_started.set()
        await asyncio.sleep(30)

    monkeypatch.setitem(HANDLERS, "sleep", slow)
    body = {"type": "sleep", "payload": {"seconds": 30}}
    job = (await api.post("/jobs", json=body, headers=auth(keys["alpha"]))).json()
    oid = ObjectId(job["id"])
    claim = await claim_next(seeded_db, fast_settings, "w-c")
    running = asyncio.create_task(Worker(seeded_db, fast_settings, "w-c").execute(claim))
    # Wait for the HANDLER, not a DB field: `started_at` is already set by the claim itself, which
    # let an earlier version of this test cancel before the handler started (decision log #16).
    await asyncio.wait_for(handler_started.wait(), timeout=5)

    resp = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(keys["alpha"]))
    assert resp.status_code == 202, resp.text
    assert resp.json()["cancel_requested"] is True and resp.json()["status"] == "running"

    outcome = await asyncio.wait_for(running, timeout=5)  # next heartbeat (0.5 s) sees it; not 30 s
    assert outcome is WriteOutcome.CANCELED
    assert await complete(seeded_db, oid, claim.token, {"late": True}) is WriteOutcome.LOST
    assert await heartbeat(seeded_db, oid, claim.token, 30_000) is WriteOutcome.LOST
    doc = await seeded_db[JOBS].find_one({"_id": oid})
    assert (doc["status"], doc["result"], doc["propagated"]) == ("canceled", None, True)
    assert doc["finished_at"] is not None and doc["lease_until"] is None


async def test_cancel__finished_job_409(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    done = (await api.post("/jobs", json={"type": "echo"}, headers=auth(keys["alpha"]))).json()
    assert await Worker(seeded_db, fast_settings, "w").run_once() is True
    resp = await api.post(f"/jobs/{done['id']}/cancel", headers=auth(keys["alpha"]))
    assert resp.status_code == 409 and resp.json()["error"]["details"] == {"status": "succeeded"}


async def test_cancel__pending_job_canceled_immediately_and_never_runs(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    job = (await api.post("/jobs", json={"type": "echo"}, headers=auth(keys["alpha"]))).json()
    assert (await api.post(f"/jobs/{job['id']}/cancel", headers=auth(keys["beta"]))).status_code == 404
    resp = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(keys["alpha"]))
    assert resp.status_code == 200 and resp.json()["status"] == "canceled"
    assert await Worker(seeded_db, fast_settings, "w").run_once() is False
    assert (await api.post(f"/jobs/{job['id']}/cancel", headers=auth(keys["alpha"]))).status_code == 409


async def test_cancel__requested_on_dead_worker_job_finalized_at_lease_expiry(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, short_lease: Settings
) -> None:
    job = (await api.post("/jobs", json={"type": "echo"}, headers=auth(keys["alpha"]))).json()
    assert await claim_next(seeded_db, short_lease, "dead-worker") is not None  # claimed, never heartbeats
    assert (await api.post(f"/jobs/{job['id']}/cancel", headers=auth(keys["alpha"]))).status_code == 202
    await _wait_until_expired(seeded_db, ObjectId(job["id"]))
    assert await recover_expired(seeded_db, short_lease) == [(ObjectId(job["id"]), "canceled")]
    doc = await seeded_db[JOBS].find_one({"_id": ObjectId(job["id"])})
    assert (doc["status"], doc["errors"]) == ("canceled", [])


# ---------------------------------------------------------------- shutdown

async def test_shutdown__sigterm_releases_job_and_refunds_attempt(
    seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    settings = fast_settings.model_copy(update={"shutdown_grace_seconds": 0.2})
    job_id = await insert_job(seeded_db, "alpha", type_="sleep", payload={"seconds": 30})
    worker = Worker(seeded_db, settings, "w-s")
    run = asyncio.create_task(worker.run())

    async def running() -> bool:
        return (await seeded_db[JOBS].find_one({"_id": job_id}))["status"] == "running"
    await wait_for(running, what="job to be claimed")
    worker.request_stop()  # what the SIGTERM handler calls
    await asyncio.wait_for(run, timeout=5)

    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["attempts"], doc["fence"], doc["worker_id"], doc["errors"]) == ("pending", 0, 1, None, [])
    again = await claim_next(seeded_db, settings, "w-next")
    assert again is not None and again.token == 2 and again.job["attempts"] == 1  # fence still only grows


async def test_shutdown__sigterm_lets_a_short_job_finish_within_grace(
    seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    settings = fast_settings.model_copy(update={"shutdown_grace_seconds": 5.0})
    job_id = await insert_job(seeded_db, "alpha", type_="sleep", payload={"seconds": 0.5})
    worker = Worker(seeded_db, settings, "w-g")
    run = asyncio.create_task(worker.run())

    async def running() -> bool:
        return (await seeded_db[JOBS].find_one({"_id": job_id}))["status"] == "running"
    await wait_for(running, what="job to be claimed")
    worker.request_stop()
    await asyncio.wait_for(run, timeout=5)
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["attempts"], doc["result"]) == ("succeeded", 1, {"slept_seconds": 0.5})


async def test_lease__heartbeat_keeps_a_job_longer_than_its_lease_alive(
    seeded_db: AsyncDatabase, short_lease: Settings
) -> None:
    """A 3 s job under a 1 s lease only finishes if the heartbeat keeps renewing (every 0.3 s)."""
    job_id = await insert_job(seeded_db, "alpha", type_="sleep", payload={"seconds": 3})
    worker = Worker(seeded_db, short_lease, "w-hb")
    claim = await claim_next(seeded_db, short_lease, "w-hb")
    run = asyncio.create_task(worker.execute(claim))
    await asyncio.sleep(1.5)  # past the original lease: only renewal keeps it valid
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert doc["lease_until"] > await db_now(seeded_db) and doc["status"] == "running"
    assert await recover_expired(seeded_db, short_lease) == []  # nothing to recover while it is alive
    assert await asyncio.wait_for(run, timeout=10) is WriteOutcome.OK
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["attempts"], doc["fence"]) == ("succeeded", 1, 1)


async def test_cancel__requested_between_claim_and_first_heartbeat_never_starts_handler(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Found by a nondeterministic failure: this path finalized `canceled` but skipped outcome delivery."""
    calls: list[Any] = []

    async def spy(payload: dict[str, Any]) -> Any:
        calls.append(payload)

    monkeypatch.setitem(HANDLERS, "echo", spy)
    job = (await api.post("/jobs", json={"type": "echo"}, headers=auth(keys["alpha"]))).json()
    claim = await claim_next(seeded_db, fast_settings, "w-early")
    assert (await api.post(f"/jobs/{job['id']}/cancel", headers=auth(keys["alpha"]))).status_code == 202

    assert await Worker(seeded_db, fast_settings, "w-early").execute(claim) is WriteOutcome.CANCELED
    assert calls == []
    doc = await seeded_db[JOBS].find_one({"_id": ObjectId(job["id"])})
    assert (doc["status"], doc["result"], doc["propagated"]) == ("canceled", None, True)
