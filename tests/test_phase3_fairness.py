"""Phase 3 gate: weighted fairness (virtual time), late tenant, no banked credit, priority, delay, R6."""

import asyncio
import os
import random
import signal
import sys
from collections import Counter
from datetime import timedelta

import httpx
import pytest
from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.core.claim import ClaimStats, claim_next
from app.db import FAIRNESS_DOC_ID, JOBS, SCHEDULER_STATE, db_now
from tests.helpers import auth, wait_for


async def add_jobs(db: AsyncDatabase, tenant: str, n: int, priority: int = 5, run_in_s: float = -1) -> list[ObjectId]:
    now = await db_now(db)
    docs = [{"_id": ObjectId(), "tenant_id": tenant, "type": "echo", "payload": {}, "priority": priority,
             "status": "pending", "run_at": now + timedelta(seconds=run_in_s), "attempts": 0, "max_attempts": 3,
             "timeout_seconds": 300, "fence": 0, "cancel_requested": False, "errors": [], "parents": [],
             "propagated": True, "created_at": now, "updated_at": now} for _ in range(n)]
    if docs:
        await db[JOBS].insert_many(docs)
    return [d["_id"] for d in docs]


async def claim_n(db: AsyncDatabase, settings: Settings, n: int) -> list[str]:
    out = []
    for _ in range(n):
        c = await claim_next(db, settings, "seq")
        assert c is not None
        out.append(c.tenant_id)
    return out


async def test_fairness__weights_1_1_3_within_5_points_over_1000_claims(
    seeded_db: AsyncDatabase, fast_settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    """R9: three concurrent claimers, every tenant always backlogged, weights alpha 1 : beta 1 : gamma 3."""
    for t in ("alpha", "beta", "gamma"):
        await add_jobs(seeded_db, t, 1000)
    order: list[str] = []
    stats = ClaimStats()

    async def claimer(n: int) -> None:
        rng = random.Random(n)
        while len(order) < 1000:
            c = await claim_next(seeded_db, fast_settings, f"w{n}", rng, stats)
            if c is not None:
                order.append(c.tenant_id)

    loop = asyncio.get_running_loop()
    t0 = loop.time()
    await asyncio.wait_for(asyncio.gather(*(claimer(n) for n in range(3))), timeout=180)
    elapsed = loop.time() - t0
    shares = {t: 100 * c / 1000 for t, c in Counter(order[:1000]).items()}
    with capsys.disabled():
        print(f"\n[R9] shares over first 1000 claims: {shares}  ({elapsed:.1f}s, txns={stats.transactions}, "
              f"conflicts={stats.conflicts}, gave_up={stats.gave_up})")
    assert abs(shares["alpha"] - 20) <= 5 and abs(shares["beta"] - 20) <= 5 and abs(shares["gamma"] - 60) <= 5
    # Committed claims and the fairness document agree: nothing charged that wasn't claimed, or vice versa.
    claimed = await seeded_db[JOBS].count_documents({"status": "running"})
    assert claimed == len(order)
    state = await seeded_db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID})
    per_tenant = Counter(order)
    for t, w in (("alpha", 1), ("beta", 1), ("gamma", 3)):
        assert state["vtime"][t] == pytest.approx(per_tenant[t] / w)  # every claim charged exactly once


async def test_fairness__late_small_tenant_starts_quickly_behind_backlog(
    seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    await add_jobs(seeded_db, "alpha", 2000)
    assert set(await claim_n(seeded_db, fast_settings, 300)) == {"alpha"}  # alpha alone: uses every turn
    await add_jobs(seeded_db, "beta", 5)
    nxt = await claim_n(seeded_db, fast_settings, 4)
    assert "beta" in nxt[:2], nxt  # not behind alpha's 1,700-job backlog


async def test_fairness__idle_tenant_gets_no_burst(seeded_db: AsyncDatabase, fast_settings: Settings) -> None:
    await add_jobs(seeded_db, "alpha", 2000)
    await add_jobs(seeded_db, "gamma", 2000)
    await claim_n(seeded_db, fast_settings, 400)  # beta idle all this time: it must not bank 400 claims of credit
    await add_jobs(seeded_db, "beta", 500)
    nxt = Counter(await claim_n(seeded_db, fast_settings, 50))
    assert 7 <= nxt["beta"] <= 13, nxt  # its fair 20 %, not a burst


async def test_priority__higher_first_within_tenant_then_oldest(seeded_db: AsyncDatabase, fast_settings: Settings) -> None:
    low = (await add_jobs(seeded_db, "alpha", 1, priority=1, run_in_s=-30))[0]
    old9 = (await add_jobs(seeded_db, "alpha", 1, priority=9, run_in_s=-20))[0]
    new9 = (await add_jobs(seeded_db, "alpha", 1, priority=9, run_in_s=-10))[0]
    mid = (await add_jobs(seeded_db, "alpha", 1, priority=5, run_in_s=-40))[0]
    got = [(await claim_next(seeded_db, fast_settings, "w")).job["_id"] for _ in range(4)]
    assert got == [old9, new9, mid, low]


async def test_delay__never_starts_early_with_explicit_run_at(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase, fast_settings: Settings
) -> None:
    run_at = (await db_now(seeded_db)) + timedelta(seconds=1.5)
    job = (await api.post("/jobs", json={"type": "echo", "run_at": run_at.isoformat()}, headers=auth(keys["alpha"]))).json()
    assert await claim_next(seeded_db, fast_settings, "w") is None

    async def due() -> bool:
        return await db_now(seeded_db) >= run_at
    await wait_for(due, timeout=5)
    c = await claim_next(seeded_db, fast_settings, "w")
    assert c is not None and str(c.job["_id"]) == job["id"]
    assert c.job["started_at"] >= run_at


R6_CLAIMER = """
import asyncio
from app.config import get_settings
from app.db import make_client
from app.core.claim import claim_next
async def main():
    s = get_settings(); c = make_client(s)
    print("claimed", await claim_next(c[s.mongo_db], s, "r6-victim"), flush=True)
asyncio.run(main())
"""


async def test_r6__kill_after_state_write_before_commit_rolls_back_both(
    seeded_db: AsyncDatabase, fast_settings: Settings, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    job_id = (await add_jobs(seeded_db, "alpha", 1))[0]
    state_before = await seeded_db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID})
    env = {**os.environ, "MONGO_DB": settings.mongo_db, "TEST_PAUSE_BEFORE_COMMIT_SECONDS": "60", "LOG_LEVEL": "WARNING"}
    proc = await asyncio.create_subprocess_exec(sys.executable, "-c", R6_CLAIMER, env=env,
                                                stderr=asyncio.subprocess.PIPE)
    # Wait until the victim is inside the transaction, paused after writing scheduler_state.
    line = await asyncio.wait_for(proc.stderr.readline(), timeout=30)
    while b"paused_before_commit" not in line:
        line = await asyncio.wait_for(proc.stderr.readline(), timeout=30)
    proc.send_signal(signal.SIGKILL)
    await proc.wait()
    loop = asyncio.get_running_loop()
    killed = loop.time()

    # Uncommitted: neither the claim nor the fairness charge is visible.
    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["status"], doc["fence"], doc["attempts"]) == ("pending", 0, 0)
    assert await seeded_db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID}) == state_before

    # Another claimer gets through once the server aborts the abandoned transaction.
    claim = None
    while claim is None:
        claim = await claim_next(seeded_db, fast_settings, "r6-survivor")
        assert loop.time() - killed < 40, "abandoned transaction never released"
    waited = loop.time() - killed
    assert claim.job["_id"] == job_id and claim.token == 1  # fence: the dead claim never happened
    state = await seeded_db[SCHEDULER_STATE].find_one({"_id": FAIRNESS_DOC_ID})
    assert state["vtime"] == {"alpha": 1.0}  # charged once, by the survivor only
    with capsys.disabled():
        print(f"\n[R6] SIGKILL before commit -> next successful claim after {waited:.2f}s "
              f"(transactionLifetimeLimitSeconds=10)")
