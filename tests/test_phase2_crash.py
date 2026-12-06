"""Phase 2 gate: a real worker process is SIGKILLed mid-job; another real process finishes the job."""

import asyncio
import os
import signal
import sys
from collections.abc import AsyncIterator

import pytest
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings
from app.db import JOBS
from tests.helpers import insert_job, wait_for

WORKER_ENV = {
    "LEASE_SECONDS": "2", "HEARTBEAT_SECONDS": "0.5", "MAINTENANCE_INTERVAL_SECONDS": "0.2",
    "IDLE_POLL_MIN_SECONDS": "0.05", "IDLE_POLL_MAX_SECONDS": "0.1",
    "BACKOFF_BASE_SECONDS": "0.2", "BACKOFF_CAP_SECONDS": "1", "LOG_LEVEL": "WARNING",
}


@pytest.fixture
async def spawn(settings: Settings) -> AsyncIterator:
    procs: list[asyncio.subprocess.Process] = []

    async def start(worker_id: str) -> asyncio.subprocess.Process:
        env = {**os.environ, **WORKER_ENV, "WORKER_ID": worker_id, "MONGO_DB": settings.mongo_db}
        proc = await asyncio.create_subprocess_exec(sys.executable, "-m", "app.worker", env=env)
        procs.append(proc)
        return proc

    yield start
    for proc in procs:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def test_crash__sigkill_mid_job_finishes_on_other_worker_attempts_correct(
    seeded_db: AsyncDatabase, spawn, capsys: pytest.CaptureFixture[str]
) -> None:
    job_id = await insert_job(seeded_db, "alpha", type_="sleep", payload={"seconds": 2})
    victim = await spawn("crash-A")

    async def held_by_a() -> bool:
        doc = await seeded_db[JOBS].find_one({"_id": job_id})
        return doc["status"] == "running" and doc["worker_id"] == "crash-A"
    await wait_for(held_by_a, timeout=30, what="worker A to claim the job")

    victim.send_signal(signal.SIGKILL)  # no cleanup, no release: the process just disappears
    assert await victim.wait() == -signal.SIGKILL
    loop = asyncio.get_running_loop()
    killed_at = loop.time()
    await spawn("crash-B")

    async def claimed_by_b() -> bool:
        return (await seeded_db[JOBS].find_one({"_id": job_id}))["worker_id"] == "crash-B"
    await wait_for(claimed_by_b, timeout=30, what="worker B to reclaim the job")
    reclaim_s = loop.time() - killed_at

    async def succeeded() -> bool:
        return (await seeded_db[JOBS].find_one({"_id": job_id}))["status"] == "succeeded"
    await wait_for(succeeded, timeout=30, what="the job to finish on worker B")

    doc = await seeded_db[JOBS].find_one({"_id": job_id})
    assert (doc["attempts"], doc["fence"], doc["worker_id"]) == (2, 2, "crash-B")
    assert doc["result"] == {"slept_seconds": 2}
    assert [(e["attempt"], e["worker_id"], e["message"]) for e in doc["errors"]] == [
        (1, "crash-A", "lease expired (held by crash-A)")]
    with capsys.disabled():
        print(f"\n[crash] SIGKILL -> reclaimed by another process in {reclaim_s:.2f}s (lease 2 s)")
