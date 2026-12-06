"""Worker process: a separate OS process that shares nothing with other workers except MongoDB.

Loop: claim (fair, transactional) -> confirm the lease with a fenced heartbeat -> run the handler
while heartbeating -> record the outcome with a fenced write. Any fenced write that matches
nothing means we lost the lease: stop and discard the result.
"""

import asyncio
import logging
import random
import signal
import socket
import uuid
from typing import Any

from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

from app.config import Settings, get_settings
from app.core.claim import Claim, ClaimUncertain, claim_next
from app.core.fencing import WriteOutcome, complete, fail, heartbeat, release
from app.core.cron import run_cron_once
from app.core.propagation import deliver_if_pending, repair
from app.core.recovery import recover_expired
from app.db import ensure_indexes, make_client, wait_for_mongo
from app.logsetup import setup_logging
from app.worker.handlers import HANDLERS, PermanentError

log = logging.getLogger("app.worker")


def make_worker_id(settings: Settings) -> str:
    # The random suffix keeps the id unique even when Docker restarts the same container.
    return settings.worker_id or f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"


async def _quietly(task: "asyncio.Task[Any]") -> None:
    """Wait for a task we have cancelled or no longer need, ignoring how it ended."""
    try:
        await task
    except (asyncio.CancelledError, Exception):
        pass


class Worker:
    def __init__(self, db: AsyncDatabase, settings: Settings, worker_id: str, rng: random.Random | None = None) -> None:
        self.db = db
        self.settings = settings
        self.worker_id = worker_id
        self.rng = rng or random.Random()
        self.lease_ms = int(settings.lease_seconds * 1000)
        self.stopping = asyncio.Event()

    def request_stop(self) -> None:
        if not self.stopping.is_set():
            log.info("worker=%s signal received: stop claiming new jobs", self.worker_id)
            self.stopping.set()

    async def run(self) -> None:
        log.info("worker=%s started", self.worker_id)
        # Maintenance runs beside the job loop, so even a lone worker busy with a long job
        # still recovers other workers' expired leases.
        maintenance = asyncio.create_task(self._maintenance_loop())
        cron = asyncio.create_task(self._cron_loop())
        try:
            await self._job_loop()
        finally:
            for task in (maintenance, cron):
                task.cancel()
                await _quietly(task)
        log.info("worker=%s stopped", self.worker_id)

    async def _job_loop(self) -> None:
        while not self.stopping.is_set():
            try:
                if not await self.run_once():
                    await self._idle()
            except ClaimUncertain as exc:
                log.warning("worker=%s claim commit uncertain (%s): handler NOT started", self.worker_id, exc)
            except PyMongoError as exc:
                # Survive brief MongoDB outages instead of crashing for good.
                log.warning("worker=%s db error (%s: %s); backing off", self.worker_id, type(exc).__name__, exc)
                await self._sleep(2.0)
            except Exception:
                log.exception("worker=%s unexpected error; continuing", self.worker_id)
                await self._sleep(2.0)

    async def _maintenance_loop(self) -> None:
        while not self.stopping.is_set():
            try:
                await self.maintain_once()
            except PyMongoError as exc:
                log.warning("worker=%s maintenance db error (%s)", self.worker_id, type(exc).__name__)
            except Exception:
                log.exception("worker=%s maintenance error; continuing", self.worker_id)
            await self._sleep(self.settings.maintenance_interval_seconds)

    async def maintain_once(self) -> list[tuple[Any, str]]:
        recovered = await recover_expired(self.db, self.settings, self.rng)
        # Finish outcome deliveries / child rechecks a crash left behind (older than a grace period,
        # so we don't race the API or worker that is doing them right now).
        await repair(self.db, grace_seconds=self.settings.repair_grace_seconds)
        return recovered

    async def _cron_loop(self) -> None:
        while not self.stopping.is_set():
            try:
                await run_cron_once(self.db, self.settings)
            except PyMongoError as exc:
                log.warning("worker=%s cron db error (%s)", self.worker_id, type(exc).__name__)
            except Exception:
                log.exception("worker=%s cron error; continuing", self.worker_id)
            await self._sleep(self.settings.cron_interval_seconds)

    async def run_once(self) -> bool:
        """Claim at most one job and run it to a fenced outcome. False if nothing was ready."""
        claim = await claim_next(self.db, self.settings, self.worker_id, self.rng)
        if claim is None:
            return False
        await self.execute(claim)
        return True

    async def execute(self, claim: Claim) -> WriteOutcome:
        job, token = claim.job, claim.token
        job_id = job["_id"]
        log.info(
            "event=claimed worker=%s job=%s tenant=%s type=%s token=%s attempt=%s/%s",
            self.worker_id, job_id, claim.tenant_id, job["type"], token, job["attempts"], job["max_attempts"],
        )
        # Start only after the commit is confirmed (claim_next returned) AND the lease is still valid.
        first = await heartbeat(self.db, job_id, token, self.lease_ms)
        if first is not WriteOutcome.OK:
            log.warning("event=not_started worker=%s job=%s token=%s reason=%s", self.worker_id, job_id, token, first.value)
            if first is WriteOutcome.CANCELED:
                # Our first heartbeat finalized a cancel that arrived right after the claim:
                # that is a terminal outcome too, and it must reach the children.
                await deliver_if_pending(self.db, job_id)
            return first

        handler = HANDLERS.get(job["type"])
        if handler is None:
            return await self._failed(claim, f"unknown job type {job['type']!r}", permanent=True)

        timeout = float(job.get("timeout_seconds") or self.settings.default_timeout_seconds)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout  # monotonic: the ONLY thing the worker's own clock decides
        handler_task = asyncio.create_task(handler(job.get("payload") or {}))
        heartbeat_task = asyncio.create_task(self._heartbeat_loop(job_id, token))
        stop_task = asyncio.create_task(self.stopping.wait())
        try:
            done, _ = await asyncio.wait(
                {handler_task, heartbeat_task, stop_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
            if stop_task in done and handler_task not in done and heartbeat_task not in done:
                # SIGTERM: give the handler the grace period (still heartbeating), never past its timeout.
                grace = max(0.0, min(self.settings.shutdown_grace_seconds, deadline - loop.time()))
                log.info("event=draining worker=%s job=%s grace_s=%.1f", self.worker_id, job_id, grace)
                done, _ = await asyncio.wait(
                    {handler_task, heartbeat_task}, timeout=grace, return_when=asyncio.FIRST_COMPLETED
                )
            if not done or done == {stop_task}:
                done = set()
            if handler_task in done:
                heartbeat_task.cancel()
                await _quietly(heartbeat_task)
                error = handler_task.exception()
                if error is None:
                    outcome = await complete(self.db, job_id, token, handler_task.result())
                else:
                    outcome = await self._failed(
                        claim, f"{type(error).__name__}: {error}", permanent=isinstance(error, PermanentError)
                    )
            elif heartbeat_task in done:
                # Lease lost or cancel requested: stop the handler and throw its work away.
                handler_task.cancel()
                await _quietly(handler_task)
                outcome = heartbeat_task.result()
            elif self.stopping.is_set() and loop.time() < deadline:
                # Grace period over: hand the job back and refund the attempt.
                handler_task.cancel()
                heartbeat_task.cancel()
                await _quietly(handler_task)
                await _quietly(heartbeat_task)
                outcome = await release(self.db, job_id, token)
                log.info("event=released worker=%s job=%s token=%s write=%s", self.worker_id, job_id, token, outcome.value)
            else:
                # Time limit passed: stop renewing the lease and treat the run as failed.
                handler_task.cancel()
                heartbeat_task.cancel()
                await _quietly(handler_task)
                await _quietly(heartbeat_task)
                outcome = await self._failed(claim, f"timed out after {timeout:g}s", permanent=False)
        finally:
            for task in (handler_task, heartbeat_task, stop_task):
                if not task.done():
                    task.cancel()
                    await _quietly(task)
        if outcome is not WriteOutcome.LOST:
            await deliver_if_pending(self.db, job_id)  # no-op unless the run ended in a terminal state
        level = logging.INFO if outcome is WriteOutcome.OK else logging.WARNING
        log.log(level, "event=finished worker=%s job=%s token=%s write=%s", self.worker_id, job_id, token, outcome.value)
        return outcome

    async def _failed(self, claim: Claim, message: str, permanent: bool) -> WriteOutcome:
        return await fail(self.db, claim.job, claim.token, message, self.worker_id, permanent, self.settings, self.rng)

    async def _heartbeat_loop(self, job_id: Any, token: int) -> WriteOutcome:
        """Renew the lease every HEARTBEAT_SECONDS. Returns only when the lease is lost or the job canceled.

        Self-fence: if no renewal has succeeded for a full lease (monotonic clock), give up.
        The lease must have expired by then, so nothing we could save would be accepted.
        """
        loop = asyncio.get_running_loop()
        last_ok = loop.time()
        while True:
            await asyncio.sleep(self.settings.heartbeat_seconds)
            try:
                outcome = await heartbeat(self.db, job_id, token, self.lease_ms)
            except PyMongoError as exc:
                log.warning("event=heartbeat_error worker=%s job=%s err=%s", self.worker_id, job_id, type(exc).__name__)
                if loop.time() - last_ok >= self.settings.lease_seconds:
                    return WriteOutcome.LOST
                continue
            if outcome is not WriteOutcome.OK:
                log.warning("event=heartbeat_rejected worker=%s job=%s token=%s reason=%s", self.worker_id, job_id, token, outcome.value)
                return outcome
            last_ok = loop.time()

    async def _idle(self) -> None:
        await self._sleep(self.rng.uniform(self.settings.idle_poll_min_seconds, self.settings.idle_poll_max_seconds))

    async def _sleep(self, seconds: float) -> None:
        """Sleep, but wake immediately when a stop is requested."""
        try:
            await asyncio.wait_for(self.stopping.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass


async def main_async() -> None:
    settings = get_settings()
    setup_logging(settings.log_level)
    client = make_client(settings)
    db = client[settings.mongo_db]
    worker = Worker(db, settings, make_worker_id(settings))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, worker.request_stop)
    try:
        await wait_for_mongo(db, settings.mongo_startup_timeout_seconds)
        await ensure_indexes(db)
        await worker.run()
    finally:
        await client.close()


def run() -> None:
    asyncio.run(main_async())
