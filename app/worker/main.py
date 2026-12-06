"""Worker process: a separate OS process that shares nothing with other workers except MongoDB.

Phase 0: connects, logs its id, idles with jitter, and exits cleanly on SIGTERM.
Phase 1 adds the claim -> run -> fenced finish loop.
"""

import asyncio
import logging
import random
import signal
import socket
import uuid

from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

from app.config import Settings, get_settings
from app.db import ensure_indexes, make_client, wait_for_mongo
from app.logsetup import setup_logging

log = logging.getLogger("app.worker")


def make_worker_id(settings: Settings) -> str:
    # The random suffix keeps the id unique even when Docker restarts the same container.
    return settings.worker_id or f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"


class Worker:
    def __init__(self, db: AsyncDatabase, settings: Settings, worker_id: str) -> None:
        self.db = db
        self.settings = settings
        self.worker_id = worker_id
        self.stopping = asyncio.Event()

    def request_stop(self) -> None:
        if not self.stopping.is_set():
            log.info("worker=%s signal received: stop claiming new jobs", self.worker_id)
            self.stopping.set()

    async def run(self) -> None:
        log.info("worker=%s started", self.worker_id)
        while not self.stopping.is_set():
            try:
                await self._idle()  # Phase 1: claim -> run handler -> fenced finish
            except PyMongoError as exc:
                # Survive brief MongoDB outages instead of crashing for good.
                log.warning("worker=%s db error (%s); backing off", self.worker_id, type(exc).__name__)
                await self._sleep(2.0)
        log.info("worker=%s stopped", self.worker_id)

    async def _idle(self) -> None:
        await self._sleep(random.uniform(self.settings.idle_poll_min_seconds, self.settings.idle_poll_max_seconds))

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
