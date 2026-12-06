"""FastAPI application: wiring, lifespan and routers."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pymongo.asynchronous.database import AsyncDatabase

from app.api import dlq, health, jobs, schedules, workflows
from app.config import Settings, get_settings
from app.db import ensure_indexes, make_client, wait_for_mongo
from app.errors import install_error_handlers
from app.logsetup import setup_logging


def create_app(db: AsyncDatabase | None = None, settings: Settings | None = None) -> FastAPI:
    """Build the app. Tests pass their own `db`; production connects in the lifespan."""
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        setup_logging(settings.log_level)
        client = make_client(settings)
        database = client[settings.mongo_db]
        await wait_for_mongo(database, settings.mongo_startup_timeout_seconds)
        await ensure_indexes(database)
        app.state.db = database
        try:
            yield
        finally:
            await client.close()

    app = FastAPI(
        title="FairQueue job scheduler",
        version="0.1.0",
        lifespan=None if db is not None else lifespan,
    )
    app.state.settings = settings
    if db is not None:
        app.state.db = db
    install_error_handlers(app)
    app.include_router(health.router)
    app.include_router(jobs.router)
    app.include_router(dlq.router)
    app.include_router(workflows.router)
    app.include_router(schedules.router)
    return app


app = create_app()
