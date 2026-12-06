"""GET /health: shows that the API and its database connection are up."""

import asyncio

from fastapi import APIRouter, Request
from pydantic import BaseModel
from pymongo.errors import PyMongoError

from app.errors import AppError

router = APIRouter(tags=["health"])


class HealthResponse(BaseModel):
    status: str
    api: str
    db: str


@router.get("/health", response_model=HealthResponse)
async def health(request: Request) -> HealthResponse:
    db = request.app.state.db
    try:
        await asyncio.wait_for(db.command("ping"), timeout=2.0)
    except (PyMongoError, asyncio.TimeoutError) as exc:
        raise AppError(503, "db_unavailable", "Database is not reachable", {"reason": type(exc).__name__}) from exc
    return HealthResponse(status="ok", api="up", db="up")
