"""Tenant authentication: the X-API-Key header identifies exactly one tenant."""

from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header

from app.api.deps import DbDep
from app.db import TENANTS
from app.errors import AppError
from app.security import hash_api_key


@dataclass(frozen=True)
class Tenant:
    id: str
    weight: int


async def current_tenant(
    db: DbDep,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> Tenant:
    if not x_api_key:
        raise AppError(401, "unauthorized", "Missing X-API-Key header")
    doc = await db[TENANTS].find_one({"api_key_hash": hash_api_key(x_api_key)}, {"weight": 1})
    if doc is None:
        raise AppError(401, "unauthorized", "Invalid API key")
    return Tenant(id=doc["_id"], weight=int(doc.get("weight", 1)))


TenantDep = Annotated[Tenant, Depends(current_tenant)]
