"""Shared FastAPI dependencies."""

from typing import Annotated

from fastapi import Depends, Request
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings


def get_db(request: Request) -> AsyncDatabase:
    return request.app.state.db


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings


DbDep = Annotated[AsyncDatabase, Depends(get_db)]
SettingsDep = Annotated[Settings, Depends(get_app_settings)]
