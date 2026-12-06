"""Pydantic request and response models."""

import json
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

MAX_PAYLOAD_BYTES = 64 * 1024

JobStatus = Literal["blocked", "pending", "running", "succeeded", "dead", "canceled"]
ParentFailurePolicy = Literal["cancel", "hold", "continue"]


def _check_keys(value: Any, path: str = "payload") -> None:
    """MongoDB field names may not start with '$' or contain '.'. Reject them as 422, not a 500."""
    if isinstance(value, dict):
        for key, item in value.items():
            if key.startswith("$") or "." in key:
                raise ValueError(f"{path}: key {key!r} may not start with '$' or contain '.'")
            _check_keys(item, f"{path}.{key}")
    elif isinstance(value, list):
        for i, item in enumerate(value):
            _check_keys(item, f"{path}[{i}]")


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: str = Field(min_length=1, max_length=64, description="Handler name, e.g. echo, sleep, fail, flaky")
    payload: dict[str, Any] = Field(default_factory=dict, description="JSON object, at most 64 KB")
    priority: int = Field(5, ge=0, le=9, description="0 = lowest, 9 = highest")
    run_at: datetime | None = Field(None, description="Earliest start (UTC). Naive times are read as UTC")
    delay_seconds: float | None = Field(None, ge=0, le=365 * 24 * 3600)
    max_attempts: int | None = Field(None, ge=1, le=10, description="Default 3")
    timeout_seconds: int | None = Field(None, ge=1, le=24 * 3600, description="Default 300")

    @field_validator("type")
    @classmethod
    def _known_type(cls, value: str) -> str:
        from app.worker.handlers import HANDLERS

        if value not in HANDLERS:
            raise ValueError(f"unknown job type {value!r}; known types: {sorted(HANDLERS)}")
        return value

    @field_validator("payload")
    @classmethod
    def _payload_limits(cls, value: dict[str, Any]) -> dict[str, Any]:
        size = len(json.dumps(value, separators=(",", ":")).encode("utf-8"))
        if size > MAX_PAYLOAD_BYTES:
            raise ValueError(f"payload is {size} bytes; the limit is {MAX_PAYLOAD_BYTES}")
        _check_keys(value)
        return value

    @field_validator("run_at")
    @classmethod
    def _as_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def _one_time_field(self) -> "JobCreate":
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("set either run_at or delay_seconds, not both")
        return self


class ErrorRecord(BaseModel):
    at: datetime | None = None
    worker_id: str | None = None
    attempt: int | None = None
    message: str


class JobOut(BaseModel):
    id: str
    tenant_id: str
    type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_seconds: int
    fencing_token: int
    result: Any = None
    last_error: str | None = None
    errors: list[ErrorRecord] = Field(default_factory=list)
    parents: list[str] = Field(default_factory=list)
    children: list[str] = Field(default_factory=list)
    on_parent_failure: ParentFailurePolicy = "cancel"
    cancel_requested: bool = False
    canceled_by: str | None = None
    worker_id: str | None = None
    lease_until: datetime | None = None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None


class JobPage(BaseModel):
    """One page of a list. Pass `next_cursor` back as `?cursor=` for the next page; null means the end."""

    items: list[JobOut]
    next_cursor: str | None = None
