"""Built-in job handlers. A handler is `async def handler(payload: dict) -> result`.

Delivery guarantee for handler authors: a handler may run MORE THAN ONCE (at-least-once),
for example when a worker crashes or freezes mid-run. Fencing tokens ensure that at most ONE
run can save a result. Handlers with outside side effects (emails, payments) must therefore
be idempotent, e.g. keyed by the job id.

Raise PermanentError for failures that retrying cannot fix: the job then goes straight to
the dead-letter queue.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Any

Handler = Callable[[dict[str, Any]], Awaitable[Any]]


class PermanentError(Exception):
    """A failure that retrying cannot fix. The job goes to the dead-letter queue at once."""


def _number(payload: dict[str, Any], key: str, default: float, low: float, high: float) -> float:
    value = payload.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
        raise PermanentError(f"payload.{key} must be a number between {low} and {high}")
    return float(value)


async def echo(payload: dict[str, Any]) -> Any:
    """Returns its payload."""
    return payload


async def sleep(payload: dict[str, Any]) -> Any:
    """Sleeps for payload.seconds (default 1)."""
    seconds = _number(payload, "seconds", 1.0, 0.0, 3600.0)
    await asyncio.sleep(seconds)
    return {"slept_seconds": seconds}


async def fail(payload: dict[str, Any]) -> Any:
    """Always fails (retryable). Set payload.permanent = true to raise PermanentError instead."""
    message = str(payload.get("message", "fail handler always fails"))
    if payload.get("permanent") is True:
        raise PermanentError(message)
    raise RuntimeError(message)


async def flaky(payload: dict[str, Any]) -> Any:
    """Fails with probability payload.failure_rate (default 0.5)."""
    rate = _number(payload, "failure_rate", 0.5, 0.0, 1.0)
    if random.random() < rate:
        raise RuntimeError(f"flaky handler failed (failure_rate={rate})")
    return {"ok": True}


HANDLERS: dict[str, Handler] = {"echo": echo, "sleep": sleep, "fail": fail, "flaky": flaky}
