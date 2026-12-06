"""Retry backoff with jitter (a pure function, so it can be tested on its own)."""

import random


def backoff_seconds(
    failed_attempt: int, base: float, cap: float, rng: random.Random | None = None, jitter_min: float = 0.5
) -> float:
    """Delay before attempt N+1, after attempt N failed.

    min(cap, base * 2^(N-1)), then reduced by random jitter so the final delay lies between
    jitter_min (default 50%) and 100% of that value. Jitter spreads retries out so they don't
    all hit at once. jitter_min = 1.0 turns jitter off.
    """
    if not 0.0 <= jitter_min <= 1.0:
        raise ValueError("jitter_min must be between 0 and 1")
    n = max(1, failed_attempt)
    ceiling = min(cap, base * (2 ** min(n - 1, 60)))
    return ceiling * (rng or random).uniform(jitter_min, 1.0)
