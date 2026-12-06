"""Retry backoff with jitter (a pure function, so it can be tested on its own)."""

import random


def backoff_seconds(failed_attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Delay before attempt N+1, after attempt N failed.

    min(cap, base * 2^(N-1)), then reduced by random jitter so the final delay lies between
    50% and 100% of that value. Jitter spreads retries out so they don't all hit at once.
    """
    n = max(1, failed_attempt)
    ceiling = min(cap, base * (2 ** min(n - 1, 60)))
    return ceiling * (rng or random).uniform(0.5, 1.0)
