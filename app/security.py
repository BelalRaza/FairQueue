"""API-key hashing."""

import hashlib


def hash_api_key(key: str) -> str:
    """SHA-256 hex digest of an API key.

    Passwords need a deliberately slow, salted hash (bcrypt) because they are low-entropy.
    API keys are long random strings, so a fast unsalted hash is the standard choice. It also
    lets us find the tenant by hash through a unique index, which a per-key salt would prevent.
    """
    return hashlib.sha256(key.encode("utf-8")).hexdigest()
