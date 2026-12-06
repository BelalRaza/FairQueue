"""Phase 5 (partial): Idempotency-Key, listing with cursor pagination, stats, isolation of every endpoint."""

import asyncio

import httpx
from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.db import JOBS
from tests.helpers import auth, insert_job


async def test_idempotency__same_key_20_concurrent_one_job(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    for rnd in range(20):
        await seeded_db[JOBS].delete_many({})
        headers = {**auth(keys["alpha"]), "Idempotency-Key": f"order-{rnd}"}
        resps = await asyncio.gather(*(api.post("/jobs", json={"type": "echo", "payload": {"r": rnd}}, headers=headers)
                                       for _ in range(20)))
        assert sorted(r.status_code for r in resps) == [200] * 19 + [201], rnd
        assert len({r.json()["id"] for r in resps}) == 1, rnd
        assert await seeded_db[JOBS].count_documents({}) == 1, rnd


async def test_idempotency__same_key_different_body_409_and_keys_are_per_tenant(
    api: httpx.AsyncClient, keys: dict[str, str]
) -> None:
    h = {**auth(keys["alpha"]), "Idempotency-Key": "k1"}
    assert (await api.post("/jobs", json={"type": "echo", "payload": {"a": 1}}, headers=h)).status_code == 201
    r = await api.post("/jobs", json={"type": "echo", "payload": {"a": 2}}, headers=h)
    assert r.status_code == 409 and r.json()["error"]["code"] == "conflict"
    hb = {**auth(keys["beta"]), "Idempotency-Key": "k1"}  # same key, other tenant: independent
    assert (await api.post("/jobs", json={"type": "echo"}, headers=hb)).status_code == 201


async def test_pagination__cursor_walks_all_no_duplicates(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    ids = {str(await insert_job(seeded_db, "alpha")) for _ in range(23)}
    await insert_job(seeded_db, "beta")
    seen: list[str] = []
    cursor = None
    while True:
        params = {"limit": 5, **({"cursor": cursor} if cursor else {})}
        page = (await api.get("/jobs", params=params, headers=auth(keys["alpha"]))).json()
        seen += [j["id"] for j in page["items"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert len(seen) == len(set(seen)) == 23 and set(seen) == ids
    filtered = (await api.get("/jobs", params={"status": "running"}, headers=auth(keys["alpha"]))).json()
    assert filtered["items"] == []
    bad = await api.get("/jobs", params={"status": "nope"}, headers=auth(keys["alpha"]))
    assert bad.status_code == 422


async def test_stats__counts_by_status_for_own_tenant_only(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    for _ in range(3):
        await insert_job(seeded_db, "alpha")
    await insert_job(seeded_db, "beta")
    body = (await api.get("/stats", headers=auth(keys["alpha"]))).json()
    assert body["counts"]["pending"] == 3 and body["total"] == 3


async def test_isolation__a_cannot_read_list_cancel_replay_b_404(
    api: httpx.AsyncClient, keys: dict[str, str], seeded_db: AsyncDatabase
) -> None:
    b_job = str(await insert_job(seeded_db, "beta"))
    await seeded_db[JOBS].update_one({"_id": ObjectId(b_job)}, {"$set": {"status": "dead", "propagated": True}})
    a = auth(keys["alpha"])
    assert (await api.get(f"/jobs/{b_job}", headers=a)).status_code == 404
    assert (await api.post(f"/jobs/{b_job}/cancel", headers=a)).status_code == 404
    assert (await api.post(f"/dlq/{b_job}/replay", headers=a)).status_code == 404
    assert (await api.get("/jobs", headers=a)).json()["items"] == []
    assert (await api.get("/dlq", headers=a)).json()["items"] == []
    assert (await seeded_db[JOBS].find_one({"_id": ObjectId(b_job)}))["status"] == "dead"  # untouched


async def test_isolation__bad_key_401(api: httpx.AsyncClient) -> None:
    for method, path in (("GET", "/jobs"), ("GET", "/stats"), ("GET", "/dlq"), ("POST", f"/jobs/{ObjectId()}/cancel"),
                         ("POST", f"/dlq/{ObjectId()}/replay")):
        r = await api.request(method, path, headers=auth("nope"))
        assert r.status_code == 401 and r.json()["error"]["code"] == "unauthorized", path
