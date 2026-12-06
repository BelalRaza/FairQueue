"""Explain the real claim query: the evidence for DSA.md section 6.1.

Run it (prints JSON to stdout):

    docker compose run --rm -T -e MONGO_DB=scheduler_explain tests \
        python -m app.tools.explain_claim 200000 > docs/explain-claim.json

The tool seeds synthetic jobs into a SCRATCH database, explains the exact findAndModify the worker
runs (same filter, sort and update as app.core.claim), then drops the scratch database.
"""

import asyncio
import json
import random
import sys
from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from app.config import get_settings
from app.core.claim import CLAIM_SORT, claim_filter, claim_update
from app.db import JOBS, db_now, ensure_indexes, make_client

# A realistic mix: most stored jobs are finished history, and some waiting jobs are delayed.
STATUS_MIX = [
    ("succeeded", 0.40), ("dead", 0.05), ("canceled", 0.05), ("running", 0.05),
    ("pending_ready", 0.30), ("pending_future", 0.15),
]
TENANTS = ["alpha", "beta", "gamma"]


def plan_stages(node: Any) -> list[dict[str, Any]]:
    """Every stage dict anywhere in an explain plan (classic or slot-based engine)."""
    found: list[dict[str, Any]] = []
    if isinstance(node, dict):
        if "stage" in node:
            found.append(node)
        for value in node.values():
            found.extend(plan_stages(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(plan_stages(value))
    return found


def summarize(explain: dict[str, Any]) -> dict[str, Any]:
    stages = plan_stages(explain.get("queryPlanner", {}).get("winningPlan", {}))
    ixscans = [s for s in stages if s.get("stage") == "IXSCAN"]
    stats = explain.get("executionStats", {})
    return {
        "stages": [s["stage"] for s in stages],
        "index_used": [s.get("indexName") for s in ixscans],
        "index_bounds": [s.get("indexBounds") for s in ixscans],
        "has_sort_stage": any(s["stage"] == "SORT" for s in stages),
        "has_collscan": any(s["stage"] == "COLLSCAN" for s in stages),
        "keys_examined": stats.get("totalKeysExamined"),
        "docs_examined": stats.get("totalDocsExamined"),
        "n_returned": stats.get("nReturned"),
        "execution_ms": stats.get("executionTimeMillis"),
    }


async def build_dataset(db: AsyncDatabase, n: int, now: datetime, seed: int = 7) -> dict[str, int]:
    rng = random.Random(seed)
    kinds = [k for k, _ in STATUS_MIX]
    weights = [w for _, w in STATUS_MIX]
    counts: dict[str, int] = {}
    batch: list[dict[str, Any]] = []
    for _ in range(n):
        kind = rng.choices(kinds, weights=weights)[0]
        counts[kind] = counts.get(kind, 0) + 1
        if kind == "pending_future":
            run_at = now + timedelta(seconds=rng.randint(60, 3600))
        else:
            run_at = now - timedelta(seconds=rng.randint(0, 86_400))
        batch.append({
            "_id": ObjectId(), "tenant_id": rng.choice(TENANTS), "type": "echo", "payload": {},
            "priority": rng.randint(0, 9), "status": "pending" if kind.startswith("pending") else kind,
            "run_at": run_at, "attempts": 0, "max_attempts": 3, "fence": 0,
        })
        if len(batch) == 5000:
            await db[JOBS].insert_many(batch)
            batch = []
    if batch:
        await db[JOBS].insert_many(batch)
    return counts


async def build_worst_case(db: AsyncDatabase, tenant_id: str, now: datetime, delayed: int) -> None:
    """Adversarial shape for the index: many DELAYED jobs at the top priority, one ready job at the bottom.

    The claim index is (tenant, priority desc, run_at asc). Priority is unbounded, so `run_at <= now` is checked
    inside each priority level. This measures whether the scan walks every delayed key or seeks past them.
    """
    docs = [
        {"_id": ObjectId(), "tenant_id": tenant_id, "type": "echo", "payload": {}, "priority": 9 - (i % 9),
         "status": "pending", "run_at": now + timedelta(seconds=60 + i), "attempts": 0, "max_attempts": 3, "fence": 0}
        for i in range(delayed)
    ]
    docs.append({"_id": ObjectId(), "tenant_id": tenant_id, "type": "echo", "payload": {}, "priority": 0,
                 "status": "pending", "run_at": now - timedelta(seconds=1), "attempts": 0, "max_attempts": 3, "fence": 0})
    for start in range(0, len(docs), 5000):
        await db[JOBS].insert_many(docs[start:start + 5000])


async def explain_claim(db: AsyncDatabase, tenant_id: str, now: datetime, *, expr_now: bool = False) -> dict[str, Any]:
    """explain(executionStats) of the worker's claim. With expr_now, the run_at check uses $expr/$$NOW instead."""
    query = claim_filter(tenant_id, now)
    if expr_now:
        query = {"tenant_id": tenant_id, "status": "pending", "$expr": {"$lte": ["$run_at", "$$NOW"]}}
    return await db.command(
        {
            "explain": {
                "findAndModify": JOBS,
                "query": query,
                "sort": dict(CLAIM_SORT),
                "update": claim_update("explain-tool", 30_000),
                "new": True,
            },
            "verbosity": "executionStats",
        },
        codec_options=db.codec_options,
    )


async def main(n: int) -> None:
    settings = get_settings()
    if not settings.mongo_db.endswith("_explain"):
        sys.exit("refusing to run: set MONGO_DB=<name>_explain (this tool drops that database)")
    client = make_client(settings)
    db = client[settings.mongo_db]
    try:
        await client.drop_database(settings.mongo_db)
        await ensure_indexes(db)
        now = await db_now(db)
        counts = await build_dataset(db, n, now)
        literal = await explain_claim(db, "alpha", now)
        expr = await explain_claim(db, "alpha", now, expr_now=True)
        await build_worst_case(db, "worst", now, delayed=20_000)
        worst = await explain_claim(db, "worst", now)
        report = {
            "what": "explain(executionStats) of the claim findAndModify in app/core/claim.py",
            "dataset": {"jobs": n, "tenants": len(TENANTS), "by_kind": counts},
            "claim": {"filter": claim_filter("alpha", now), "sort": dict(CLAIM_SORT)},
            "chosen_literal_db_now": summarize(literal),
            "alternative_expr_dollar_now": summarize(expr),
            "worst_case_20000_delayed_at_priorities_1_to_9_one_ready_at_0": summarize(worst),
            "raw_chosen": {
                "winningPlan": literal.get("queryPlanner", {}).get("winningPlan"),
                "executionStats": {k: v for k, v in literal.get("executionStats", {}).items() if k != "allPlansExecution"},
            },
        }
        print(json.dumps(report, indent=2, default=str))
    finally:
        await client.drop_database(settings.mongo_db)
        await client.close()


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 200_000))
