# Architecture

> **Draft, Phase 1.** Sections 1–3 describe code that exists and is tested. Sections 4–10 are
> written in the phase that builds them; until then they are marked *not built yet*.

**The one idea everything rests on:** every guarantee is a single-document conditional update,
and the filter carries the rule. MongoDB makes a single-document write atomic, so we need no
locks, leader election or coordinator. Workers never talk to each other; they share only the
database.

| Guarantee | The filter that enforces it |
|---|---|
| Only one worker claims a job | `status: "pending", run_at ≤ now` (the first update wins, the rest match nothing) |
| A worker that lost its lease can't write | `_id, fence: <my token>, status: "running", lease_until > $$NOW` |
| One job per idempotency key / cron tick | a unique index *(not built yet)* |

## 1. Parts and flow

```
                         ┌──────────────────────────────┐
  Client ──X-API-Key──►  │  API (FastAPI, :8000)        │
  (tenant)   HTTP        │  auth · validate · insert    │
                         └──────────────┬───────────────┘
                                        │ insert / read
                                        ▼
                ┌──────────────────────────────────────────────┐
                │      MongoDB 7 (single-node replica set)     │
                │  tenants · jobs · schedules · scheduler_state │
                └───────▲──────────────▲──────────────▲────────┘
                        │              │              │
                  ┌─────┴─────┐  ┌─────┴─────┐  ┌─────┴─────┐
                  │ worker-1  │  │ worker-2  │  │ worker-3  │   same image, 3 replicas
                  └───────────┘  └───────────┘  └───────────┘
```

| Part | What it does |
|---|---|
| `mongo` | MongoDB 7 as a single-node replica set (transactions need one). Its healthcheck runs `rs.initiate` on first boot, so a fresh volume needs no manual step. |
| `seed` | One-shot, idempotent: creates the 3 demo tenants (API keys stored as SHA-256) and the fairness document. Safe to re-run. |
| `api` | FastAPI. Authenticates the `X-API-Key`, validates the body (Pydantic), inserts the job with `run_at` taken from the **database clock**, and reads jobs back. It never runs jobs. |
| `worker` ×3 | Separate processes. Loop: claim (one transaction) → first fenced heartbeat → run the handler with a heartbeat task and a timeout → fenced finish. Idle workers sleep a random 0.2–1.0 s. |

**Life of a job (Phase 1):** `POST /jobs` → `pending` → a worker claims it (`running`,
`fence + 1`, lease set from `$$NOW`) → handler runs → `succeeded` with the result, or on error
`pending` again after backoff, or `dead` when attempts run out or the error is permanent.

**Surviving a MongoDB outage (tested):** with Mongo stopped, workers log
`ServerSelectionTimeoutError`, wait 2 s and retry; the API answers `503 db_unavailable` with
`Retry-After: 2`. When Mongo returns, both continue without a restart.

## 2. Data model, indexes, and where fairness lives

**`tenants`**: `{_id: "alpha", name, weight, api_key_hash}`. The plain key is never stored.

**`jobs`** (one document per job; the fields that matter for correctness):

| Field | Meaning |
|---|---|
| `tenant_id` | Owner. Every query filters on it. |
| `status` | `pending · running · succeeded · dead` (`blocked`, `canceled` come with later phases) |
| `priority`, `run_at` | Order inside a tenant: higher priority first, then the job that became ready earliest |
| `fence` | Fencing token. +1 on every claim, never reset. The API shows it as `fencing_token`. |
| `lease_until`, `worker_id` | Who holds the job and until when, in DB time |
| `attempts`, `max_attempts` | +1 on each claim. A failure with attempts left → `pending` with backoff; otherwise `dead`. |
| `errors` | The last 10 errors: `{at, worker_id, attempt, message}` |
| `result`, `last_error` | The saved outcome. Only a write that passes the fence check can set them. |
| `propagated`, `needs_reconcile` | Outbox flags for parent → child outcomes *(used from Phase 4)* |

**Indexes on `jobs`** (created at startup by `ensure_indexes`, idempotent):

| Name | Key | Partial on | Used by |
|---|---|---|---|
| `claim_pending` | `tenant_id 1, priority -1, run_at 1, _id 1` | `status: "pending"` | the claim (see DSA §6.1) |
| `running_by_lease` | `lease_until 1` | `status: "running"` | finding expired leases *(Phase 2)* |
| `children_by_parent` | `parents 1` | | `GET /jobs/{id}` children; unblocking *(Phase 4)* |
| `idempotency_key_unique` | `tenant_id, idempotency_key` (unique) | key is a string | exactly-once submit *(Phase 3)* |
| `cron_tick_unique` | `schedule_id, schedule_tick` (unique) | `schedule_id` exists | one job per tick *(Phase 5)* |
| `tenant_status`, `tenant_type`, `tenant_recent` | `tenant_id`, then `status` / `type`, then `_id -1` | | listing and filters |
| `unpropagated` | `finished_at 1` | `propagated: false` | outcome-delivery repair *(Phase 4)* |
| `needs_reconcile` | `created_at 1` | `needs_reconcile: true` | child-recheck repair *(Phase 4)* |

The partial filters keep the hot indexes small: `claim_pending` holds only waiting jobs, not the
history of finished ones.

**Where fairness lives:** one document, `scheduler_state {_id: "fairness", vclock, vtime: {tenant:
virtual time}}`. It is read and written **only inside the claim transaction**; no worker keeps
fairness state in memory.

## 3. The exact claim operation, and what happens if a reply is lost

One claim is one short transaction (`app/core/claim.py`):

```python
# snapshot read concern, majority write concern
state   = scheduler_state.find_one({_id: "fairness"})
tenants = tenants.find({}, {weight: 1})
for tenant in fairness_order(tenants, state):            # lowest virtual start time first
    job = jobs.find_one_and_update(                        # ONE atomic op; never find-then-update
        {tenant_id: tenant, status: "pending", run_at: {$lte: db_now}},
        [{$set: {status: "running", fence: fence + 1, attempts: attempts + 1,
                 lease_until: $$NOW + lease_ms, worker_id, started_at: $$NOW}}],
        sort={priority: -1, run_at: 1, _id: 1})
    if job:
        scheduler_state.update_one({_id: "fairness"},     # written LAST
            {$set: {"vtime.<tenant>": S + 1/weight, vclock: S}})
        commit
        return job
abort; return None
```

- **Why a transaction:** the job claim and the fairness charge must both happen or neither. A
  crash between two separate writes would give a tenant a free, uncounted turn.
- **Why the state document is written last:** every successful claim writes the same
  document, so two concurrent claims conflict. One commits; the other gets a
  `TransientTransactionError` and retries after a jittered pause (up to 200 ms), re-reading the
  fairness state. Decisions are serialized without a lock.
- **Why `db_now` and not the worker's clock:** `run_at ≤ now` uses the server's time (read with
  the `hello` command just before the transaction), and `lease_until` is computed by `$$NOW`
  inside the update. A worker whose clock is off by minutes still claims nothing early.

**Lost replies:**
- *Reply to a statement inside the transaction is lost* (network error): the driver labels the
  error `TransientTransactionError`. We abort and retry the whole transaction. Nothing was
  committed, so nothing is lost or duplicated.
- *Reply to the commit is lost* (`UnknownTransactionCommitResult`): commit is retried up to 3
  times (commit is safe to retry). If the outcome is still unknown, the worker **does not run the
  handler** (`ClaimUncertain`). If the commit did land, the job sits `running` until its lease
  expires, then is treated as a failed attempt *(lease recovery is Phase 2)*. Cost: one attempt
  used without running. Benefit: a handler never runs for a claim that might not exist.
- *Commit confirmed, but slow:* the handler still waits for **one fenced heartbeat** to succeed.
  That write only matches if `fence` is ours, `status` is `running` and `lease_until > $$NOW`. If
  the lease ran out during a slow commit, the heartbeat matches nothing and the handler never
  starts. Tested: `test_worker__handler_not_started_when_lease_expired_before_first_heartbeat`.

*Not yet proven by fault injection:* the two lost-reply paths above follow the MongoDB
transactions specification and our code handles both labels, but no test drops a reply on
purpose yet.

## 4. Lease timeline and the zombie worker — *not built yet (Phase 2)*
## 5. Time sources — *not built yet (Phase 2)*
## 6. Fairness in plain words, and its DB cost — *not built yet (Phase 3)*
## 7. Retries and the dead-letter queue — *not built yet (Phase 2)*
## 8. Workflows (DAG) and cascade cancel — *not built yet (Phase 4)*
## 9. Failure halfway — *not built yet*
## 10. AWS and 100× scaling — *not built yet*
## What I left out, and what I would build next — *not written yet*
