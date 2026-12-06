# Architecture

> All sections describe code that exists and is tested (83 tests, real MongoDB), unless marked otherwise.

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
| `worker` ×3 | Separate processes. Job loop: claim (one transaction) → first fenced heartbeat → run the handler with a heartbeat task and a timeout → fenced finish. Idle workers sleep a random 0.2–1.0 s. A **maintenance loop** runs beside it in every worker (every 1 s): it recovers expired leases, so one surviving worker is enough. |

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
| `running_by_lease` | `lease_until 1` | `status: "running"` | finding expired leases (maintenance) |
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
  expires, then maintenance treats it as a failed attempt (§4). Cost: one attempt
  used without running. Benefit: a handler never runs for a claim that might not exist.
- *Commit confirmed, but slow:* the handler still waits for **one fenced heartbeat** to succeed.
  That write only matches if `fence` is ours, `status` is `running` and `lease_until > $$NOW`. If
  the lease ran out during a slow commit, the heartbeat matches nothing and the handler never
  starts. Tested: `test_worker__handler_not_started_when_lease_expired_before_first_heartbeat`.

*Not yet proven by fault injection:* the two lost-reply paths above follow the MongoDB
transactions specification and our code handles both labels, but no test drops a reply on
purpose yet.

## 4. Lease timeline, the zombie worker, and where the token is checked

```
DB time ─────────────────────────────────────────────────────────────────────►
A claims (fence 1, lease_until = now+30s)
│ heartbeat every 10 s: lease_until = $$NOW + 30 s  (fenced: only while still valid)
│        A freezes ✗ (GC pause, network cut, SIGKILL…)
│                         lease_until ─┤ A's lease is over: every A write now matches nothing
│                                      │ maintenance (any worker): expired → failed attempt
│                                      │   → pending, run_at = now + backoff, error "lease expired"
│                                      │                 B claims (fence 2) … B completes ✓ (fence 2)
│                                      │ A wakes: heartbeat/complete/fail with fence 1 → 0 matched → "lost lease"
```

**Where the token is checked:** inside the filter of every worker write (heartbeat, complete, fail,
release, cancel finalization), in the same atomic update:
`{_id, fence: <mine>, status: "running", lease_until > $$NOW}` (`app/core/fencing.py`).
Never by a separate read. A write that matches nothing tells the worker it lost the job: it cancels
the handler and throws the result away.

Two cases are tested separately:
- *The gap* (`test_lease__expired_worker_write_rejected_before_reclaim`): the lease is over but no one
  has recovered the job yet. A's writes are still rejected, because the filter compares
  `lease_until` with the DB's `$$NOW`, not with "has someone else claimed it".
- *The zombie* (`test_fencing__zombie_heartbeat_complete_fail_rejected_new_result_kept`): A's
  heartbeat, complete and fail are rejected both while B runs and after B finished; B's result and
  fence 2 stay.

**Recovery is the exact complement of the live filter:** maintenance only touches
`{fence: F, status: "running", lease_until <= $$NOW}`. A job is always either writable by its holder
or recoverable, never both, so there is no moment where both act. Two workers recovering the same
job: one matches, the other matches nothing.

**An expired lease is a failed attempt** (the brief): backoff and retry, `dead` when attempts run
out (this is what stops a *poison job* that kills every worker that touches it), or `canceled` if a
cancel was requested. **Real-process proof:** `test_crash__sigkill_mid_job_finishes_on_other_worker_attempts_correct`
SIGKILLs a worker subprocess mid-job; another process finishes it with `attempts: 2`, `fence: 2`.
Measured in Compose with the default 30 s lease: reclaimed **32 s** after the kill.

**Cancel of a running job:** the API sets `cancel_requested` (202). The holder's next fenced write
(heartbeat ≤ 10 s later) matches the "cancel requested" branch, finalizes `canceled` without saving
a result, and the worker stops the handler. If the holder is dead, maintenance finalizes `canceled`
when the lease expires.

**SIGTERM:** the worker stops claiming, keeps heartbeating, and gives the handler up to
`SHUTDOWN_GRACE_SECONDS` (25 s; Compose waits 40 s before SIGKILL). If it finishes, its result is
saved normally. If not, the worker **releases** the job: back to `pending` at once with the attempt
refunded (a shutdown is not the job's fault). The fence is not lowered. Verified with a real
`docker stop`.

## 5. Time sources

| Decision | Clock | How |
|---|---|---|
| Lease start, renewal, expiry | DB | `lease_until = $$NOW + lease` inside the update; the live filter compares with `$$NOW` |
| `run_at` on submit, on retry | DB | `db_now()` (the `hello` command's `localTime`) on submit; `$$NOW + backoff` on retry |
| "Is this job due?" (claim) | DB | `run_at <= db_now()` read just before the claim transaction |
| Expired-lease scan | DB | candidates by `lease_until <= db_now()`, then `$$NOW` again in the fenced update |
| "Has my handler run too long?" | worker, **monotonic** | `loop.time()`; a wall-clock jump can't move it |
| Worker self-fence | worker, **monotonic** | no successful heartbeat for one full lease → stop the handler |

Python's wall clock (`datetime.now()`, `time.time()`) is not used anywhere in `app/`; a test scans
the source for it. A second test shifts the worker's `time.time` by ±60 s and checks the lease still
follows DB time and a job due in 30 s is not claimed early. *Limit:* that test shifts Python's view
of the clock, not the container's OS clock (Docker containers share the host kernel clock).

## 6. Fairness in plain words, and its DB cost

Each tenant has a virtual clock that advances by `1/weight` per job served. The scheduler serves the
tenant whose clock is furthest behind; a returning idle tenant is lifted to the current global clock,
so it cannot save up turns. Inside that tenant, the highest-priority, longest-ready job runs. State is
one document (`scheduler_state`), read and written only inside the claim transaction. Measured (R9):
weights 1:1:3 → **20.0 / 20.0 / 60.0 %** over 1,000 claims with 3 concurrent claimers.

**DB cost per claim:** one transaction = read state (1 doc) + read tenants (T docs) + usually one indexed
`find_one_and_update` + one state write. Every claim writes the same document, so claims serialize:
~31 % of transactions retry with 3 claimers, ~86 % with 50 (still correct). **R6:** if a worker dies after
the state write and before commit, both writes roll back, but all claiming waits until MongoDB aborts
the orphaned transaction: measured **11.6–15.0 s** with `transactionLifetimeLimitSeconds=10`.

## 7. Retries and the dead-letter queue

- **What counts as a failure:** the handler raised, ran past `timeout_seconds` (default 300), or its
  lease expired. Each claim is one attempt.
- **Delay before attempt N+1:** `min(cap, base · 2^(N−1)) · U(0.5, 1.0)`, base 2 s, cap 300 s, both
  from env. A pure function (`app/core/retry.py`), applied in the DB as `run_at = $$NOW + delay`.
  The jitter spreads out retries of jobs that failed together.
- **`PermanentError`:** straight to `dead`, no retries left unused or not.
- **Dead:** when attempts run out. The job keeps its last 10 errors `{at, worker_id, attempt,
  message}` (`$slice` in the same update). `GET /dlq` lists the tenant's dead jobs, newest first,
  keyset-paginated on `_id`.
- **Replay** (`POST /dlq/{id}/replay`), replay-first: if the dead run's outcome hasn't reached its
  children yet, deliver it first; then requeue with one conditional update keyed to that run,
  `{_id, tenant_id, status: "dead", fence: F, propagated: true}` → `pending`, `attempts: 0`. Error
  history and fence are kept; the next claim raises the fence. Replaying a job that isn't dead, or a
  second time, is 409 and creates no work.
## 8. Workflows (DAG) and cascade cancel

- **Storage:** each job has `parents[]` (fixed) and `waiting_on[]` (parents not yet resolved). Children
  are found with the `children_by_parent` index. `POST /jobs` takes `depends_on` (existing jobs of the
  same tenant only, so it can't create a loop); `POST /workflows` creates up to 500 jobs with local keys,
  all-or-nothing in one transaction, after an iterative three-colour DFS rejects loops with the path
  (`a -> b -> c -> a`, 422).
- **Unblock exactly once:** when a parent succeeds, one pipeline update per child removes it from
  `waiting_on` and switches `blocked → pending` when the list becomes empty. Removing and switching are
  one atomic write, so only the update that removes the *last* parent can switch. Tested ×20 with two
  parents finishing and delivering concurrently (and twice each).
- **Parent failed** (dead or canceled), per child `on_parent_failure`: `cancel` (default) cancels the
  child and, through BFS, its blocked descendants, each recording `canceled_by`; `hold` leaves it blocked
  (a replayed parent that succeeds releases it); `continue` treats the parent as resolved.
- **Crash safety (the outbox):** every terminal write, **including each cascade cancel**, sets
  `propagated:false` in the same write. Delivery marks it done keyed to the run
  `{_id, fence, status, propagated:false}` and only applies an outcome that is still undelivered for
  that exact run. Maintenance re-delivers anything older than `REPAIR_GRACE_SECONDS`.
- **Child inserted while its parent finishes:** the child is inserted with `needs_reconcile:true`
  in the same insert, then rechecked against its parents; if the API dies first, maintenance does it.
- **Replay-first:** replay delivers the dead run's pending outcome to the children before requeueing.

## 9. Failure halfway

| What dies, where | State left behind | Recovery (tested) |
|---|---|---|
| Worker, mid-job (SIGKILL) | job `running`, lease ticking | lease expires → maintenance in any worker → retry with backoff (attempt counted) or dead. `test_crash__sigkill_mid_job…`; Compose: 32 s |
| Worker, after the fairness write, before commit | an open transaction | nothing committed; server aborts it after `transactionLifetimeLimitSeconds`. Claims stall 11.6–15.0 s meanwhile. `test_r6__…` |
| Worker, after finishing, before delivering to children | job terminal, `propagated:false` | maintenance re-delivers; replay delivers first. `test_cascade__crash_mid_bfs…` |
| API, after inserting a child, before the recheck | child `blocked`, `needs_reconcile:true` | maintenance rechecks. `test_dag__api_crash_after_child_insert…` |
| API, after saving a job, before replying | job exists, client saw an error | client retries with the same `Idempotency-Key` → same job (200) |
| API, mid-workflow | nothing (one transaction) | client retries. `test_workflow__all_or_nothing` |
| Cron, after inserting the tick's job, before advancing | job exists, `next_run_at` old | next pass: insert hits the unique index (no duplicate), then advances. `test_cron__three_schedulers…` |
| MongoDB blip | in-flight requests fail | API 503 + `Retry-After`; workers log, back off, continue (tested by stopping Mongo) |

## 10. AWS and 100× scaling

- **AWS:** MongoDB Atlas (or DocumentDB only if transactions and `$$NOW` pipelines are verified there)
  as a 3-node replica set; API on ECS Fargate behind an ALB; workers as a separate ECS service
  autoscaled on the `pending` count from `/stats`; secrets in Secrets Manager; logs to CloudWatch.
- **100× (≈ 300 workers):** the one fairness document is the bottleneck. We measured ~31 % retries
  with 3 claimers and ~86 % with 50, and a crashed claimer can stall claims ~10–15 s (R6). Next steps,
  in order: shard the fairness state by tenant group (each worker claims within a group; groups get
  shares by weight), keep a "tenants with ready work" set instead of scanning all tenants, lower
  `transactionLifetimeLimitSeconds`, and move history to a TTL/archived collection so `jobs` stays
  small. The claim index itself scales (10 keys examined in the worst case we measured).

## What I left out, and what I would build next

- A dedicated scheduler-state sharding scheme (see §10); today all claims serialize on one document.
- A request-body size cap returning 413 on `/workflows` (each payload is capped at 64 KB, so a 500-job
  workflow can still reach ~32 MB).
- Rate limiting per tenant, API-key rotation, per-tenant schedule caps.
- Fault-injection tests for lost replies (commit reply lost); today those paths follow the spec but
  are not forced in a test.

## Failure and threat note

- **Floods / huge payloads:** 64 KB per payload, 500 jobs per workflow, 100 parents per job; no
  per-tenant rate limit yet (a flood slows everyone's API, but fairness still shares the workers).
- **Id guessing:** ObjectIds are not secret, so every query filters on `tenant_id`; another tenant's id,
  a missing id and an invalid id all return the same 404.
- **Huge or looping workflows:** capped at 500 jobs; loops rejected with the path; DFS is iterative.
- **Poison job:** every claim counts as an attempt, including lease expiry, so a job that kills workers
  ends in the DLQ after `max_attempts`.
- **Client retry duplicates:** `Idempotency-Key` (unique index, body fingerprint, 409 on mismatch).
- **Zombie workers:** fencing token plus DB-clock lease check in every worker write.
- **Wrong clocks:** all decisions use the DB clock; the worker only times its own handler (monotonic).
- **Leaked API key:** stored as SHA-256, but there is no rotation or revocation endpoint yet.
- **Runaway cron:** a 5-field cron fires at most once a minute; missed ticks give one catch-up job.
