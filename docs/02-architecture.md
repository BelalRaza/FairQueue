# Architecture plan and trade-offs (working draft)

This is our design notebook, not the deliverable. The deliverable `ARCHITECTURE.md` and `DSA.md`
will be written from it. Each decision lists **what we chose**, **why**, **what we rejected**, and
**what it costs**. Items marked ⚠ must be checked against a real MongoDB before we rely on them
(see §12).

> **Revision 1 (review round 1).** Four gaps found in review are fixed below: lease expiry is
> enforced inside every worker write (§5.3, §5.4); claim and fairness charge commit in one
> transaction (§5.6); the parent recheck after inserting a child is made durable (§5.8); replay
> delivers any pending failure outcome first (§5.7). See `03-decision-log.md` #1–#3b.

> **Revision 2 (review round 2).** The handler starts only after the commit is confirmed and the
> lease is re-checked (§5.6). Marking propagation complete and replaying are both keyed to the
> run's (fence, status) (§5.7, §5.8). A cascade-canceled child gets its repair marker in the same
> write (§5.8). See `03-decision-log.md` #4–#6.

---

## 1. The idea everything rests on

> **Every guarantee is a single-document conditional update. The filter carries the rule.**

| Guarantee | The filter that enforces it |
|---|---|
| Only one worker claims a job | `status: "pending", run_at ≤ now` (the first update wins, later ones match nothing) |
| A zombie cannot write | `_id, fence: <my token>, status: "running", lease_until > $$NOW` |
| A child unblocks exactly once | the same atomic update removes the last parent and changes `blocked → pending` |
| Replay happens once | `status: "dead"` |
| One job per idempotency key / cron tick | a unique index |

MongoDB makes each single-document write atomic. If we keep every invariant inside one
document's update, we don't need locks, leader election or a coordinator. Workers stay
independent and only share the database.

---

## 2. System shape

```
                         ┌──────────────────────────────┐
  Client ──X-API-Key──►  │  API (FastAPI, :8000)        │
  (tenant)   HTTP        │  auth · validate · dedupe    │
                         └──────────────┬───────────────┘
                                        │ insert / read / cancel / replay
                                        ▼
                ┌─────────────────────────────────────────────┐
                │      MongoDB 7 (single-node replica set)    │
                │  tenants · jobs · schedules · scheduler_state│
                └───────▲──────────────▲──────────────▲───────┘
                        │              │              │
                  ┌─────┴─────┐  ┌─────┴─────┐  ┌─────┴─────┐
                  │ worker-1  │  │ worker-2  │  │ worker-3  │   (same image, 3 replicas)
                  └───────────┘  └───────────┘  └───────────┘

Inside every worker process (asyncio, runs ONE job at a time):
  ├─ main loop       claim → run handler → fenced finish → propagate to children
  ├─ heartbeat task  every HEARTBEAT_S while a job runs (fenced lease renewal)
  ├─ maintenance     every MAINT_S: expire dead leases · re-run unfinished propagation
  └─ cron task       every CRON_S: create due tick jobs · advance schedules
```

**Process model decision:** cron and maintenance run inside **every** worker. They do not run
in a dedicated scheduler container.
- *Why:* the brief forbids a separate cleanup job and requires recovery to work with only one
  worker alive. Running the loops in all 3 workers means any single survivor keeps the system
  working. It also exercises the "exactly one job per tick with 3 workers" guarantee for real.
- *Rejected:* a single scheduler/reaper container. It is a single point of failure, and the
  brief's wording rules it out.
- *Cost:* 3 processes poll the same queries, so the DB sees 3× the maintenance reads. These
  are cheap indexed queries, so the cost is negligible.

**One job per worker process** (no in-process concurrency).
- *Why:* SIGTERM handling, heartbeats and timeouts stay simple and easy to verify. To get
  more throughput, run more containers.
- *Cost:* lower throughput per container. That is acceptable for this task.

---

## 3. Stack decisions

| Decision | Why | Rejected | Cost |
|---|---|---|---|
| **PyMongo's native async API** (`AsyncMongoClient`) in API, workers and tests | FastAPI is async. A worker must run handler + heartbeat + cron + maintenance at once, and asyncio tasks do that without threads. Tests can fire 50 concurrent claims with `asyncio.gather`, which become 50 real concurrent server-side ops over the connection pool. One data-access layer is shared by API, worker and tests. | **Motor**: deprecated in favour of PyMongo async. **Sync PyMongo in workers**: we'd have two copies of every queue function (sync + async), so twice the surface for bugs. | A blocking or CPU-heavy handler freezes the event loop and stops the heartbeat. Mitigation: run sync handlers via `asyncio.to_thread`. **Safety still holds through fencing**; only liveness suffers. |
| **MongoDB 7 as a single-node replica set** | (1) Multi-document transactions for all-or-nothing workflows and for the claim + fairness charge (§5.6). (2) **Retryable writes**: if a claim succeeds but the reply is lost, the driver retries with the same session txn number and the server returns the original result instead of claiming twice. Both features require a replica set. | Standalone mongod: no transactions, no retryable writes. | The replica set must initialize itself in compose (healthcheck trick, §10). Clients must reach the host named in the replica-set config, so tests run inside the compose network. |
| **Index-ordered claim (no in-memory heap)** | A compound index already gives "priority desc, oldest first" per tenant. It is shared by construction, survives restarts and needs no invalidation. The claim must be an atomic DB op anyway, so a heap would add a cache layer without removing the DB round trip. | **Per-worker heap**: 3 workers mean 3 divergent heaps that need refilling and invalidation, and still need an atomic DB claim to settle races. | Every job write also updates the index: O(log N) per index. |
| **Python 3.12-slim**, FastAPI, Pydantic v2, pydantic-settings | Required stack; slim image; settings come from env with typed validation. | — | — |
| **Cron parser:** `croniter` (fallback `cronsim`) ⚠ check its maintenance status at install time | The brief allows a parser library. | Writing our own cron parser wastes the 3 hours. | — |

---

## 4. Data model

### `tenants`
```
_id, name (unique), api_key_hash (unique, SHA-256 of key), weight (int ≥ 1)
# no fairness fields here: they live in scheduler_state (below)
```
**Why SHA-256 and not bcrypt:** bcrypt is slow on purpose, which is right for low-entropy
passwords. API keys are 32+ random bytes, so a fast hash is the standard choice and keeps the
cost off every request. It also lets us look up the tenant by hash with a unique index in
O(log T). Bcrypt is salted per key, so it can't be indexed and we'd need a scan.

### `scheduler_state` (single document)
```
_id: "fairness"
vclock (float)                # global virtual time = start tag of the most recently served unit
vtime: {<tenant_id>: float}   # every tenant's virtual finish time
# EVERY successful claim writes this doc inside the claim transaction, so concurrent
# scheduling decisions conflict and retry, i.e. they are serialized (§5.6).
```

### `jobs`
```
_id (ObjectId), tenant_id, type, payload (≤ 64 KB), priority (0–9),
status: blocked | pending | running | succeeded | dead | canceled
run_at          # DB time; never claimed before this
attempts, max_attempts (1–10, default 3), timeout_seconds (default 300)
fence           # fencing token; +1 on every claim, never decreases
lease_until, worker_id, cancel_requested (bool)
result, last_error, errors[≤10]: {at, worker_id, attempt, message}
parents[]       # immutable: all parent ids (for GET + child lookup)
waiting_on[]    # parents not yet resolved; job unblocks when this becomes empty
on_parent_failure: cancel | hold | continue
canceled_by     # parent id that caused a cascade cancel
propagated      # false = terminal-state side effects (children) not yet done (outbox flag)
needs_reconcile # true = parents not yet rechecked after this job was inserted (durable marker, §5.8)
idempotency_key, request_fingerprint
schedule_id, schedule_tick     # set on cron-created jobs
created_at, updated_at, started_at, finished_at   (all DB time)
```

### `schedules`
```
_id, tenant_id, cron (5-field UTC), template {type, payload, priority, max_attempts, timeout_seconds},
enabled, next_run_at (DB time), created_at
```

### Indexes (each one serves a specific query)

| # | Collection | Index | Serves |
|---|---|---|---|
| 1 | jobs | `{tenant_id:1, priority:-1, run_at:1, _id:1}` **partial `{status:"pending"}`** | **The claim.** Ordered as Equality → Sort → Range. It holds only *waiting* jobs, so millions of finished jobs never slow the claim. |
| 2 | jobs | `{lease_until:1}` partial `{status:"running"}` | Maintenance: find expired leases. Tiny, because it holds running jobs only. |
| 3 | jobs | `{parents:1}` (multikey) | Find a job's children without scanning. Used for unblocking, cascades and `GET /jobs/{id}`. |
| 4 | jobs | `{tenant_id:1, idempotency_key:1}` **unique**, partial (key is a string) | Exactly one job per Idempotency-Key, even with 20 concurrent requests. |
| 5 | jobs | `{schedule_id:1, schedule_tick:1}` **unique**, partial | Exactly one job per cron tick, even with 3 schedulers. |
| 6 | jobs | `{tenant_id:1, status:1, _id:-1}` | `GET /jobs?status=`, `GET /dlq`, `GET /stats` (group by status) |
| 7 | jobs | `{tenant_id:1, type:1, _id:-1}` | `GET /jobs?type=` |
| 8 | jobs | `{tenant_id:1, _id:-1}` | `GET /jobs` unfiltered, cursor pagination |
| 9 | jobs | `{finished_at:1}` partial `{propagated:false}` | Maintenance: repair propagation a crashed worker didn't finish |
| 9b | jobs | `{created_at:1}` partial `{needs_reconcile:true}` | Maintenance: finish parent rechecks the API didn't complete (§5.8) |
| 10 | tenants | `{api_key_hash:1}` unique | Auth |
| 11 | schedules | `{enabled:1, next_run_at:1}` | Cron: find due schedules |
| 12 | schedules | `{tenant_id:1, _id:-1}` | `GET /schedules` |

---

## 5. Core mechanisms

### 5.1 Time: one clock, the database's
- **Lease values** (`lease_until`, `started_at`, `updated_at`, `run_at` on retry) are computed
  **inside the update** with `$$NOW` in an aggregation-pipeline update, so the server's clock
  sets them.
- **Time filters** (`run_at ≤ now`, `lease_until < now`) use the server's time. ⚠ We'll pick
  between two options with `explain()`:
  - (a) `$expr: {$lte: ["$run_at", "$$NOW"]}`, if the planner still uses tight index bounds;
  - (b) a literal `now` read from the server just before (a `db_now()` helper that reads the
    `localTime` field of the `hello` command).

  If (b) is a few ms stale, it only makes us *more conservative*: we never claim early and never
  expire a lease early.

  **Result (Phase 1, `docs/explain-claim.json`):** on MongoDB 7.0.48 both give the same plan
  (IXSCAN `claim_pending`, no SORT, 1 key / 1 doc of 200,000). We keep **(b)** because its
  bounds are type-bracketed and don't rely on the optimizer rewriting `$expr`; it costs one
  `hello` round trip per claim attempt. Decision log #7.
- **Python wall clock** (`datetime.now()`, `time.time()`) is **never** used for lease, run-time
  or cron decisions. Workers use `time.monotonic()` for exactly one thing: "has this handler
  passed `timeout_seconds`".
- *Why this beats syncing clocks:* a worker that is 60 s fast or slow can't make a wrong
  decision, because it never makes a time decision at all. The clock-skew test monkeypatches
  the worker's wall clock by ±60 s and asserts that leases still follow DB time.

### 5.2 The claim (one atomic operation)
```python
job = await jobs.find_one_and_update(
    {"tenant_id": t, "status": "pending", "run_at": {"$lte": NOW}},
    [{"$set": {
        "status": "running",
        "fence": {"$add": ["$fence", 1]},          # new fencing token
        "attempts": {"$add": ["$attempts", 1]},    # every claim is an attempt
        "lease_until": {"$add": ["$$NOW", LEASE_MS]},
        "worker_id": WORKER_ID,
        "started_at": "$$NOW", "updated_at": "$$NOW",
    }}],
    sort=[("priority", -1), ("run_at", 1), ("_id", 1)],
    return_document=ReturnDocument.AFTER,
)
```
- **Why two workers can't both win:** MongoDB applies `findAndModify` to one document
  atomically. The second worker re-evaluates the filter, sees `status: "running"`, and moves on
  to the next matching document or gets `None`. No read-then-write gap exists.
- **Lost reply:** retryable writes return the original result on the driver's automatic retry.
  If that also fails, the job sits `running` with a lease nobody renews. The lease expires,
  maintenance retries it, and one attempt is used up.
- **Rejected:** `find()` then `update_one({_id})`. That is the read-then-update race the
  graders are hunting for.
- **Revision 1:** this op now runs inside the short fairness transaction (§5.6). The job claim
  itself is still ONE `findOneAndUpdate`; the transaction only adds the fairness charge.

### 5.3 Lease recovery without a cleanup service
The maintenance task in every worker runs, every `MAINT_S` (≈1 s):
```
find_one_and_update({status:"running", lease_until < now}, pipeline) — repeat until none:
  cancel_requested            → canceled   (propagated=false)
  attempts >= max_attempts    → dead       (+ error "lease expired")  — catches poison jobs
  otherwise                   → pending, run_at = now + backoff(attempts), lease cleared
```
- *Why move it back to `pending` instead of letting the claim grab `running` jobs with an
  expired lease directly:* the brief treats lease expiry as a failure, so it needs **backoff**,
  must reach the **DLQ** when attempts run out, and must respect **cancel requests**. A raw
  re-claim does none of those.
- *Why this isn't the forbidden "cleanup job":* it is part of every worker's own process, not
  a separate service, and it works with one worker alive.
- *Late heartbeat (revised; decision log #1):* a heartbeat that arrives after `lease_until`
  is **rejected**, even if maintenance hasn't reclaimed the job yet, because every fenced write
  also requires `lease_until > $$NOW` (§5.4). The lease ends exactly at `lease_until`, by DB
  time. The earlier draft wrongly let a late heartbeat revive an expired lease.

### 5.4 Fencing: every worker write uses the same guarded pattern
```
LIVE = {_id, fence: token, status:"running", $expr: {$gt: ["$lease_until", "$$NOW"]}}

heartbeat / complete / fail / release(job_id, token):
  1. update LIVE + {cancel_requested:false}  → the intended write
  2. if 0 matched: update LIVE + {cancel_requested:true}
                   → status canceled (result NOT saved)          → tell worker "canceled"
  3. if still 0 matched                                          → tell worker "lost lease"
  Worker on "canceled"/"lost lease": cancel the handler task, discard the result, log, move on.
```
- The token is checked **inside** each update's filter, never by a separate read. So is lease
  expiry (revision 1): the server evaluates `$$NOW` in the same atomic op, so a worker whose
  lease has run out can't write even in the gap before maintenance or another worker reacts.
- Only **claims** increase `fence`. Recovery, retry and replay change `status`, which already
  rejects stale writers, and the next claim raises the token. So it "keeps growing across
  retries and replays".
- *Readable two-step instead of one big `$cond` pipeline:* each step is atomic and fenced by
  itself, so the sequence is safe, and it is much easier to review.
- **Zombie walkthrough:** A claims (fence 1), A freezes, the lease expires, maintenance moves
  the job to pending, B claims (fence 2), B completes with `fence:2` ✓. A wakes and calls
  complete with `fence:1`: 0 matched, then 0 matched, so "lost lease". B's result stays.
- **Gap case (before anyone reclaims):** A claims, freezes past `lease_until`, and wakes
  **before** maintenance runs. Its heartbeat, complete and fail all fail the `$$NOW` check, so
  "lost lease". The job is untouched until maintenance retries it. Tested separately from the
  zombie case above.
- **Worker self-fence (extra; not what provides safety):** if no heartbeat has succeeded for a
  full lease by `time.monotonic()`, the worker cancels the handler itself, since it can no longer
  save anything. This cuts wasted work during a network cut.

### 5.5 Cancel
| Current status | API action | Response |
|---|---|---|
| pending / blocked | atomic → `canceled`, `propagated:false`, then propagate to children | 200 |
| running | atomic set `cancel_requested:true` | 202 |
| succeeded / dead / canceled | nothing | **409** |
| not found / other tenant | — | **404** |

The running job is finalized by its worker's next heartbeat or write (§5.4 step 2). If that
worker is dead, maintenance finalizes it when the lease expires (§5.3).

### 5.6 Fair scheduling: virtual time (start-time fair queueing / stride, unit cost)

**State (revised; decision log #2):** one `scheduler_state` doc holds `vclock` and every
tenant's `vtime`. The stride is `1 / weight`.

**Pick + claim + charge = one short transaction (own retry loop with jittered backoff):**
1. Read `scheduler_state`. Each tenant's *effective start* is `S = max(vtime[t], vclock)`.
2. Order tenants by `(S, tenant_id)`. For each one in order, run the atomic claim (§5.2)
   limited to that tenant. The first success wins. A tenant with no ready job costs one cheap
   indexed probe that writes nothing.
3. **Charge** in the same transaction, writing `scheduler_state` **last**:
   `vtime[t] = S + 1/weight`, `vclock = max(vclock, S)`.
4. Commit. Two concurrent claims both write `scheduler_state`, so one gets a write conflict,
   aborts (its job claim rolls back with it) and retries from a fresh snapshot. Decisions are
   **serialized**, so the system behaves exactly like sequential stride scheduling.
5. No ready job anywhere means nothing is written, so idle workers never cause conflicts.
6. **Start the handler only after the commit is confirmed and the lease is still valid**
   (revision 2). After the commit returns OK, the worker sends one fenced heartbeat (LIVE filter,
   DB clock). Only if that matches does the handler start. If the commit result is unknown, retry
   the commit; if it is still unknown, don't run the handler, and lease expiry recovers the job.

**Worked example, weights A=1, B=1, C=3 (strides 1, 1, ⅓):**

| claim | S_A | S_B | S_C | pick |
|---|---|---|---|---|
| 1 | 0 | 0 | 0 | A → 1 |
| 2 | 1 | 0 | 0 | B → 1 |
| 3 | 1 | 1 | 0 | C → .33 |
| 4 | 1 | 1 | .33 | C → .67 |
| 5 | 1 | 1 | .67 | C → 1 |
| 6 | 1 | 1 | 1 | A → 2 … the cycle repeats |

Every 5 claims: A 1, B 1, C 3, i.e. **20 / 20 / 60 %**.

- **Why the shares match the weights:** each claim moves a tenant forward by `1/w`, and we
  always serve whoever is furthest behind. So over any window all backlogged tenants advance
  equally in virtual time, which means claims ∝ w. The error is bounded by about one claim per
  tenant, far below ±5 points over 1,000 claims.
- **No banked credit:** an idle tenant's old low `vtime` is lifted to `vclock`, the start tag
  of what is being served now. It rejoins at the front line and competes evenly. It doesn't
  get thousands of catch-up claims.
- **Late small tenant:** Y arrives behind X's 100k backlog. Y's `S = vclock`, so it is picked
  within the next couple of claims.
- **Work-conserving:** if only X has ready jobs, the probes for the others return nothing and
  X gets every worker.
- **Fairness first, priority second:** priority is used only *inside* the chosen tenant's
  claim. It never affects which tenant is chosen.
- **Concurrency and crashes (revised):** the earlier draft charged in a separate write *after*
  the claim and claimed "no charge is ever lost". That was wrong: a crash between the two writes
  gives the tenant a free, uncounted turn, and the "(workers − 1) claims" bound was never
  proven. Now the claim and the charge commit together or not at all, and conflicting decisions
  retry, so there are no stale picks and no lost charges. Proof: the 1,000-claim test with 3
  concurrent claimers.
- **Risks this adds (§12 R6, R7):**
  - *Retry storm:* the 50-claimer test has 50 transactions fighting over one doc. Retry with
    jittered backoff, not a tight loop.
  - *Abandoned transaction:* a worker SIGKILLed mid-transaction may leave it open until
    `transactionLifetimeLimitSeconds` (default 60 s ⚠ verify), conflicting every claim in the
    meantime. Mitigation: write `scheduler_state` last, and lower the limit (e.g. 10 s) with
    mongod `--setParameter`.
  - *How graders read it:* ARCHITECTURE Q3 must say plainly that the job claim is still ONE
    `findOneAndUpdate`; the transaction only adds the fairness charge.
- **Rejected:**
  - *Deficit round-robin:* needs a shared round-robin pointer plus per-round deficit resets, a
    multi-field state machine that is hard to update atomically from 3 workers.
  - *Weighted random:* the brief rejects it; it can starve a tenant for a stretch.
  - *Precomputed SFQ tags per job:* tags are fixed at enqueue time, which breaks priority
    inside a tenant, and delayed/retried jobs would carry stale (banked) tags.
  - *Compare-and-set charge before the claim (no transaction):* also serializes picks, but a
    crash between charge and claim loses a turn the other way (charged, never served). Kept as
    the fallback if transaction contention is too high (§12 R7).
- **Cost per decision:** O(T) to read tenants + O(T log T) in-memory sort (T = tenants, small)
  + usually 1 probe of O(log P) (P = pending jobs of that tenant) + 1 state write, all inside
  one transaction.
  - *Could it beat O(T)?* Yes: track an "active" flag per tenant, lift `vtime` to `vclock` when
    a tenant activates, and pick the minimum through an index on `vtime` among active tenants,
    giving O(log T).
  - *Why we don't:* with T in the tens or hundreds, sorting in memory takes microseconds
    against millisecond DB round trips, and keeping the active flag correct under concurrent
    enqueue and claim adds races. We'd switch at around 100× the tenants.
- **What we give up by keeping this in the DB:**
  - Every claim is a transaction (extra round trips to start and commit) plus a write to one
    shared document.
  - That document **serializes all claims across the cluster**: throughput tops out near one
    claim per transaction round trip, and conflicts grow with worker count. Fine for 3 workers;
    the first thing to break at 100× workers.

  Fixes at scale: claim small batches per transaction, or shard the fairness state by tenant group.

### 5.7 Retries, backoff, DLQ, replay
- **Failure** = the handler raised, ran past `timeout_seconds`, or its lease expired.
- **Delay** before attempt N+1 = `min(cap, base · 2^(N−1)) · U(0.5, 1.0)` with base 2 s and
  cap 300 s, all from env. It is computed by a **pure Python function** (unit-testable with a
  seeded RNG) and applied server-side as `run_at = $$NOW + delay`. Jitter is randomness, not
  time, so computing it in Python is fine.
- **Fenced failure write:** if `attempts < max_attempts` and the error isn't a `PermanentError`,
  the job goes to `pending` with the new `run_at`. Otherwise it goes to `dead` with
  `propagated:false`. In both cases the error is appended with
  `errors = $slice([...errors, err], -10)`.
- **Replay (revised; decision log #3b):**
  1. If `propagated:false`, first run the job's pending propagation inline (idempotent). This
     delivers the failure outcome to the children (cancel / continue) before the job leaves
     `dead`.
  2. Then `find_one_and_update({_id, tenant_id, status:"dead", fence:F, propagated:true},
     {status:"pending", attempts:0, run_at:$$NOW, lease cleared})`, where F is the fence of the
     dead run whose outcome step 1 delivered (revision 2). If the job changed in between, this
     matches nothing and the API re-reads it before answering.

  Error history and `fence` are kept, and the next claim raises `fence`. A second replay finds
  `status:"pending"` and returns **409** without doing any work. Invariant: `propagated:false`
  only ever exists on a terminal job, so a job never has two outcomes waiting at once and one
  boolean flag is enough.

### 5.8 DAG: storage, unblocking, cascade
- **Storage:** `parents[]` (immutable) and `waiting_on[]` (unresolved parents). Children are
  found with `find({parents: P})` on index #3.
- **No cycles from `POST /jobs`:** a new job can only depend on jobs that **already exist**,
  and those can't depend on a job that doesn't exist yet. Cycles can only appear inside a
  workflow, so detection runs there.
- **Unblock exactly once.** When a parent resolves, this single update runs per child and is
  atomic per document:
  ```
  update_many({parents:P, status:"blocked", waiting_on:P}, [
    {$set: {waiting_on: {$setDifference: ["$waiting_on", [P]]}}},
    {$set: {status: {$cond: [{$eq: [{$size:"$waiting_on"}, 0]}, "pending", "$status"]}}}])
  ```
  Removing the parent and switching the status happen in **one** atomic step, so only the
  update that removes the *last* parent can make the switch. That gives exactly once. While
  any parent is unresolved the job stays blocked, so it never unblocks early. The
  `waiting_on: P` filter makes a repeat run a no-op, so it is idempotent. The child's own
  `run_at` still applies, because the claim checks it.
- **Parent dead/canceled:**
  - `continue` children: the same update as success.
  - `hold` children: nothing happens. The parent stays in `waiting_on`; if it is replayed and
    later succeeds, the normal unblock runs.
  - `cancel` children: **BFS** with a `seen` set. For each job j:
    `update_one({_id:j, status:"blocked"}, {status:"canceled", canceled_by: cause,
    propagated:false})`.
    - The repair marker is in the **same write** (revision 2), so j now owns the rest of its
      subtree's cascade. If we crash right after, maintenance continues from j.
    - The earlier draft lacked this. A crash mid-BFS left j canceled, and when the parent's
      propagation re-ran, it skipped j's children because j's cancel no longer matched.
    - We then propagate j (its children follow *their own* policy, cause = j) and mark j complete
      with its own (fence, status).
  - Diamond-safe: the `seen` set covers one traversal, and the conditional `status:"blocked"`
    filter turns a second concurrent cascade into a no-op.
  - The search stops because the graph is acyclic, each node is visited at most once, and
    only blocked jobs are touched.
  - Cost: O(V'+E') over the affected subgraph.
- **Crash safety (outbox flag; revision 2):** every terminal transition sets `propagated:false`
  in the *same* write, **including a cascade cancel of a child**.
  - Propagation is marked complete with
    `update_one({_id, fence:F, status:S, propagated:false}, {propagated:true})`, where (F, S) are
    the fence and terminal status of the run whose outcome was delivered.
  - This stops a slow, stale propagator from marking a *newer* run's outcome as delivered.
    Example: the job is replayed and fails again, then the old propagator finishes late.
  - Maintenance re-runs propagation for `propagated:false` jobs older than a grace period. All
    steps are idempotent.
  - *Rejected:* one transaction wrapping the parent write and all child updates. Cascades can
    be large and deep, and transactions that touch shared children would hit write conflicts
    and need retry loops. The outbox is simpler and crash-safe.
- **Insert-vs-finish race (revised; decision log #3a):** a parent can finish and complete its
  propagation *between* the moment we read it and the moment we insert its child, so the parent
  never sees the child.
  - The earlier "insert, then recheck" fix was not durable: if the API died after the insert but
    before the recheck, the child stayed blocked forever, and no repair loop looked at it.
  - Fix: insert the child with `needs_reconcile:true` **in the same insert**. The API then
    rechecks the parents (the same idempotent per-child step) and clears the flag.
  - If the API dies first, maintenance finds `needs_reconcile:true` older than a grace period
    (index #9b) and does the recheck.
  - Why this closes the gap: the recheck always runs at least once *after* the insert, and every
    parent's own propagation runs after that parent's terminal write. Whichever runs second sees
    the other.

### 5.9 Workflows (all-or-nothing)
1. Validate: ≤ 500 jobs, unique local keys, and a capped total body size (payloads × 500 could
   reach 32 MB).
2. Resolve each `depends_on` entry. A local key is tried first; otherwise it must be an
   existing job of the **same tenant**. Anything else gives 422.
3. **Iterative DFS with three colours** over the local graph, O(V+E). A back-edge to a grey
   node means a loop. The loop path comes straight from the grey stack, reported as
   `a -> b -> c -> a` (arrow = "depends on"). Iterative so 500-deep chains can't hit Python's
   recursion limit. *Rejected: Kahn's algorithm.* It finds *that* a cycle exists, but getting
   the path needs an extra walk.
4. Pre-assign ObjectIds, build all documents, and `insert_many` inside **one transaction**.
   Either everything commits or nothing does.
5. Jobs whose parents are outside the workflow are inserted with `needs_reconcile:true` inside
   the transaction, then rechecked after commit, as in §5.8.

### 5.10 Idempotency-Key
- Insert with `idempotency_key` plus a request fingerprint (SHA-256 of the canonical body).
  The unique index #4 decides the winner.
- On `DuplicateKeyError`, return the existing job (200). If the fingerprint differs, return
  **409**.
- 20 concurrent requests produce 1 insert that wins and 19 that hit the duplicate key, with no
  check-then-insert gap.
- This also covers "the API died after saving but before replying": the client retries with
  the same key and gets the same job.

### 5.11 Cron
On each `CRON_S` tick, in every worker:
```
for each schedule with enabled=true and next_run_at = T ≤ now:
  1. insert job from template with (schedule_id, schedule_tick=T)  → unique index #5; duplicates ignored
  2. update_one({_id, next_run_at: T}, {next_run_at: first tick AFTER db_now})  → CAS; losers no-op
```
- **Insert before advance:** if the process dies after picking the tick, nothing has been lost
  yet. The next loop, in any worker, inserts (deduplicated) and then advances.
  - *Rejected: advance-then-insert.* A crash between the two steps silently loses the tick.
- **Missed ticks:** after downtime, T is old. We create **one** job for T, then jump to the
  first tick after now, so there is at most one catch-up job.
- **Runaway cron:** 5-field cron fires at most once a minute per schedule. A per-tenant
  schedule cap bounds the rest.

### 5.12 Worker process
```
main loop:  claim (fair) → none? sleep U(IDLE_MIN, IDLE_MAX) → continue
            run handler as task; heartbeat task every HEARTBEAT_S (fenced)
            monotonic deadline = timeout_seconds → cancel handler → fenced fail("timeout")
            heartbeat says canceled / lost → cancel handler, discard result
            fenced complete / fail → propagate if terminal
SIGTERM:    stop claiming; wait ≤ SHUTDOWN_GRACE_S for the current job;
            still running → cancel handler → fenced release: pending, run_at=now, attempts−1, exit
DB errors:  catch PyMongoError at loop level → log + short backoff → continue (survive Mongo blips)
```
- Built-in handlers: `echo`, `sleep`, `fail`, `flaky(p)` (async), plus `PermanentError`.
- **Release refunds the attempt.** A clean shutdown isn't a failure, so it shouldn't push a
  job towards the DLQ.

### 5.13 API conventions
- **Auth dependency:** SHA-256 the key and look it up on index #10. No match gives 401.
- **Every** job, schedule or DLQ query filters on `tenant_id`, so another tenant's id gives
  404. An id that is not a valid ObjectId also gives 404, never 422, so the answer can't be
  told apart from a missing job.
- **Error envelope everywhere:** `{"error": {"code", "message", "details"}}`, with handlers for
  validation errors (422), HTTP errors and domain errors (409 and others).
- **Cursor pagination:** sorted by `_id` descending. The cursor is the base64 of the last
  `_id`. `limit` is 1–100. The response is `{items, next_cursor}`.
- **Payload size:** the 64 KB check is on serialized JSON and returns 422. A request-body size
  cap on `/workflows` returns 413.
- **Status codes:** create → 201 (an idempotent repeat → 200); cancel running → 202.
- `run_at` and `delay_seconds` together → 422. `delay_seconds` counts from DB time.

---

## 6. Docker topology
| Service | Notes |
|---|---|
| `mongo` | `mongo:7` with `--replSet rs0 --bind_ip_all`. The healthcheck **initiates** the replica set if needed: `try{rs.status().ok}catch(e){rs.initiate({_id:'rs0',members:[{_id:0,host:'mongo:27017'}]}).ok}`. Data lives in the named volume `mongo-data`. |
| `seed` | Same image. `python -m app.seed` upserts tenants by name, so running it twice creates no duplicates. Runs after mongo is healthy, then exits (no restart). |
| `api` | `uvicorn` on :8000. Its healthcheck hits `/health` with python (slim has no curl). Starts after mongo is healthy. |
| `worker` | `deploy.replicas: ${WORKER_COUNT:-3}`. The worker id is the container hostname plus pid. `stop_grace_period` is longer than `SHUTDOWN_GRACE_S`. The top-level `name: scheduler` fixes container names, so killing one is `docker kill -s SIGKILL scheduler-worker-2`. |
| `tests` | `profiles: [test]`, so `up` never starts it. Run it with `docker compose run --rm tests`. Uses DB `scheduler_test`, so the compose workers (watching `scheduler`) never steal test jobs. |

- **Clean-clone safety:** every variable uses `${VAR:-default}` and `.env` is optional
  (`env_file: {path: .env, required: false}`). A clean clone with no `.env` must still boot.
- One image is shared by api, worker, seed and tests: non-root user, `python:3.12-slim`, and a
  `.dockerignore` that excludes `.git`, `docs/`, `.env` and caches.
- Demo API keys are **non-secret fixtures**. They are documented in the README and set as
  defaults in `.env.example`. In production they would come from a secrets manager.

---

## 7. Test strategy
| Layer | How | Used for |
|---|---|---|
| Core functions against real Mongo | Call claim / heartbeat / complete / maintenance directly, with 1-second leases and fake "workers" as plain coroutines | Zombie, lease expiry, 50 concurrent claimers, fairness counts, unblock races, cascade |
| API in-process | `httpx.AsyncClient` + `ASGITransport` with the app wired to `scheduler_test` | Isolation, 401/404/409/422, idempotency ×20, pagination, replay |
| Real processes | Start `python -m app.worker` subprocesses, then **SIGKILL** one mid-job | Crash recovery with the correct attempt count; SIGTERM release |
| Pure functions | Seeded RNG | Backoff growth, jitter range, cap; cycle path output |

Rules:
- Use a `wait_for(condition, timeout)` helper and never a fixed sleep.
- Race tests are parametrized over `range(20)`.
- Test names state the requirement, e.g.
  `test_fencing__zombie_complete_rejected_and_new_result_kept`.

---

## 8. Failure halfway (feeds ARCHITECTURE question 9)
| Crash point | State left in DB | Recovery |
|---|---|---|
| Worker dies mid-job | `running`, lease no longer renewed | Maintenance in any worker: retry with backoff / `dead` / `canceled`. The next claim raises fence. |
| Claim reply lost on network | `running`, leased to a worker that doesn't know | Retryable write returns the original result; otherwise the lease-expiry path |
| Worker dies after success write, before children updated | parent `succeeded`, `propagated:false` | Maintenance re-runs the idempotent propagation |
| API dies after inserting a child, before rechecking its parents | child `blocked`, `needs_reconcile:true` | Maintenance runs the recheck |
| Process dies mid-cascade, right after canceling child j | j `canceled`, `propagated:false` | Maintenance propagates j, so the cascade continues from j |
| An old propagator finishes late, after the job was replayed and failed again | new run has `propagated:false` with a newer fence | The late "mark complete" filters on the old fence and matches nothing; the new outcome is still delivered |
| Worker SIGKILLed inside the claim transaction | transaction still open, holding `scheduler_state` | Server aborts it at `transactionLifetimeLimitSeconds` (lowered); other claims conflict and retry until then |
| A dead job is replayed before its failure reached its children | cannot happen: replay delivers the pending propagation first | — |
| API dies after saving a job, before replying | job exists | Client retries with the same Idempotency-Key and gets the same job. *Without a key a duplicate is possible; documented.* |
| Workflow half-created | nothing (transaction aborted) | Client retries |
| Cron dies after choosing a tick, before creating the job | `next_run_at` still T | Next loop: insert (deduplicated), then advance |
| Cron dies after insert, before advance | job for T exists, `next_run_at` still T | Next loop: insert hits the duplicate (ignored), then advance |
| Mongo blips | — | Driver retries once; loops catch errors and back off; compose `restart` |

---

## 9. Big-O summary (feeds DSA.md)
N = all jobs, P = pending jobs of the chosen tenant, R = running jobs, T = tenants, k = number of job indexes

| Operation | Cost |
|---|---|
| Add a job | O(k · log N) |
| Claim the next job | O(T log T) in memory + usually 1 × O(log P) probe (worst case T probes) + 1 state write, in one transaction |
| Reclaim an expired lease | O(log R) per expired job (partial index #2) |
| Unblock children | O(c · log N), c = children |
| Cascade | O(V' + E') over the affected subgraph, each step an O(log N) index lookup |
| Workflow cycle check | O(V + E), V ≤ 500 |

---

## 10. Assumptions (copy into README "Assumptions")
1. "Waited longest" means the earliest `run_at` (the time it became ready). Ties are broken by
   `_id`.
2. Lease expiry counts as a failed attempt: it is retried with backoff and goes to the DLQ when
   attempts run out, with the error "lease expired".
3. Releasing a job on SIGTERM refunds the attempt.
4. A job canceled by cascade counts as a *canceled parent* for its own children, and each child
   applies its **own** `on_parent_failure`. With the default policy everywhere, the whole
   subtree is canceled, as the brief says.
5. Cascades only touch `blocked` jobs. Running or finished jobs are never canceled by cascade.
6. Replay doesn't revive children that were cascade-canceled. `hold` children resume on their
   own.
7. A second replay returns 409 because the job is no longer dead, and it creates no work.
8. Idempotency keys never expire. The same key with a different body returns 409.
9. The cron catch-up job is created for the *oldest* missed tick, then the schedule jumps to the
   next future tick.
10. `continue` treats the failed parent as resolved, but the child still waits for its other
    parents.
11. Fairness counts every claim, including retries, as one unit.
12. In the cycle message, "->" means "depends on".
13. An id that isn't a valid ObjectId returns 404.
14. Demo API keys are fixtures and not secrets.
15. A running job whose cancel was requested while its worker is dead becomes `canceled` when
    its lease expires.
16. A worker write that arrives after `lease_until` (DB time) is rejected even if nobody has
    reclaimed the job yet. The run's result is discarded and the job is retried.
17. Replay first finishes any pending propagation of the failure, so children always see the
    failure before the parent is retried.
18. Priority defaults to 5 when omitted. `max_attempts` defaults to 3 and `timeout_seconds` to 300
    (both from env), with ranges 1–10 and 1–86,400.
19. `payload` must be a JSON object (not a list or scalar), at most 64 KB as compact JSON. Keys
    may not start with `$` or contain `.`, because MongoDB would misread them. Otherwise → 422.
20. An unknown job `type` is rejected at submit time with 422, not accepted and sent to the DLQ
    later.
21. A `run_at` without a timezone is read as UTC. A `run_at` in the past means "ready now".
    Sending both `run_at` and `delay_seconds` → 422. With neither, the job is ready at insert time
    (DB clock).
22. When MongoDB is unreachable, every endpoint answers 503 `db_unavailable` with
    `Retry-After: 2` (not 500). Whether the job was created is only certain when
    `details.reason` is `ServerSelectionTimeoutError`.
23. A SIGTERM release refunds the attempt but not the tenant's fairness charge: the claim did use
    a turn.
24. Cancel answers 200 with the canceled job (pending/blocked) or 202 with the job and
    `cancel_requested: true` (running). A canceled job is not a dead job: it is not in the DLQ and
    cannot be replayed.
25. Replay clears `cancel_requested` and `finished_at`, sets `run_at` to now (DB clock), and keeps
    `errors`, `last_error` and `fence`. If the dead run's outcome is still waiting to reach its
    children and can't be delivered yet, replay answers 409 and changes nothing.
26. `GET /dlq` lists newest first (`_id` descending), `limit` 1–200 (default 50), and returns
    `next_cursor` (pass it back as `?cursor=`).

---

## 11. Code layout
```
app/
  config.py            # pydantic-settings: every tunable from env
  db.py                # client, ensure_indexes(), db_now()
  models.py            # Pydantic request/response models
  errors.py            # error envelope + exception handlers
  auth.py              # X-API-Key → tenant dependency
  api/                 # jobs.py workflows.py schedules.py dlq.py stats.py health.py
  core/                # ALL queue logic; shared by API, worker and tests
    claim.py           #   fair pick + atomic claim
    fencing.py         #   heartbeat / complete / fail / release (guarded writes)
    maintenance.py     #   lease recovery + propagation repair
    fairness.py        #   virtual-time pick + charge
    retry.py           #   backoff (pure)
    dag.py             #   cycle detection (pure) + unblock / cascade propagation
    cron.py            #   tick creation + advance
  worker/  main.py (loops, signals) · handlers.py (echo/sleep/fail/flaky, PermanentError)
  seed.py
tests/   (one file per requirement area in brief §8)
ARCHITECTURE.md · DSA.md · README.md · docker-compose.yml · Dockerfile · .env.example · Makefile
```

---

## 12. Risks to check first (≈15 min, before building on them)
| # | Check | If it fails |
|---|---|---|
| R1 | The replica set initializes itself through the healthcheck on a fresh volume **and** after a restart | Switch to a one-shot `mongo-init` service |
| R2 | `explain()` on the claim: IXSCAN on index #1, **no SORT stage**, no COLLSCAN; compare `$$NOW`-in-`$expr` against a literal DB time | Use the literal `db_now()` (option b). ✅ Phase 1: both options use the index; kept (b), decision log #7 |
| R3 | PyMongo async `find_one_and_update` accepts pipeline update + sort | Use the `find_and_modify` command directly |
| R4 | A clean clone boots with no `.env` (optional env_file + defaults) | Drop `env_file` and rely only on `${VAR:-default}` |
| R5 | Maintenance status of `croniter` | Use `cronsim` |
| R6 | Kill a worker **after it writes `scheduler_state` but before it commits** (test-only pause hook). Confirm the job claim AND the fairness write both rolled back. Measure how long until another worker can claim. Can `transactionLifetimeLimitSeconds` be lowered at startup? | Keep the state write last; accept a stall bounded by the limit and document the measured number |
| R7 | 50 concurrent claimers: no duplicate claims, no missing jobs; record total time and conflict count with jittered retry | Batch claims, or fall back to a compare-and-set charge before the claim |
| R9 | 1,000-claim fairness test with 3 concurrent claimers and weights 1:1:3: each share within ±5 points | Inspect the transaction retry path for lost or double charges |
| R8 | `$expr` + `$$NOW` alongside `_id`/`fence` equality works in `update_one` / `find_one_and_update` filters | Read `db_now()` first and pass it as a literal (still DB time) |
