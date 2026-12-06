# FairQueue: a distributed, multi-tenant job scheduler (FastAPI + MongoDB)

FairQueue runs background jobs for several tenants on a pool of independent worker processes.
**MongoDB is the only shared state.** There is no Redis, no message broker, no queue library, and no
leader. Workers never talk to each other.

| Guarantee | How | Proof (a test against real MongoDB) |
|---|---|---|
| Two workers never hold the same job | one atomic `find_one_and_update` inside a short transaction | 50 concurrent claimers × 20 rounds: no duplicate, no missing job |
| A crashed worker's job is finished by another worker | leases timed by the **database clock**; every worker recovers expired ones | a real worker process is `SIGKILL`ed mid-job |
| A frozen ("zombie") worker can't overwrite a result | a **fencing token** checked inside every worker write | the zombie's heartbeat, complete and fail are all rejected |
| Tenants share workers by weight (1 : 1 : 3) | virtual-time fair queueing; its state is one document, changed only in the claim transaction | 1,000 claims → **20.0 / 20.0 / 60.0 %** |
| Failures retry with backoff, then land in a replayable DLQ | exponential backoff with jitter; the last 10 errors are kept | retry, timeout, DLQ and double-replay tests |
| Workflow children run only after all their parents succeed | an atomic unblock per child, plus a cascade cancel that repairs itself after a crash | two parents finishing at the same moment × 20 rounds |
| One job per cron tick, even with 3 workers | a unique index on (schedule, tick), then compare-and-set | 3 racing schedulers × 20 ticks |

**86 tests, all run inside Docker against MongoDB 7.0.** Design details: [ARCHITECTURE.md](ARCHITECTURE.md).
Algorithms and `explain()` output: [DSA.md](DSA.md). What the AI got wrong and how it was caught:
[docs/03-decision-log.md](docs/03-decision-log.md).

---

## Contents
1. [For the evaluator: run it in 3 commands](#1-for-the-evaluator-run-it-in-3-commands)
2. [Guided demo: every feature, copy-paste](#2-guided-demo-every-feature-copy-paste)
3. [Architecture](#3-architecture)
4. [The flow of a job, step by step](#4-the-flow-of-a-job-step-by-step)
5. [How each guarantee is implemented](#5-how-each-guarantee-is-implemented)
6. [API reference](#6-api-reference)
7. [Configuration](#7-configuration)
8. [Tests: what proves what](#8-tests-what-proves-what)
9. [Assumptions](#9-assumptions)
10. [Known limitations](#10-known-limitations)
11. [Decision notes: what the AI got wrong](#11-decision-notes-what-the-ai-got-wrong)
12. [Repository layout](#12-repository-layout)

---

## 1. For the evaluator: run it in 3 commands

**Requirements:** Docker with Compose v2 (check with `docker compose version`), port 8000 free, and
`curl`. The demo commands use `python3` only to pull ids out of JSON. **No `.env` file is needed**,
because every setting has a default.

**1. Start everything.** This starts MongoDB (a single-node replica set that initializes itself), a
one-shot seed, the API, and 3 workers:

```bash
docker compose up --build -d
```

**2. Check that it is healthy.** The first start takes about 20 s while MongoDB initializes.

```bash
curl -s localhost:8000/health
```

Expected: `{"status":"ok","api":"up","db":"up"}`. Interactive API docs: <http://localhost:8000/docs>.

**3. Run the whole test suite.** The tests run inside Docker against a separate `scheduler_test`
database, so the demo data is untouched. This takes about 2 minutes.

```bash
docker compose run --rm --build tests
```

Expected last line: `86 passed`. To also see the measurements the tests print (`[R9]` fairness shares,
`[R7]` contention, `[R6]` stall, `[crash]` reclaim time), add `-s`:
`docker compose run --rm tests pytest -s`.

### Demo tenants and API keys

Every request needs an `X-API-Key` header. The seed creates three tenants with different fairness
weights:

| Tenant | Weight | `X-API-Key` |
|---|---|---|
| alpha | 1 | `dk_alpha_7f3a9c2e51b84d60` |
| beta | 1 | `dk_beta_2c81e4f90a6d3b17` |
| gamma | 3 | `dk_gamma_94b0d6a3e7c25f18` |

These are **demo fixtures, not secrets**. MongoDB stores them only as SHA-256 hashes.

### Other useful commands

| What | Command |
|---|---|
| See the containers | `docker compose ps` |
| Follow API and worker logs | `docker compose logs -f api worker` |
| Kill one worker (crash demo) | `docker kill -s SIGKILL scheduler-worker-2` ([demo 2.3](#23-kill-the-worker-that-is-running-a-job) shows how to kill the one running *your* job) |
| Bring a killed worker back | `docker compose up -d` |
| Run one test file | `docker compose run --rm tests pytest tests/test_phase3_fairness.py` |
| Stop | `docker compose down` |
| Stop and wipe all data | `docker compose down -v` |
| The same with make | `make up`, `make test`, `make logs`, `make kill-worker`, `make reset` |

---

## 2. Guided demo: every feature, copy-paste

Set the keys and a small helper once in your shell:

```bash
A=dk_alpha_7f3a9c2e51b84d60; B=dk_beta_2c81e4f90a6d3b17; G=dk_gamma_94b0d6a3e7c25f18
jid() { python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])'; }
show() { curl -s localhost:8000/jobs/$1 -H "X-API-Key: ${2:-$A}" | python3 -c 'import sys,json; d=json.load(sys.stdin); print({k: d.get(k) for k in ("status","attempts","fencing_token","worker_id","result","last_error","canceled_by")})'; }
```

<!-- IMAGE: docs/images/demo-normal-run.png (terminal: submit, then show -> succeeded) -->

### 2.1 Normal run: submit a job and read its result

```bash
J=$(curl -s -X POST localhost:8000/jobs -H "X-API-Key: $A" -H 'Content-Type: application/json' \
      -d '{"type":"echo","payload":{"hello":"world"}}' | jid); echo $J
sleep 2; show $J
```

You should see `status: succeeded`, `result: {'hello': 'world'}`, `attempts: 1`, `fencing_token: 1`,
and the `worker_id` that ran the job.

Built-in job types:
- `echo` returns its payload.
- `sleep` waits for `{"seconds": n}`.
- `fail` always fails; `{"permanent": true}` skips the retries.
- `flaky` fails with probability `{"failure_rate": 0.5}`.

### 2.2 Tenant isolation and errors

```bash
curl -s localhost:8000/jobs/$J -H "X-API-Key: $B"; echo     # another tenant: 404, same as a missing job
curl -s localhost:8000/jobs/$J; echo                          # no key: 401
curl -s -X POST localhost:8000/jobs -H "X-API-Key: $A" -H 'Content-Type: application/json' \
     -d '{"type":"echo","priority":10}'; echo                 # bad input: 422 with per-field details
```

Every error has the same shape: `{"error": {"code", "message", "details"}}`.

<!-- IMAGE: docs/images/demo-killed-worker.png (docker kill, then the job finished by another worker with attempts 2) -->

### 2.3 Kill the worker that is running a job

Start a 20-second job, find the worker that holds it, and `SIGKILL` exactly that container:

```bash
J=$(curl -s -X POST localhost:8000/jobs -H "X-API-Key: $A" -H 'Content-Type: application/json' \
      -d '{"type":"sleep","payload":{"seconds":20}}' | jid)
sleep 2; W=$(curl -s localhost:8000/jobs/$J -H "X-API-Key: $A" | python3 -c 'import sys,json; print(json.load(sys.stdin)["worker_id"])')
echo "held by $W"; docker kill -s SIGKILL "${W%-*}"     # worker_id is <container hostname>-<suffix>
```

With the default 30 s lease, another worker reclaims the job about 30–32 s later and runs it to the end
(20 s more). Check after about a minute:

```bash
show $J
```

The final state is `succeeded` with `attempts: 2`, `fencing_token: 2`, and a different `worker_id`.
`GET /jobs/$J` also lists the error `lease expired (held by <dead worker>)`. Bring the worker back with
`docker compose up -d`.

**Graceful variant:** `docker stop "${W%-*}"` sends SIGTERM instead. The worker stops claiming, gives
the running job up to 25 s to finish, and otherwise hands it back with the attempt refunded.

### 2.4 A zombie worker can't overwrite the result

A frozen worker can't be produced reliably by hand, so this demo is a test:

```bash
docker compose run --rm tests pytest -v tests/test_phase2_leases_and_failures.py -k "zombie or expired_worker_write"
```

What the test does:
1. Worker A claims a job (token 1), then freezes until its lease expires.
2. The job is retried, and worker B claims it (token 2).
3. A's heartbeat, complete and fail are all rejected, both while B is running and after B finishes.

B's result stays. A second test covers the gap after A's lease expired but before anyone reclaimed the
job: A's writes are rejected there too.

<!-- IMAGE: docs/images/demo-fair-sharing.png (stats after the burst: gamma about 3x alpha and beta) -->

### 2.5 Fair sharing between tenants (weights 1 : 1 : 3)

Give every tenant the same backlog of half-second jobs, wait 5 seconds, then compare how many jobs each
tenant finished in that time:

```bash
done_() { curl -s localhost:8000/stats -H "X-API-Key: $1" | python3 -c 'import sys,json; print(json.load(sys.stdin)["counts"]["succeeded"])'; }
a0=$(done_ $A); b0=$(done_ $B); g0=$(done_ $G)
for i in $(seq 1 60); do for k in $A $B $G; do
  curl -s -o /dev/null -X POST localhost:8000/jobs -H "X-API-Key: $k" -H 'Content-Type: application/json' \
       -d '{"type":"sleep","payload":{"seconds":0.5}}'; done; done
sleep 5
echo "alpha +$(( $(done_ $A) - a0 ))  beta +$(( $(done_ $B) - b0 ))  gamma +$(( $(done_ $G) - g0 ))"
```

While all three have a backlog, gamma completes about 3 times as many jobs as alpha or beta, even
though every tenant submitted the same amount. Three runs on a laptop gave `+9 +7 +25`, `+9 +9 +25` and
`+7 +7 +25`. The submits are interleaved on purpose: if alpha's 60 jobs were all sent first, alpha would
have the workers to itself until gamma's jobs arrived. Here is the exact 1,000-claim measurement:

```bash
docker compose run --rm tests pytest -s tests/test_phase3_fairness.py -k weights
```

<!-- IMAGE: docs/images/demo-dlq-replay.png (fail -> dead with 3 errors -> replay 200 -> second replay 409) -->

### 2.6 Retry, dead-letter queue, replay

```bash
J=$(curl -s -X POST localhost:8000/jobs -H "X-API-Key: $A" -H 'Content-Type: application/json' \
      -d '{"type":"fail","max_attempts":3}' | jid)
sleep 8; show $J            # dead after 3 attempts (backoff about 1-2 s, then 2-4 s)
curl -s "localhost:8000/dlq?limit=1" -H "X-API-Key: $A" | python3 -m json.tool | grep -A4 '"errors"'
curl -s -o /dev/null -w "replay: %{http_code}\n" -X POST localhost:8000/dlq/$J/replay -H "X-API-Key: $A"   # 200
curl -s -o /dev/null -w "replay: %{http_code}\n" -X POST localhost:8000/dlq/$J/replay -H "X-API-Key: $A"   # 409
```

The DLQ entry keeps the last 10 errors (`at`, `worker_id`, `attempt`, `message`). A replay puts the job
back to `pending` with its attempts reset. The fencing token keeps growing and is never reset. A second
replay returns 409 and creates no extra work.

### 2.7 Cancel

```bash
J=$(curl -s -X POST localhost:8000/jobs -H "X-API-Key: $A" -H 'Content-Type: application/json' \
      -d '{"type":"sleep","payload":{"seconds":30}}' | jid); sleep 2
curl -s -o /dev/null -w "cancel: %{http_code}\n" -X POST localhost:8000/jobs/$J/cancel -H "X-API-Key: $A"  # 202 (running)
sleep 11; show $J                                                                                             # canceled
curl -s -o /dev/null -w "cancel: %{http_code}\n" -X POST localhost:8000/jobs/$J/cancel -H "X-API-Key: $A"  # 409
```

- A pending job is canceled at once (200).
- A running job is stopped by its worker at the next heartbeat, at most 10 s later (202).
- A finished job returns 409.

<!-- IMAGE: docs/images/demo-workflow.png (extract dead -> load canceled_by extract, audit succeeded) -->

### 2.8 Workflow with a failed parent

`extract` fails permanently. `load` uses the default policy (`cancel`); `audit` uses `continue`.

```bash
WF=$(curl -s -X POST localhost:8000/workflows -H "X-API-Key: $A" -H 'Content-Type: application/json' -d '{"jobs":[
  {"key":"extract","type":"fail","payload":{"permanent":true}},
  {"key":"load","type":"echo","depends_on":["extract"]},
  {"key":"audit","type":"echo","payload":{"ran":"anyway"},"depends_on":["extract"],"on_parent_failure":"continue"}]}')
sleep 3
for k in extract load audit; do echo -n "$k: "; show $(echo "$WF" | python3 -c "import sys,json; print(json.load(sys.stdin)['jobs']['$k']['id'])"); done
```

You should see `extract` as `dead`, `load` as `canceled` with `canceled_by` set to extract's id, and
`audit` as `succeeded`. A workflow with a loop is rejected, and the error shows the loop's path:

```bash
curl -s -X POST localhost:8000/workflows -H "X-API-Key: $A" -H 'Content-Type: application/json' \
     -d '{"jobs":[{"key":"a","type":"echo","depends_on":["b"]},{"key":"b","type":"echo","depends_on":["a"]}]}'; echo
```

A single job can depend on existing jobs too: `POST /jobs` with `"depends_on": ["<job id>", ...]`.

### 2.9 Duplicate-safe submit (Idempotency-Key)

```bash
for body in '{"type":"echo","payload":{"n":42}}' '{"type":"echo","payload":{"n":42}}' '{"type":"echo","payload":{"n":43}}'; do
  curl -s -o /dev/null -w "%{http_code}\n" -X POST localhost:8000/jobs -H "X-API-Key: $A" \
       -H 'Idempotency-Key: order-42' -H 'Content-Type: application/json' -d "$body"; done
```

This prints `201` (created), `200` (the same job returned again), and `409` (the same key with a
different body). Run it a second time and the first line is `200` too.

### 2.10 Cron schedule

```bash
S=$(curl -s -X POST localhost:8000/schedules -H "X-API-Key: $A" -H 'Content-Type: application/json' \
     -d '{"name":"every-minute","cron":"* * * * *","job":{"type":"echo","payload":{"from":"cron"}}}' | jid)
sleep 70
curl -s "localhost:8000/jobs?limit=50" -H "X-API-Key: $A" | python3 -c 'import sys,json; print("cron jobs:", sum(j["payload"]=={"from":"cron"} for j in json.load(sys.stdin)["items"]))'
curl -s -o /dev/null -w "delete: %{http_code}\n" -X DELETE localhost:8000/schedules/$S -H "X-API-Key: $A"   # 204
```

The schedule creates exactly one job per minute boundary, even though all 3 workers run the cron loop.
In 70 s, one or two boundaries pass, so the count is 1 or 2 and never 3 or more (a test run printed
`cron jobs: 2`). Pause a schedule with `PATCH /schedules/{id}` and `{"enabled": false}`.
The "one job per tick under a race" and "one catch-up after downtime" cases are proven by
`tests/test_phase5_cron.py`.

---

## 3. Architecture

![System architecture: tenant client, FastAPI, shared worker pool and tenant seed, all coordinating through MongoDB](docs/diagrams/01-system-architecture.png)

<details>
<summary>The same diagram as text (Mermaid)</summary>

```mermaid
flowchart LR
    C["Client<br/>(X-API-Key)"] -->|HTTP| API["API: FastAPI on :8000<br/>auth, validate, insert, read"]
    API -->|"insert / read / cancel / replay"| DB[("MongoDB 7<br/>single-node replica set<br/>tenants, jobs, schedules,<br/>scheduler_state")]
    subgraph Workers["3 worker containers: same image, no knowledge of each other"]
      W1[worker-1]
      W2[worker-2]
      W3[worker-3]
    end
    W1 <-->|"claim, heartbeat, finish"| DB
    W2 <--> DB
    W3 <--> DB
    S["seed (runs once)"] --> DB
```

</details>

**The whole design rests on one idea: every guarantee is a single-document conditional update, and
the update's filter carries the rule.** MongoDB makes a write to one document atomic. If each rule
lives inside one update's filter, no locks, no leader election and no coordinator are needed.

| Guarantee | The filter that enforces it |
|---|---|
| Only one worker claims a job | `{tenant_id, status: "pending", run_at <= now}` plus a sort: the first update wins, and every other update matches nothing |
| A worker that lost its lease can't write | `{_id, fence: <my token>, status: "running", lease_until > $$NOW}` |
| An expired lease is recovered exactly once | `{_id, fence: F, status: "running", lease_until <= $$NOW}`, the exact complement of the line above |
| A child is unblocked exactly once | one update removes the parent from `waiting_on` and switches `blocked → pending` when the list becomes empty |
| A job is replayed once | `{status: "dead", fence: F, propagated: true}` |
| One job per idempotency key or cron tick | a unique index |

### Inside each worker process

```mermaid
flowchart TB
    subgraph Worker["worker process: asyncio, one job at a time"]
      L["job loop<br/>claim → run → fenced finish → deliver the outcome to children"]
      H["heartbeat task<br/>every 10 s while a job runs"]
      M["maintenance loop, every 1 s<br/>recover expired leases, repair undelivered outcomes,<br/>recheck new children"]
      CR["cron loop, every 1 s<br/>create due tick jobs, advance schedules"]
    end
```

Maintenance and cron run in **every** worker, not in a separate scheduler service. A single surviving
worker keeps the whole system working, so there is no single point of failure.

### Data model

| Collection | Holds | Key fields |
|---|---|---|
| `tenants` | one document per tenant | `_id`, `weight`, `api_key_hash` (SHA-256) |
| `jobs` | every job, past and present | `tenant_id`, `status`, `priority`, `run_at`, `fence`, `lease_until`, `attempts`, `errors` (at most 10), `parents`, `waiting_on`, `on_parent_failure`, `propagated`, `needs_reconcile` |
| `schedules` | cron schedules | `cron`, the `job` template, `enabled`, `next_run_at` |
| `scheduler_state` | **one** document holding the fairness state | `vclock`, `vtime: {tenant: virtual time}` |

Claims use a **partial index** that holds only waiting jobs: `{tenant_id: 1, priority: -1, run_at: 1, _id: 1}`
where `status = "pending"`. The index's key order is the claim's sort order, so a claim reads the first
matching entry and stops. Measured on 200,000 jobs: **1 key and 1 document examined**, with no sort
stage and no collection scan ([DSA.md §6.1](DSA.md)).

---

## 4. The flow of a job, step by step

### 4.1 Lifecycle

![Job lifecycle: blocked, pending, running, succeeded, dead; cancellation and DLQ replay](docs/diagrams/02-job-lifecycle.png)

<details>
<summary>Every transition, including SIGTERM release and cascade cancel (Mermaid)</summary>

```mermaid
stateDiagram-v2
    [*] --> pending: POST /jobs (no parents)
    [*] --> blocked: POST /jobs with depends_on, or a workflow
    blocked --> pending: the last parent finished OK (or failed, with policy continue)
    blocked --> canceled: a parent failed (policy cancel), or a cancel request
    pending --> running: claimed (fence +1, attempts +1, lease on the DB clock)
    pending --> canceled: cancel request (200)
    running --> succeeded: the handler returned (fenced write)
    running --> pending: failed, timed out or lease expired, attempts left (backoff)
    running --> pending: SIGTERM release (attempt refunded)
    running --> dead: attempts used up, or PermanentError
    running --> canceled: cancel request (202), applied at the next heartbeat or at lease expiry
    dead --> pending: POST /dlq/{id}/replay (attempts reset, fence kept)
    succeeded --> [*]
    canceled --> [*]
```

</details>

### 4.2 Submit (API)

1. The API hashes the `X-API-Key` and looks it up. A missing or unknown key → 401.
2. Pydantic validates the body. Bad input → 422 with per-field details.
3. `run_at` and `delay_seconds` are measured on the **database clock**. The API reads that clock with
   the `hello` command, never from its own machine's clock.
4. With `depends_on`, every parent must be an existing job of the same tenant (otherwise 422). The job
   is inserted as `blocked`, with `needs_reconcile: true` **in the same insert**. The API then rechecks
   the parents (one may have finished already) and clears the marker. If the API dies in between,
   maintenance does the recheck.
5. With an `Idempotency-Key`, a unique index decides the winner. A repeat returns the original job
   (200), and the same key with a different body returns 409.

### 4.3 Claim (worker): one transaction

![Weighted fair scheduling: pick the tenant by weight, then its highest-priority ready job; target shares 20/20/60](docs/diagrams/04-weighted-fair-scheduling.png)

The exact order of operations inside that transaction:

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as MongoDB
    W->>DB: hello → now (the DB clock)
    W->>DB: start transaction (snapshot read, majority write)
    W->>DB: read scheduler_state and tenant weights
    Note over W: rank tenants by virtual start time S = max(vtime[t], vclock)
    loop tenants in fairness order, until one has a ready job
      W->>DB: find_one_and_update(pending, run_at ≤ now, sort priority desc, run_at asc)<br/>→ running, fence +1, lease_until = $$NOW + 30 s
    end
    W->>DB: update scheduler_state: vtime[t] = S + 1/weight (written LAST)
    W->>DB: commit
    alt write conflict (another claim committed first)
      DB-->>W: TransientTransactionError → retry with jitter and fresh state
    end
    W->>DB: first fenced heartbeat (must still match the fence and a live lease)
    Note over W: only now does the handler start
```

- The claim and the fairness charge commit **together or not at all**. A crash between them gives no
  free turn. A test kills a real process at that exact point, and both writes roll back.
- Every claim writes the same `scheduler_state` document, so concurrent claims conflict and retry.
  That serializes fairness decisions without a lock.
- If the commit result is unknown (for example, the connection dropped during the commit), the handler
  is **not** started.

### 4.4 Run (worker)

- The handler runs as its own task. A heartbeat task renews the lease every 10 s, with
  `lease_until = $$NOW + 30 s`, and only while the lease is still live.
- **Timeout:** after `timeout_seconds`, the handler is stopped and the run counts as a failure. This
  timer is the worker's monotonic clock, the only thing the worker's own clock decides.
- **Cancel:** if a cancel was requested, the next heartbeat writes `canceled`, and the worker stops
  the handler and discards its result.

### 4.5 Finish (worker): fenced writes

![Crash recovery and fencing: worker A pauses and its lease expires, worker B reclaims with token 2, A's late write with token 1 is rejected](docs/diagrams/03-crash-recovery-and-fencing.png)

Every write a worker makes about its job uses the same filter:
`{_id, fence: <my token>, status: "running", lease_until > $$NOW}`. Each write has one of three outcomes:

| Outcome | Meaning | What the worker does |
|---|---|---|
| OK | the write applied | saves the result, or schedules the retry or the DLQ move |
| CANCELED | a cancel was requested, and the job is now `canceled` | discards the result |
| LOST | the lease expired by DB time, or a newer claim exists | discards the result; another worker owns the job now |

A failure with attempts left goes back to `pending` with `run_at = $$NOW + backoff`, where
`backoff = min(300 s, 2 s · 2^(N−1)) · random(0.5, 1.0)` (the 0.5 is `BACKOFF_JITTER_MIN`). With no attempts left, or on a
`PermanentError`, the job becomes `dead` and appears in `GET /dlq`.

### 4.6 Deliver the outcome to children (the outbox)

Every terminal write (`succeeded`, `dead`, `canceled`, **including each cascade cancel**) sets
`propagated: false` in the same write. Delivery then applies the outcome to each blocked child, with one
atomic update per child:

| Parent | Child's `on_parent_failure` | What happens to the child |
|---|---|---|
| succeeded | any | the parent is removed from `waiting_on`; when the list is empty, `blocked → pending` |
| dead or canceled | `cancel` (default) | `canceled`, with `canceled_by` set; the cascade continues breadth-first to the child's own children |
| dead or canceled | `hold` | stays `blocked`; if the parent is replayed and succeeds, the child is released |
| dead or canceled | `continue` | treated like a success |

![Workflow dependencies: a child waits on two parents; cancel, hold and continue policies](docs/diagrams/05-workflow-dependencies.png)

Delivery is marked done with `{_id, fence: F, status: S, propagated: false}` for the exact run that was
delivered. A slow, stale deliverer therefore can never act for a newer run. Anything a crash leaves
undelivered is finished by maintenance.

### 4.7 Recovery (every worker's maintenance loop, every second)

- **Expired leases.** `running` jobs with `lease_until <= now` (DB clock) count as a **failed attempt**.
  Each one is retried with backoff, or becomes `dead` once its attempts are used up, or becomes
  `canceled` if a cancel was requested. The `dead` case also stops a *poison job*, one that crashes
  every worker that runs it.
- **Undelivered outcomes.** Outcomes still marked `propagated: false` after 5 s are delivered.
- **Unchecked children.** Children still marked `needs_reconcile: true` after 5 s are rechecked.

### 4.8 Cron (every worker's cron loop, every second)

![Duplicate requests and cron ticks: unique indexes decide which insert wins](docs/diagrams/06-idempotency-and-cron.png)

For each enabled schedule whose `next_run_at = T` is due:

1. **Insert** the tick's job, with `(schedule_id, schedule_tick = T)`. Because of a unique index, three
   workers racing on the same tick create exactly one job.
2. **Then** compare-and-set `next_run_at` from `T` to the first tick after now.

Inserting before advancing means a crash between the two steps loses nothing. After downtime, `T` is
old: one catch-up job is created for it, then the schedule jumps ahead to the future. So each schedule
gets at most **one catch-up job**.

---

## 5. How each guarantee is implemented

| Topic | Short version | Details |
|---|---|---|
| Atomic claim | one `find_one_and_update` (never a find followed by an update), inside a short transaction that writes `scheduler_state` last | [ARCHITECTURE §3](ARCHITECTURE.md#3-the-exact-claim-operation-and-what-happens-if-a-reply-is-lost) |
| Leases and zombies | leases on the DB clock; the fencing token in every write's filter; recovery uses the exact complement of the live filter | [ARCHITECTURE §4](ARCHITECTURE.md#4-lease-timeline-the-zombie-worker-and-where-the-token-is-checked) |
| Time | the database decides every lease, `run_at` and cron time; the worker uses a monotonic timer only for timeouts | [ARCHITECTURE §5](ARCHITECTURE.md#5-time-sources) |
| Fairness | start-time fair queueing (virtual time); an idle tenant banks no credit | [ARCHITECTURE §6](ARCHITECTURE.md#6-fairness-in-plain-words-and-its-db-cost), [DSA §6.3](DSA.md#63-fair-queueing-virtual-time-start-time-fair-queueing-unit-cost) |
| Retries and DLQ | backoff with jitter, the last 10 errors kept, replay delivers first | [ARCHITECTURE §7](ARCHITECTURE.md#7-retries-and-the-dead-letter-queue) |
| Workflows | three-colour DFS cycle check that returns the loop path; atomic unblock; BFS cascade | [ARCHITECTURE §8](ARCHITECTURE.md#8-workflows-dag-and-cascade-cancel), [DSA §6.2](DSA.md#62-workflows-cycle-detection-unblocking-cascade) |
| Failure halfway | what each crash point leaves behind, and who repairs it | [ARCHITECTURE §9](ARCHITECTURE.md#9-failure-halfway) |
| Scaling and AWS | where the single fairness document stops scaling, and what comes next | [ARCHITECTURE §10](ARCHITECTURE.md#10-aws-and-100-scaling) |

**Delivery guarantee for handler authors:** a handler runs **at least once**, and **at most one result
is saved**. A worker that loses its lease (through a crash, a freeze or a network cut) may already
have started your handler, and another worker will run it again. Make handlers, or at least their side
effects, idempotent.

**Driver:** PyMongo's native async API (`AsyncMongoClient`). Workers are asyncio programs, because a
heartbeat has to keep running beside the handler. A native async driver avoids the thread-pool wrapper
that Motor uses.

---

## 6. API reference

Every endpoint except `/health` needs `X-API-Key`. Every query is filtered by the caller's tenant, so
another tenant's id gives the same 404 as a missing id.

| Method and path | Purpose | Success | Errors |
|---|---|---|---|
| `GET /health` | API and DB status | 200 | 503 if the DB is down |
| `POST /jobs` | submit a job: `type`, `payload`, `priority` 0–9, `run_at` or `delay_seconds`, `max_attempts` 1–10, `timeout_seconds`, `depends_on`, `on_parent_failure`; optional `Idempotency-Key` header | 201 (200 on an idempotent repeat) | 401, 409 (key reused with another body), 422 |
| `GET /jobs/{id}` | one job: attempts, result or errors, parents **and children** | 200 | 401, 404 |
| `GET /jobs?status=&type=&limit=&cursor=` | list jobs, newest first, with cursor pagination | 200 | 401, 422 |
| `POST /jobs/{id}/cancel` | cancel a job | 200 (pending or blocked), 202 (running) | 404, 409 (already finished) |
| `POST /workflows` | up to 500 jobs with local `key`s and `depends_on`, created all or nothing | 201 | 422 (a loop, with its path; an unknown parent; more than 500 jobs) |
| `GET /dlq?limit=&cursor=` | dead jobs, newest first | 200 | 401 |
| `POST /dlq/{id}/replay` | dead → pending, attempts reset | 200 | 404, 409 (not dead) |
| `POST /schedules` | create a cron schedule: `name`, `cron` (5 fields, UTC), `job` template, `enabled` | 201 | 422 (bad cron or unknown job type) |
| `GET /schedules` | list schedules | 200 | 401 |
| `PATCH /schedules/{id}` | `{"enabled": true \| false}` | 200 | 404 |
| `DELETE /schedules/{id}` | delete a schedule | 204 | 404 |
| `GET /stats` | job counts by status for your tenant | 200 | 401 |

Every error uses the same envelope: `{"error": {"code": "...", "message": "...", "details": ...}}`. If
MongoDB is unreachable, the answer is 503 `db_unavailable` with `Retry-After: 2`, not 500. If the
connection dropped in the middle of a `POST /jobs`, the job may still have been created; retry with
the same `Idempotency-Key` to be safe.

---

## 7. Configuration

`docker-compose.yml` gives every setting a default. To change a setting, run `cp .env.example .env`
and edit the file, or set the variable on the command line, for example
`LEASE_SECONDS=10 docker compose up -d`.

| Variable | Default | Meaning |
|---|---|---|
| `WORKER_COUNT` | 3 | number of worker containers |
| `LEASE_SECONDS` | 30 | lease length (DB clock) |
| `HEARTBEAT_SECONDS` | 10 | lease renewal interval; must be shorter than the lease |
| `BACKOFF_BASE_SECONDS`, `BACKOFF_CAP_SECONDS` | 2, 300 | retry delay `min(cap, base·2^(N−1))·U(jitter_min, 1)` |
| `BACKOFF_JITTER_MIN` | 0.5 | lowest fraction jitter can produce: 0.5 gives 50–100 % of the delay; 1.0 turns jitter off |
| `IDLE_POLL_MIN_SECONDS`, `IDLE_POLL_MAX_SECONDS` | 0.2, 1.0 | random idle pause, so idle workers don't hammer the DB |
| `MAINTENANCE_INTERVAL_SECONDS`, `CRON_INTERVAL_SECONDS` | 1, 1 | intervals of the background loops in every worker |
| `SHUTDOWN_GRACE_SECONDS` | 25 | how long a running job gets to finish on SIGTERM (Compose waits 40 s) |
| `REPAIR_GRACE_SECONDS` | 5 | how old an undelivered outcome or unchecked child must be before maintenance repairs it |
| `TXN_LIFETIME_LIMIT_SECONDS` | 10 | after this, MongoDB aborts a claim transaction that a killed worker left open |
| `LOG_LEVEL` | INFO | log level |
| `DEMO_KEY_ALPHA`, `DEMO_KEY_BETA`, `DEMO_KEY_GAMMA` | the keys listed above | the seeded demo keys |

The containers run as a non-root user on `python:3.12-slim`. MongoDB data lives in the named volume
`mongo-data`. At startup, the API and the workers wait for MongoDB to be healthy. They also survive
MongoDB outages: the API answers 503, and the workers log the error, back off, and continue.

---

## 8. Tests: what proves what

All tests run against a real MongoDB, never a mock. They wait for conditions with timeouts instead of
long fixed sleeps, and race tests run 20 rounds. Test names follow `test_<area>__<what_is_proven>`.

| File | Tests | What it proves |
|---|---|---|
| `test_phase0_foundation.py` | 7 | DB clock, indexes, idempotent seed, health, error envelope, MongoDB behaviour spikes (pipeline update with sort; a `$$NOW` filter rejects an expired lease) |
| `test_phase1_walking_skeleton.py` | 21 | end-to-end run, 401, identical 404s for isolation, 422 validation (10 bad bodies), delay on the DB clock, claim and fairness charge in one transaction, handler not started on an expired lease, retries, `PermanentError`, `explain()` index use, 503 on a DB outage |
| `test_phase2_leases_and_failures.py` | 23 | **50 concurrent claimers × 20 rounds**, the lease gap, reclaim after expiry and not before, **zombie fencing**, clock skew of ±60 s, no wall-clock calls in app code, backoff growth, jitter and cap, configurable jitter range, timeout, DLQ history and its 10-error cap, double replay, cancel (running, finished, pending, on a dead worker, just after the claim), poison job, SIGTERM release and drain, heartbeat renewal |
| `test_phase2_crash.py` | 1 | **a real subprocess is SIGKILLed mid-job**, and another process finishes the job with the correct attempt count |
| `test_phase3_fairness.py` | 6 | **1,000 claims at 1:1:3 with 3 claimers**, a late tenant served quickly, no banked credit for an idle tenant, priority then age, explicit `run_at`, **R6: a SIGKILL between the fairness write and the commit rolls both back** |
| `test_phase4_dag.py` | 18 | unblock, unknown or foreign parent, parent already finished, **two parents finishing together × 20**, diamond cascade, hold, continue, continue still waits for the other parents, an unblocked child keeps its own `run_at`, API crash after a child insert, crash mid-cascade, replay delivers first, stale deliverer, cycle path, self-dependency, all-or-nothing workflow, the 500-job cap |
| `test_phase5_api.py` | 6 | **the same Idempotency-Key sent 20 times concurrently → one job**, key reuse with another body → 409, cursor pagination, stats, isolation of every endpoint, 401 everywhere |
| `test_phase5_cron.py` | 4 | **3 racing schedulers, one job per tick × 20**, one catch-up after 30 missed minutes, disabled schedule, schedule validation and isolation |

**Mutation checks:** the key tests were also run against deliberately broken code: no fence in the
filter, no lease check, cancel ignored, renewals not written, a cascade without its repair marker, and
no stale-run guard. Each test failed as it should. See entries #11, #15, #20 and #21 in the
[decision log](docs/03-decision-log.md).

**Tests that depend on timing** (they use generous timeouts, but a very slow machine could still trip
them): `test_crash__sigkill_mid_job_…` (process startup), `test_r6__…` (it waits for MongoDB's 10–15 s
transaction abort), `test_lease__heartbeat_keeps_a_job_longer_than_its_lease_alive`, and
`test_retries__timeout_counts_as_failed_attempt`.

---

## 9. Assumptions

Where the brief was silent, these choices were made. The full list, with the reasons, is in
[docs/02-architecture.md §10](docs/02-architecture.md).

1. "Waited longest" means the earliest `run_at` (when the job became ready); ties go to the older `_id`.
2. A lease expiry counts as a failed attempt (backoff, then the DLQ), with the error `lease expired`.
3. A SIGTERM release refunds the attempt, but not the tenant's fairness turn.
4. Fairness counts every claim, retries included, as one unit of work.
5. A cascade-canceled job counts as a *canceled parent* for its own children, and each child applies
   its own `on_parent_failure`. Cascades only touch `blocked` jobs.
6. A replay doesn't revive cascade-canceled children; `hold` children resume by themselves.
7. A second replay returns 409 and creates no work. A canceled job is not dead, so it can't be replayed.
8. Idempotency keys never expire and are scoped per tenant. The same key with another body → 409.
9. Cron expressions have 5 fields and are evaluated in UTC. After downtime there is **one** catch-up
   job, then the schedule jumps to the next future tick. A re-enabled schedule starts from the next
   future tick.
10. `continue` treats a failed parent as resolved, but the child still waits for its other parents.
11. An invalid id returns 404, never 422, so it looks the same as a missing job.
12. Defaults: priority 5, `max_attempts` 3, `timeout_seconds` 300.
13. `payload` must be a JSON object of at most 64 KB; its keys can't start with `$` or contain `.`.
14. An unknown job `type` is rejected when the job is submitted (422).
15. A `run_at` without a timezone is read as UTC; a past `run_at` means "now"; `run_at` together with
    `delay_seconds` → 422.
16. The demo API keys are fixtures, not secrets.

---

## 10. Known limitations

- **All claims serialize on one fairness document.** This is correct under load (50 claimers, no
  duplicates), but it costs retries: about 31 % of claim transactions retry with 3 claimers, and 86 %
  with 50. A worker killed in the middle of a claim commit stalls all claims until MongoDB aborts its
  transaction: 10.7, 11.6 and 15.0 s in three measured runs. [ARCHITECTURE §10](ARCHITECTURE.md#10-aws-and-100-scaling)
  describes the next step (sharded fairness state).
- `/workflows` has no 413 body-size cap. Each payload is capped at 64 KB, so 500 jobs can still add up
  to about 32 MB.
- There is no per-tenant rate limiting, no API-key rotation, and no per-tenant cap on schedules.
- The lost-reply paths of the claim commit follow the MongoDB transactions spec, but no fault-injection
  test forces them.
- The clock-skew test shifts Python's clock, not the container's OS clock (containers share the host
  kernel's clock).
- The `flaky` handler has no dedicated test.

---

## 11. Decision notes: what the AI got wrong

This project was built with an AI assistant, and its work was reviewed as it went. The full log, with
how each problem was caught and verified, is in [docs/03-decision-log.md](docs/03-decision-log.md).
The main entries:

1. **Expired workers could still write (#1).** The first design checked only the fencing token, so a
   worker whose lease had expired could still renew it or save a result before anyone reclaimed the
   job. Fix: `lease_until > $$NOW` in the same atomic filter. Found in design review.
2. **The fairness charge could be lost (#2).** It was written separately from the claim, and the AI
   claimed that "no charge is ever lost". Fix: the claim and the charge in one transaction, proven by
   the R6 kill test and the 1,000-claim test. Found in design review.
3. **A child could be stuck forever (#3a)** if the API died between inserting it and rechecking its
   parents. Fix: a repair marker written in the same insert. Found in design review.
4. **Outcome delivery keyed only by `_id` (#5)** would let a stale deliverer mark a newer run's outcome
   as delivered. Fix: key it to the run's fence and status.
5. **A cancel arriving right after a claim skipped delivering its outcome (#16).** A test that failed
   4 times out of 6 exposed it. The test itself was also waiting on the wrong signal. Both were fixed.
6. **A "MongoDB outage" check that proved nothing (#8).** The restart finished within the driver's 5 s
   retry window, so no error ever fired. It was redone with a real outage, which also exposed a 500
   that should have been a 503 (#9).
7. **`$$NOW` was assumed not to use the index (#7).** `explain()` showed that it does, on MongoDB 7.0.

---

## 12. Repository layout

```
app/
  main.py              FastAPI app and routers
  config.py            every setting, read from env (pydantic-settings)
  db.py                client, indexes, db_now() (the DB clock)
  models.py            Pydantic request and response models
  errors.py            the error envelope; 401, 404, 409, 422, 503
  auth.py, security.py X-API-Key → tenant (SHA-256)
  seed.py              demo tenants and the fairness document (idempotent)
  logsetup.py          structured log format
  api/                 jobs.py, workflows.py, schedules.py, dlq.py, health.py, deps.py
  core/
    claim.py           fair pick and atomic claim, in one transaction
    fencing.py         heartbeat, complete, fail, release (fenced writes)
    recovery.py        expired-lease recovery (maintenance)
    propagation.py     outcome delivery: unblock, cascade, repair (the outbox)
    dag.py             cycle detection that returns the loop path
    cron.py            tick creation, then compare-and-set advance
    jobs.py            builds new job documents
    retry.py           backoff (a pure function)
  worker/              main.py (job loop, heartbeats, maintenance, cron, signals), handlers.py
  tools/explain_claim.py   regenerates docs/explain-claim.json
tests/                 one file per phase; see section 8
docs/                  working notes: requirements checklist, design notebook, decision log, phases
ARCHITECTURE.md, DSA.md, docker-compose.yml, Dockerfile, .env.example, Makefile
```
