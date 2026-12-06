# Requirements checklist

Every rule in `brief.pdf`, one line each, with its section number. Tick a line only after
something proves it (a test, a curl, an explain() output). Lines marked **[TEST]** are
things the graders will test themselves.

## Hard rules (section 2)
- [ ] Python 3.11+, FastAPI, Pydantic models for every request/response body, type hints everywhere
- [x] MongoDB is the ONLY shared state. No Redis / RabbitMQ / Kafka / Celery / job-queue libraries
- [ ] Driver choice (async/sync) explained in README
- [x] pytest for tests
- [ ] Out of scope: signup, passwords, login, frontend
- [ ] Every judgment call written under "Assumptions" in README
- [ ] 3-hour limit: submit honest-incomplete rather than claimed-complete

## Tenants (4.1)
- [x] `X-API-Key` header on every request; missing/wrong → **401** [TEST]
- [x] ≥3 seeded tenants with different weights (1, 1, 3); keys listed in README
- [ ] Tenant sees/changes only its own jobs, schedules, DLQ entries
- [x] Another tenant's job id → **404**, identical to a non-existent id [TEST]
- [x] API keys stored hashed

## Jobs (4.2)
- [x] Fields: id, tenant, type, payload (JSON ≤ 64 KB), priority, status, run time, attempts, max attempts, result/error, created/updated
- [ ] Priority 0–9; higher first inside a tenant; ties → longest-waiting first [TEST]
- [ ] `run_at` (UTC) or `delay_seconds`; never starts before run time [TEST] — partly: `test_delay__…` covers `delay_seconds`; explicit future `run_at` untested
- [x] `max_attempts` 1–10, default 3
- [ ] Statuses: `blocked`, `pending`, `running`, `succeeded`, `dead`, `canceled`

## API (4.3)
- [ ] `POST /jobs` (type, payload, priority, run time, max attempts, parent ids) + `Idempotency-Key` header
- [ ] Same Idempotency-Key ×20 concurrently → exactly one job [TEST]
- [ ] `GET /jobs/{id}` incl. status, attempts, result/error, parents AND children
- [ ] `GET /jobs` filter by status & type, **cursor** pagination
- [x] `POST /jobs/{id}/cancel`
- [ ] `POST /schedules`, `GET /schedules`, `DELETE /schedules/{id}`
- [x] `GET /dlq`, `POST /dlq/{id}/replay`
- [ ] `GET /stats` (counts by status), `GET /health` (API + DB up)
- [ ] `POST /workflows` (from 5.5)
- [x] Bad input → **422** with clear message; one consistent error format

## Workers (4.4)
- [x] Separate process (not a thread in the API); loop: claim → run → record
- [x] Heartbeat renews lease on a timer while running
- [ ] Built-in types: `echo`, `sleep`, `fail`, `flaky`
- [x] SIGTERM: stop claiming; finish current job OR give the lease back cleanly
- [ ] Workers don't know about each other; they share only the DB

## Cron (4.5)
- [ ] 5-field UTC cron, job template, on/off switch
- [ ] Exactly one job per due tick with 3 workers running [TEST]
- [ ] Missed ticks → at most ONE catch-up job per schedule (rule written in README) [TEST]

## Cancel (4.6)
- [ ] pending/blocked → `canceled` immediately — partly: pending tested; `blocked` exists from Phase 4
- [x] running → cancel-requested; worker sees it at next heartbeat; later worker writes rejected; final `canceled` [TEST]
- [x] Already finished → **409** [TEST]

## 5.1 Lease-based claiming
- [x] Two workers never hold the same job, even under a burst [TEST: 50 concurrent claimers]
- [x] Claim is ONE atomic DB operation — never read-then-update (graders look for this in the AI history)
- [x] Default lease 30 s; heartbeat ≈ lease/3; both are settings
- [x] Expired lease → claimable again, with NO separate cleanup job, works with one worker alive [TEST]
- [x] Every claim = one attempt; a job that keeps killing workers ends in DLQ
- [x] All lease times from the DB server clock; worker clock may be off by ±60 s [TEST] (Python clock shifted ±60 s + source scan; OS clock not shifted, see ARCHITECTURE §5)
- [x] Worker may use a monotonic timer only for "have I run too long"
- [ ] Idle workers wait a short random pause (no DB hammering)
- [x] README states: at-least-once execution, at-most-one saved result, what that means for handler authors

## 5.2 Fencing tokens
- [x] Per-job counter, +1 atomically on each claim, value returned to worker
- [x] Heartbeat, success, failure, result writes all carry (job id, token); checked inside the same update (zombie + gap tests)
- [x] Mismatch → nothing written, worker told it lost the lease; worker stops and discards result (LOST/CANCELED stop the handler; cancel test)
- [x] Token only grows — across retries AND DLQ replays
- [x] Zombie case: A(token 1) frozen → B(token 2) finishes → A's writes rejected, B's result kept [TEST]

## 5.3 Fair scheduling
- [ ] Pick tenant by fairness FIRST, then job by priority + age
- [ ] Weights 1,1,3 → ~20/20/60 % of claims, within ±5 pts over 1,000 claims [TEST]
- [ ] Late small tenant starts quickly behind a huge backlog [TEST]
- [ ] Work-conserving: a lone tenant may use every worker
- [ ] No banked credit for idle tenants [TEST]
- [ ] Fairness state in MongoDB, updated atomically (no per-process memory)
- [ ] One job = one unit of work
- [ ] Must be DRR or virtual-time style — weighted random alone is NOT accepted

## 5.4 Retries / backoff / DLQ
- [x] Failure = handler error, timeout, or lease expiry; attempts left → `pending` with new run time
- [x] Delay before attempt N+1 = `min(cap, base × 2^(N-1))` × jitter in [0.5, 1.0]; base 2 s, cap 300 s; all three are settings [TEST]
- [x] `PermanentError` → DLQ immediately [TEST]
- [x] `timeout_seconds` (default 300): worker stops renewing, run counts as failed
- [x] Attempts exhausted → `dead`; keep last 10 errors (time, worker id, attempt, message)
- [x] Replay: dead → pending, attempts = 0, history kept, token keeps growing [TEST]
- [x] Replay of a non-dead job → **409**; repeated replay creates no extra work [TEST]

## 5.5 DAG
- [ ] `depends_on`; job `blocked` while any parent unfinished; last parent succeeds → `pending` (own `run_at` still applies)
- [ ] `POST /workflows`: many jobs, local keys, all-or-nothing, ≤ 500 jobs
- [ ] Loop or self-dependency → **422** showing the path `a -> b -> c -> a` [TEST]
- [ ] Unknown key or other tenant's job → rejected
- [ ] Parents finishing together on different workers → child unblocked exactly once, never early, never stuck [TEST]
- [ ] `on_parent_failure`: `cancel` (default; child + all descendants, diamond-safe, no double processing) / `hold` / `continue` [TEST]
- [ ] Cascade-canceled job records which parent caused it

## 6 DSA (DSA.md or README section)
- [x] 6.1 Heap vs index choice; exact order + index key; big-O for add / claim / reclaim (in terms of tenants & waiting jobs); **explain() output pasted**; (if heap: 3-worker consistency story)
- [ ] 6.2 Topological sort / cycle detection with loop path; O(V+E); cascade dedupe + termination; named child-lookup index
- [ ] 6.3 Fair queueing: how it picks (worked example 1,1,3), why proportional, no-banked-credit mechanism, atomic shared-state update + concurrent-update behavior, cost per decision vs O(T)

## 7 Docker
- [ ] One command from a clean clone (e.g. `docker compose up --build`) in README
- [x] Starts: MongoDB (self-initialized single-node replica set if transactions), API :8000 with healthcheck, 3 worker containers with own ids, one-shot idempotent seed
- [x] API + workers wait for healthy Mongo AND survive brief Mongo outages
- [x] No secrets in images/committed files; `.env.example` + copy instructions
- [x] Non-root user, small base image, `.dockerignore`
- [x] Named volume for Mongo data
- [x] Lease, heartbeat, backoff, worker count from env vars
- [x] One documented command to run tests in Docker
- [x] Documented way to SIGKILL one worker
- [ ] Grader flow works: clean clone → one command → healthy → demo key → job succeeds

## 8 Tests (real Mongo, no mocks for concurrency, no long sleeps, ~20 rounds for races, descriptive names)
- [ ] Tenant isolation (jobs + DLQ done; schedules later)  - [x] Claiming (50 claimers)  - [x] Lease expiry  - [x] Crash recovery (real kill)
- [x] Fencing  - [x] Clock skew  - [ ] Fairness (share, late tenant, idle tenant)  - [ ] Priority & delay
- [x] Retries (growth, jitter range, cap, PermanentError)  - [x] DLQ (history, replay, double replay)
- [ ] Idempotency (×20)  - [ ] Cron (3 workers, missed ticks)  - [ ] DAG (loop, self-loop, simultaneous parents)
- [ ] Cascade (cancel/hold/continue, diamond)  - [x] Cancel (running, finished → 409)
- [ ] README: map test file → requirement; list tests that might be flaky

## 9 ARCHITECTURE doc (2–3 pages, ≥1 diagram, written while building)
- [x] 1 Parts & flow  - [x] 2 Data model + indexes + where fairness lives  - [x] 3 The exact claim op; lost reply (lost-reply paths not fault-injected yet)
- [ ] 4 Lease timeline + zombie walkthrough + where token is checked  - [ ] 5 Time sources
- [ ] 6 Fairness in plain words + DB cost  - [ ] 7 Retries & DLQ  - [ ] 8 DAG & cascade
- [ ] 9 Failure halfway: worker dies mid-job / API dies after save / workflow half-created / cron dies mid-tick
- [ ] 10 AWS + 100× scaling  - [ ] "What I left out and what I would build next"

## 10 Failure & threat note (5–10 lines, honest)
- [ ] flood/huge payloads  - [ ] id guessing  - [ ] huge/deep workflow, hidden loop  - [ ] poison job
- [ ] client retry duplicates  - [ ] zombie worker  - [ ] wrong clocks  - [ ] leaked API key  - [ ] runaway cron

## 12 Submission
- [ ] Repo + setup/seed steps + demo keys + `.env.example`
- [ ] Docker files  - [ ] ARCHITECTURE  - [ ] DSA notes with explain()  - [ ] Threat note  - [ ] Tests + map
- [ ] FULL AI history (export/transcript), secrets removed
- [ ] Decision notes incl. ≥ 3 things the AI got wrong (see `03-decision-log.md`)
- [ ] Demo: normal run, killed worker, zombie rejected, fair sharing, retry → DLQ → replay, workflow with failed parent
- [ ] Known limitations

## 11 Optional extras (only after everything above works; max +5)
Audit log · /metrics · job cost · per-tenant limits (429) · SSE live status · JSON structured logs · graceful drain

## Grading weights (13)
Challenge features 35 · Own tests 15 · DSA 15 · Architecture + threat note 10 · Isolation & API quality 10 ·
AI-assisted dev & verification 10 · Code quality 5 · Bonus ≤ 5. Docker failure tanks everything.
