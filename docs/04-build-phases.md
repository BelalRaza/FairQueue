# Build phases and exit gates

**Why phases:** each phase ends in a working, tested state that can be committed and pushed. If
time runs out, GitHub holds the last passed phase, not a half-built tree.

**Order rule:** the working Compose demo comes first, then the required tests. Phases 0–1 are the
minimum deliverable.

**Budget:** 180 min in total. Phase 6 starts at **T−25 min no matter what**.

## Every phase ends with the same gate routine
1. Run the phase's gate commands **inside Docker** (`docker compose run --rm tests ...`).
2. Report in the fixed format: **Ran / Passed / Failed / Unverified-blocked** (see `CLAUDE.md`).
3. Tick only the proven items in `01-requirements-checklist.md`, and log corrections in
   `03-decision-log.md`.
4. Update this phase's deliverable doc sections (ARCHITECTURE / DSA / README). The brief says to
   write them *while* building.
5. **The user approves**, then commit and push. One commit per phase, message `Phase N: <what works>`.
6. **Over-run rule:** if a phase runs 10+ min over budget, gate what *is* built, list the rest
   under Known limitations, and move on.

---

## Phase 0: Foundation and spikes (15 min)
**Build**
- `git init`, `.gitignore`, `.dockerignore` (excludes `docs/`, `.env`, caches).
- `requirements.txt`; `Dockerfile` (python:3.12-slim, non-root); `.env.example`.
- `docker-compose.yml`:
  - `mongo`: replica set with the self-init healthcheck, a lowered `transactionLifetimeLimitSeconds`, and a named volume.
  - `seed`, `api`, and `worker` with `replicas: ${WORKER_COUNT:-3}`.
  - `tests` under a profile; top-level `name: scheduler`.
- `app/config.py` (every setting from env with defaults); `app/db.py` (client, `ensure_indexes()`, `db_now()`).
- `app/seed.py`: upsert 3 tenants (weights 1, 1, 3) with SHA-256 key hashes, and create the `scheduler_state` doc.
- `GET /health`, the error-envelope skeleton, and a worker stub that logs its id and idles.

**Gate**
- [x] `docker compose down -v && docker compose up --build -d` with **no `.env`** → all services healthy (R1 fresh volume, R4)
- [x] `docker compose restart mongo` → replica set healthy again (R1 restart)
- [x] `curl localhost:8000/health` → 200, DB up
- [x] Seed runs twice → still exactly 3 tenants
- [x] `docker compose ps` → 3 worker containers
- [x] Spike: async `find_one_and_update` with pipeline update + sort works (R3); cron library status checked (R5)
- [x] The GitHub remote exists. **The user creates it or approves creating it.**

## Phase 1: Walking skeleton, one echo job end to end (30 min) ← MINIMUM DELIVERABLE
**Build**
- Auth dependency (hash lookup; 401). Pydantic models.
- `POST /jobs`: type, payload ≤ 64 KB, priority, `run_at` | `delay_seconds`, `max_attempts`, `timeout_seconds`.
- `GET /jobs/{id}` (tenant-filtered; 404).
- `core/fairness.py` + `core/claim.py`:
  - transaction: read state, try tenants in fairness order with ONE `find_one_and_update` each, write state last, commit;
  - jittered retry on conflicts;
  - **after commit, one fenced heartbeat; only then start the handler.**
- `core/fencing.py`: heartbeat / complete / fail, all with the LIVE filter.
- Worker loop: idle jitter, heartbeat task, monotonic timeout. Handlers `echo`, `sleep`, `fail`, `flaky`, plus `PermanentError`.

**Gate**
- [x] **Compose demo:** `up --build`, then `POST /jobs {type:"echo"}` with a demo key, then poll `GET /jobs/{id}` → `succeeded`, result = payload
- [x] Bad key → 401; tenant A asking for B's job id → 404; invalid body → 422 in the envelope format (tests + curl). Also found and fixed: DB outage → 503, not 500 (decision log #9)
- [x] `explain()` of the claim query: IXSCAN on the partial index, **no SORT stage**, no COLLSCAN. Saved to `docs/explain-claim.json` (R2)
- [x] `$expr` + `$$NOW` in the fenced filters works (R8, done in Phase 0)
- [x] Smoke test passes in Docker: `docker compose run --rm tests pytest -q tests/test_phase1_walking_skeleton.py` (the file was named this instead of `test_smoke.py`)
- [x] Docs: ARCHITECTURE §1–3 draft, DSA §6.1 with the explain() output

## Phase 2: Leases, fencing, recovery, retries, DLQ, cancel (35 min)
**Build**
- Maintenance task: an expired lease becomes a retry with backoff, `dead`, or `canceled` (if a cancel was requested).
- `backoff()` (pure); failure write keeping the last 10 errors; `PermanentError`; timeout.
- `GET /dlq`; replay with the (fence, propagated) filter. Propagate-first gets wired up in Phase 4.
- Cancel: 200 for pending/blocked, 202 for running, 409 for finished, 404 otherwise. A heartbeat that sees the cancel finalizes it.
- SIGTERM release (refunds the attempt); worker self-fence.

**Gate tests** (names follow `test_<area>__<what_is_proven>`):
- [x] `test_claiming__50_concurrent_claimers_each_job_exactly_once` ×20: no duplicates, no missing jobs (R7)
- [x] `test_lease__expired_worker_write_rejected_before_reclaim` (the gap)
- [x] `test_lease__reclaimed_after_expiry_not_before`
- [x] `test_fencing__zombie_heartbeat_complete_fail_rejected_new_result_kept`
- [x] `test_clock_skew__worker_clock_plus_minus_60s_follows_db_lease`
- [x] `test_crash__sigkill_mid_job_finishes_on_other_worker_attempts_correct` (real subprocess)
- [x] `test_retries__backoff_growth_jitter_range_cap`, `test_retries__permanent_error_skips_retries` (exists as Phase 1's `test_retries__permanent_error_goes_to_dead_without_retry`)
- [x] `test_dlq__exhausted_job_dead_with_history`, `test_dlq__second_replay_409_no_extra_work`
- [x] `test_cancel__running_job_later_writes_rejected_final_canceled`, `test_cancel__finished_job_409`
- [x] Manual Compose check: `docker kill -s SIGKILL scheduler-worker-2` during a `sleep` job → the job finishes on another worker (killed the worker actually holding the job, which was worker-1; reclaimed after 32 s; decision log #14)
- [x] Docs: ARCHITECTURE §3–5 and §7; the at-least-once guarantee in the README

## Phase 3: Fairness proof and the R6 experiment (15 min)
**Build:** a test-only hook (`TEST_PAUSE_BEFORE_COMMIT_S`, default 0) that pauses after the `scheduler_state` write and before commit.

**Gate**
- [x] `test_fairness__weights_1_1_3_within_5_points_over_1000_claims` with 3 concurrent claimers (R9)
- [x] `test_fairness__late_small_tenant_starts_quickly_behind_backlog`
- [x] `test_fairness__idle_tenant_gets_no_burst`
- [x] `test_priority__higher_first_within_tenant`, `test_delay__never_starts_early`
- [x] **R6 experiment:** a subprocess claimer pauses at the hook and gets SIGKILLed.
  - Assert the job is still `pending` with an unchanged fence, and `scheduler_state` is unchanged.
  - Measure the seconds until another claimer succeeds. Record the number in the decision log and in ARCHITECTURE.
- [x] Docs: DSA §6.3 (worked example, proof, cost), ARCHITECTURE §6

## Phase 4: DAG, workflows, cascade, replay-first (35 min)
**Build**
- `depends_on` on `POST /jobs`: same-tenant check, `waiting_on`, `needs_reconcile` in the same insert, then the recheck.
- Propagation:
  - the single-update unblock;
  - the cancel BFS with `propagated:false` in the same write as each cancel;
  - `hold` and `continue`;
  - marking complete keyed to (fence, status).
- Maintenance: propagation repair and the reconcile sweep. Replay-first.
- `POST /workflows`: ≤ 500 jobs, body-size cap, DFS-colors cycle path, transaction insert, marker on external parents.
- `GET /jobs/{id}` children.

**Gate**
- [x] `test_dag__cycle_422_with_path`, `test_dag__self_dependency_422`, `test_dag__unknown_or_foreign_parent_422`
- [x] `test_dag__simultaneous_parents_unblock_child_exactly_once` ×20
- [x] `test_cascade__cancel_policy_diamond_each_job_once_with_cause`, `test_cascade__hold`, `test_cascade__continue`
- [x] `test_dag__api_crash_after_child_insert_repaired_by_maintenance`
- [x] `test_cascade__crash_mid_bfs_continues_from_canceled_child`
- [x] `test_replay__failure_reaches_children_before_requeue`, `test_replay__stale_propagator_cannot_mark_newer_run`
- [x] `test_workflow__all_or_nothing`
- [x] Docs: DSA §6.2, ARCHITECTURE §8–9

## Phase 5: API completeness: idempotency, listing, stats, cron, isolation (25 min)
**Build**
- Idempotency-Key (unique index, fingerprint, 409 on a mismatched body).
- `GET /jobs` with cursor and filters; `GET /stats`.
- Schedules CRUD and the cron task (insert first, then compare-and-set; one catch-up job).
- Isolation audit of every endpoint.

**Gate**
- [x] `test_idempotency__same_key_20_concurrent_one_job` ×20
- [x] `test_pagination__cursor_walks_all_no_duplicates`
- [x] `test_cron__three_schedulers_one_job_per_tick`, `test_cron__missed_ticks_one_catch_up`
- [x] `test_isolation__a_cannot_read_list_cancel_replay_b_404`, `test_isolation__bad_key_401`
- [ ] Docs: README endpoint list, Assumptions (README deferred by the user to the end)

## Phase 6: Submission package (25 min; start at T−25 min no matter what)
- [ ] README: the one command, demo keys, test command, kill command, test-to-requirement map, possibly-flaky tests, assumptions, driver choice, at-least-once guarantee, cron catch-up rule
- [x] ARCHITECTURE: all 10 questions, the diagram, AWS and 100× scaling, "What I left out and what I would build next"
- [x] DSA.md with the explain() output
- [x] Threat note (5–10 honest lines) (in ARCHITECTURE.md)
- [ ] Decision notes (from `03-decision-log.md`); Known limitations
- [ ] Demo screenshots for the 6 scenarios: normal run, killed worker, zombie rejected, fair sharing, retry → DLQ → replay, workflow with a failed parent
- [ ] AI history export, secrets removed
- [x] **Fresh-clone check** (fresh copy of exactly the files git would commit, no `.env`, new volume, project `freshcheck`: healthy in 19 s, echo succeeded; repeated from a real clone after the final push, see decision log #24): clone into a temp dir → one command → echo job succeeds
- [ ] Final commit and push

## If behind schedule: what to drop first
1. Optional extras (never started before Phase 6 is safe)
2. Worker self-fence, idempotency body fingerprint
3. Workflows endpoint (keep `depends_on` on single jobs and the cascade tests)
4. Cron catch-up refinements

Never cut: the atomic claim, fencing, lease expiry, fairness tests, Docker one-command start, the docs.
