# FairQueue: a distributed job scheduler (FastAPI + MongoDB)

> **Status: Phase 2 (leases, fencing, recovery, retries, DLQ, cancel).** Jobs survive worker
> crashes (the lease expires and another worker retries the job), zombie workers can't overwrite
> results, failures back off and end in the dead-letter queue, and jobs can be canceled and replayed.
> Workflows, cron, listing and stats arrive in later phases; see *Known limitations* (kept honest).

## Run it (one command)

```bash
docker compose up --build
```

No `.env` is needed: every setting has a default in `docker-compose.yml`. To override settings,
`cp .env.example .env` and edit it.

Check health:

```bash
curl -s localhost:8000/health
```

## Demo tenants

| Tenant | Weight | `X-API-Key` |
|---|---|---|
| alpha | 1 | `dk_alpha_7f3a9c2e51b84d60` |
| beta | 1 | `dk_beta_2c81e4f90a6d3b17` |
| gamma | 3 | `dk_gamma_94b0d6a3e7c25f18` |

These are **demo fixtures, not secrets**. They are stored in MongoDB as SHA-256 hashes, never in
plain text.

## Try it: one job end to end

```bash
curl -s -X POST localhost:8000/jobs -H 'X-API-Key: dk_alpha_7f3a9c2e51b84d60' \
  -H 'Content-Type: application/json' -d '{"type":"echo","payload":{"hello":"world"}}'
```

Copy the `id` from the reply, then:

```bash
curl -s localhost:8000/jobs/<id> -H 'X-API-Key: dk_alpha_7f3a9c2e51b84d60'
```

`status` becomes `succeeded` and `result` equals the payload, usually within a second.

Built-in job types: `echo` (returns the payload), `sleep` (`{"seconds": n}`), `fail` (always
fails; `{"permanent": true}` sends it straight to the dead-letter state), `flaky`
(`{"failure_rate": 0.5}`).

**Delivery guarantee for handler authors:** a handler runs *at least once* and *at most one result
is saved*. A worker that loses its lease (crash, freeze, network cut) may have started your
handler, and another worker will run it again. Make handlers idempotent.

## Cancel, dead-letter queue, replay

```bash
curl -s -X POST localhost:8000/jobs/<id>/cancel -H 'X-API-Key: dk_alpha_7f3a9c2e51b84d60'
curl -s localhost:8000/dlq -H 'X-API-Key: dk_alpha_7f3a9c2e51b84d60'            # ?limit=&cursor=
curl -s -X POST localhost:8000/dlq/<id>/replay -H 'X-API-Key: dk_alpha_7f3a9c2e51b84d60'
```

- Cancel: `pending` → `canceled` now (200); `running` → cancel requested, the worker stops it at its
  next heartbeat (202); already finished → 409.
- Replay: `dead` → `pending` with attempts reset; error history and fencing token are kept. A job
  that is not dead (including a second replay) → 409.

## Errors

Every error uses one shape: `{"error": {"code", "message", "details"}}`.
- 401 `unauthorized`: missing or wrong `X-API-Key`.
- 404 `not_found`: unknown id, invalid id, or another tenant's job (the three look identical).
- 422 `validation_error`: bad body; `details` lists each field problem.
- 503 `db_unavailable` with `Retry-After: 2`: MongoDB is unreachable. If the server was never
  reached (`details.reason` = `ServerSelectionTimeoutError`) nothing was created. If the connection
  dropped mid-request, the job may exist; until `Idempotency-Key` lands, check before retrying.

## Tests (real MongoDB, inside Docker)

```bash
docker compose run --rm --build tests      # or: make test
```

Tests use a separate `scheduler_test` database, so they never touch the demo data.

## Kill one worker on purpose (crash-recovery demo)

```bash
docker kill -s SIGKILL scheduler-worker-2
```

That worker may be idle. To kill **the worker running a given job**: its `worker_id` is
`<container hostname>-<suffix>`, and Docker accepts the hostname as a container id:

```bash
curl -s localhost:8000/jobs/<id> -H 'X-API-Key: dk_alpha_7f3a9c2e51b84d60'   # read "worker_id"
docker kill -s SIGKILL <the part of worker_id before the last dash>
```

With the default 30 s lease, another worker picks the job up about 30–32 s later (measured: 32 s),
with `attempts` and `fencing_token` both one higher. `docker compose up -d` brings the killed worker
back. `docker stop <same id>` instead sends SIGTERM: the worker gets up to 25 s to finish, then hands
the job back with the attempt refunded.

## Known limitations
- No `GET /jobs` list, schedules, workflows or stats endpoints yet.
- Claim contention: every claim writes the one fairness document, so concurrent claims are
  serialized. Correct under 50 concurrent claimers (20/20 rounds, no duplicates, no missing jobs),
  but at that load about 86% of claim transactions abort and retry (~85 claims/s). With 3
  workers contention should be far lower; that is measured in Phase 3, not assumed here.
- If a worker dies between finishing a job and marking its outcome delivered, the flag stays
  unmarked until replay or the Phase 4 repair loop. Harmless now (no job has children yet).
- No `Idempotency-Key` yet (Phase 3/4): retrying a `POST /jobs` after a 503 or a timeout may create
  a second job.
