# FairQueue: a distributed job scheduler (FastAPI + MongoDB)

> **Status: Phase 1 (walking skeleton).** You can submit a job with a demo key, a worker claims it
> fairly (one transaction), runs it and saves the result; `GET /jobs/{id}` reads it back. Leases
> expiring, cancel, DLQ endpoints, workflows and cron arrive in later phases; see *Known
> limitations* at the end (kept honest as we go).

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

## Known limitations
- Phase 1: only `POST /jobs` and `GET /jobs/{id}` exist. No list, cancel, DLQ, schedules,
  workflows or stats endpoints yet.
- An expired lease is not recovered yet (Phase 2): if a worker dies mid-job, that job stays
  `running`.
- No `Idempotency-Key` yet (Phase 3/4): retrying a `POST /jobs` after a 503 or a timeout may create
  a second job.
