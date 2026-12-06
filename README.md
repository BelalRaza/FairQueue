# FairQueue: a distributed job scheduler (FastAPI + MongoDB)

> **Status: Phase 0 (foundation).** The stack, seed and health check work. Job features arrive in
> later phases; see *Known limitations* at the end (kept honest as we go).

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
- Phase 0 only: no job endpoints yet.
