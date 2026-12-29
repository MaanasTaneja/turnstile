# Turnstile repository guide

## What this is

Turnstile runs user-submitted Python scripts on a pool of workers, a few at a time, in fair order.

```text
turnstilectl -> controlplane (gRPC JobService) -> PostgreSQL <- jobscheduler -> python venv
```

- `services/controlplane` serves the `JobService` CRUD API. On create it validates the spec, stamps a virtual-clock deadline, and inserts a `queued` job. It never runs scripts.
- `services/jobscheduler` claims the queued job with the earliest deadline, prepares its venv, runs the script, and records the result. A producer claims jobs into a channel and N workers run them; claim only when a worker slot is free so claimed jobs do not sit waiting. Only one scheduler runs at a time (v1); on startup it requeues jobs left `running` by a previous run.
- `services/turnstilectl` is the CLI client.
- The control plane and scheduler never call each other. They coordinate only through rows in PostgreSQL.

The lifecycle is `QUEUED -> RUNNING -> SUCCEEDED | FAILED`.

## Layout

- `proto/turnstile/v1`: the API contract (`common.proto`, `job.proto`) and generated Go. Never hand-edit generated files.
- `pkg/jobstore`: PostgreSQL access: raw SQL, transactions, claiming, completion.
- `pkg/virtualclock` (planned): pure deadline calculation used by the control plane.
- `services/<name>/main.go`: config, dependency wiring, signals, startup and shutdown only.
- `migrations/`: explicit SQL migrations, mounted into the compose Postgres.

Services may import `pkg/`; `pkg/` must never import `services/`.

## Invariants

- Claim with `FOR UPDATE SKIP LOCKED` so two worker threads never take the same job.
- Only one scheduler runs at a time. There are no leases; stranded `running` jobs are requeued when the scheduler starts, without counting an attempt.
- `attempts` counts scheduler-side failures and is incremented when a run fails, not when it is claimed. Retry only infrastructure failures (venv, pip, starting Python); a non-zero exit or timeout fails the job at once.
- The deadline is set by the server, never accepted from the client.
- Run scripts with `exec.CommandContext` and an argument slice, never a shell-built command, with a bounded timeout.
- Map validation, not-found, and conflict errors to proper gRPC status codes at the server boundary.

## Protobuf workflow

Field numbers are permanent. Never reuse a removed number or name; reserve both. After editing a proto, regenerate from the repo root:

```sh
protoc -I proto \
  --go_out=proto --go_opt=paths=source_relative \
  --go-grpc_out=proto --go-grpc_opt=paths=source_relative \
  turnstile/v1/common.proto turnstile/v1/job.proto
```

## Development

- `docker compose up -d` starts PostgreSQL with the migrations applied (database `turnstile`).
- `gofmt` handwritten files; run `go build ./...`, `go vet ./...` and `go test ./...` before handoff. `pkg/jobstore` tests need the compose database running.
- In restricted environments use `GOCACHE=/tmp/turnstile-go-build-cache`.
- The project's code is written by hand by its owner. Agents should explain, review, and do mechanical cleanup, and ask before implementing features.
