# Turnstile

Turnstile runs Python scripts in the cloud for you: submit a script and its requirements, and a pool of workers runs it a few at a time, in fair order, and keeps the result.

> **Status:** early scaffold. The API, layout, and job queue foundations are in place; most handlers and the script runner are still stubs. See [Roadmap](#roadmap).

## How it works

```text
turnstilectl ──gRPC──> controlplane ──> PostgreSQL <── jobscheduler ──> python venv
```

| Component | Role |
|---|---|
| `turnstilectl` | CLI. Submits scripts and reads job status. |
| `controlplane` | gRPC `JobService`. Validates submissions, stamps each job with a virtual-clock deadline, stores it as `queued`. Never runs code. |
| `jobscheduler` | Claims the queued job with the earliest deadline, prepares a venv for its requirements, runs the script, records the result. Runs N scripts concurrently. |
| PostgreSQL | The only thing the control plane and scheduler share. Jobs are claimed with `FOR UPDATE SKIP LOCKED`, so the scheduler's worker threads never take the same job. |

A job moves through `QUEUED → RUNNING → SUCCEEDED | FAILED`.

- **One scheduler at a time (v1).** If it stops mid-job, the job is left `running`; the next time the scheduler starts it puts those jobs back in the queue. This does not count as a failed attempt.
- **Retries are for our failures, not yours.** If the scheduler fails to set up the job (venv, `pip install`, starting Python), the job is retried with a backoff, up to its attempt limit. If your script exits non-zero or hits its timeout, the job fails straight away.

## Repository layout

```text
proto/turnstile/v1/      API contract (common.proto, job.proto) + generated Go
pkg/jobstore/            PostgreSQL access: claiming, completion, CRUD
pkg/virtualclock/        deadline calculation for fair scheduling
services/controlplane/   gRPC server (main.go + server/)
services/jobscheduler/   claim loop, worker pool, Python toolchain provisioning
services/turnstilectl/   CLI
migrations/              SQL schema, applied by docker compose
```

## Getting started

Requirements: Go 1.26+, Docker, and (to change the API) `protoc` with `protoc-gen-go` and `protoc-gen-go-grpc`.

```sh
# start PostgreSQL with the schema applied
docker compose up -d

# run the control plane (listens on :50052)
go run ./services/controlplane

# run a scheduler with 4 concurrent workers
go run ./services/jobscheduler -concurrency 4

# submit a script and check on it
go run ./services/turnstilectl submit -f hello.py -r requirements.txt
go run ./services/turnstilectl get -uuid <job-uuid>
```

### Configuration

| Variable | Default | Used by |
|---|---|---|
| `TURNSTILE_GRPC_ADDRESS` | `:50052` | controlplane |
| `TURNSTILE_GRPC_ENDPOINT` | `localhost:50052` | turnstilectl |
| `TURNSTILE_POSTGRES_DB` | PostgreSQL connection URL; defaults to the local compose database (`turnstile` on port 5432) | controlplane, jobscheduler |
| `TURNSTILE_TEST_DATABASE_URL` | same as above | `pkg/jobstore` tests |
| `TURNSTILE_POSTGRES_PORT` | `5432` | docker compose |

## Development

```sh
go build ./...
go vet ./...
go test ./...        # pkg/jobstore tests need `docker compose up -d`
```

After editing a `.proto` file, regenerate the Go code:

```sh
protoc -I proto \
  --go_out=proto --go_opt=paths=source_relative \
  --go-grpc_out=proto --go-grpc_opt=paths=source_relative \
  turnstile/v1/common.proto turnstile/v1/job.proto
```

## Roadmap

1. **MVP:** store job specs, implement `CreateJob`/`GetJob`, run scripts in `runJob`, record stdout/stderr and exit codes, requeue stranded jobs on scheduler start.
2. **Worker pool:** producer/consumer channel with a per-scheduler concurrency limit.
3. **Multi-tenancy:** per-tenant concurrency quotas and named pools (e.g. `default`, `heavy`).
4. **Fair scheduling:** virtual-clock deadlines so busy tenants can't starve quiet ones.
5. **Cron schedules** for recurring jobs.
6. **Sandboxing:** run each script in an isolated container with CPU and memory limits.

## History

Turnstile grew out of **Replay**, a video shot-parsing service. That code lives on the [`replay-archive`](../../tree/replay-archive) branch.
