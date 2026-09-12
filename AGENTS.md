# Replay repository guide

## Project state and sources of truth

Replay is an early Go/gRPC scaffold for asynchronous video shot parsing. The intended architecture is documented in `replay-architecture-implementation-guide.pdf`; its editable source is `docs/replay-architecture-implementation-guide.html`. Read that guide before making cross-package or data-model changes.

Treat the checked-in code as the truth about what exists today and the architecture guide as the target design. Do not assume the scaffold already implements the guide. In particular, the current proto uses some draft names that differ from the guide (for example `DONE`/`UPLOADED` and `ListAllScenes` instead of `SUCCEEDED`/`READY` and `ListShots`). Resolve such differences deliberately in `v1/proto/replay.proto`, then regenerate the Go bindings.

The repository is currently incomplete. Some `.go` files are zero-byte placeholders, so a full `go test ./...` fails until those files have valid package declarations and implementations. Do not hide this baseline condition or claim the whole repository passes when it does not.

## Intended system

The data flow is:

```text
replayctl -> gRPC API -> PostgreSQL <- worker -> parser
                    \-> blob/object storage
```

- `cmd/replayctl` is a short-lived client. It reads a local video, streams it to the API, starts parsing, polls the job, and prints ordered shots.
- `cmd/api` owns public gRPC transport, validation, upload handling, job creation/reuse, and result reads.
- `cmd/worker` claims queued jobs, invokes a parser, and records success or failure.
- API and worker are independent processes with separate PostgreSQL pools connected to the same database. They coordinate through durable rows; they do not call one another.
- The parser converts one durable video source into validated shot boundaries. It does not know about gRPC, SQL, polling, or CLI behavior.

The lifecycle is `QUEUED -> RUNNING -> SUCCEEDED` or `FAILED`. Later reliability work may reclaim expired leases. Completing a job and inserting all of its shots must be one transaction.

## Package ownership

- `v1/proto/replay.proto`: public API contract—services, messages, fields, and enums.
- `v1/gen`: generated protobuf and gRPC Go code. Never hand-edit these files.
- `internal/server`: gRPC handlers, request validation, proto conversion, status-code mapping, and the narrow API-side store/blob interfaces. No raw SQL or worker loop.
- `internal/store`: one `store.Postgres` implementation, raw SQL, transactions, and row scanning. Split video, job, and shot operations into files in this package as they grow.
- `internal/worker`: cancellation-aware claim/parse/complete loop and narrow worker-side interfaces. No listener or public RPC implementation.
- `internal/parser`: deterministic fake parser first; external executable parser later. Parser implementations do not write to the database.
- `internal/model`: private domain types only after persistence/worker fields genuinely diverge from the public protobuf shapes. Use generated `replayv1` resource types initially.
- `cmd/*/main.go`: configuration, dependency construction, signals, startup, shutdown, and exit handling only. Keep SQL, state rules, parsing, and proto conversion out of `main`.

`cmd` packages may import `internal` packages; `internal` packages must never import `cmd`. Keep this as one Go module and avoid import cycles.

## Architectural invariants

- `UploadVideo` is client-streaming: metadata must arrive first, followed by chunks. Stream bytes onward instead of buffering the entire file. Verify declared size and SHA-256, persist the durable `Video`, and return it; do not add a separate registration RPC.
- Keep blob storage behind a narrow server-owned interface. SQL records the durable `storage_uri`; the worker reopens that object for parsing.
- Keep API and worker store interfaces small and consumer-owned. A single `*store.Postgres` may satisfy both implicitly.
- A shot belongs to the exact producing `job_id`, with a unique `ordinal`. Do not duplicate `video_id` on shots. Always query shots with `ORDER BY ordinal`.
- Video-oriented shot lookup must choose the latest successful equivalent job and return that selected `job_id` with the shots so provenance remains visible.
- Job creation should eventually support both request idempotency and result reuse by video SHA-256, parser version, and settings hash.
- Claim work atomically with row locking (`FOR UPDATE SKIP LOCKED`) so multiple workers cannot take the same queued job.
- Insert shots and transition the owned running job to success in one transaction. Lease ownership checks must prevent stale workers from completing reassigned jobs.
- Map expected validation, not-found, conflict, and persistence failures to appropriate gRPC status codes at the server boundary.
- For the future executable parser, use `exec.CommandContext` with an argument slice, never a shell-built command, and validate every returned boundary before committing it.

## Protobuf workflow

Field numbers are permanent wire identities. Never reuse a removed field number or name; reserve both. Prefer backward-compatible additions and operation/resource names rather than client/server-specific message names.

After editing `v1/proto/replay.proto`, regenerate both checked-in outputs from the repository root:

```sh
protoc \
  -I v1/proto \
  --go_out=v1/gen \
  --go_opt=paths=source_relative \
  --go-grpc_out=v1/gen \
  --go-grpc_opt=paths=source_relative \
  replay.proto
```

`protoc-gen-go` and `protoc-gen-go-grpc` must be available on `PATH`. Review the proto and both generated files together; never patch generated code to compensate for a contract mistake.

## Implementation order

Prefer small, end-to-end milestones:

1. Finalize the first proto and make one unary `InitiateParse` call work with in-memory state.
2. Add PostgreSQL, an explicit initial migration, and durable video/job CRUD.
3. Add metadata-first streaming upload and durable blob storage with size/hash verification.
4. Add atomic job claiming, a deterministic fake parser, cancellation-aware polling, transactional completion/failure, and result polling from the CLI.
5. Add idempotency, result reuse, leases, retries, timeouts, and PostgreSQL integration tests.
6. Add the real executable parser and object storage needed for separately deployed processes.

Do not pull later-milestone complexity into an earlier boundary unless the task requires it.

## Development and verification

- Format handwritten Go files with `gofmt`; do not format or manually alter generated bindings.
- Run focused package tests while iterating, then run `go test ./...` before handoff when the tree is expected to build.
- Run `go vet ./...` for nontrivial Go changes.
- In restricted environments where the default Go cache is not writable, use `GOCACHE=/tmp/replay-go-build-cache go test ./...` (and the same prefix for `go vet`).
- Add unit tests beside packages. Prefer fakes for server/worker orchestration and disposable PostgreSQL for transaction, locking, and query integration tests.
- Make polling sleeps cancellation-aware, give external work bounded contexts, preserve error causes, and test both success and failure state transitions.
- Do not edit architecture PDFs directly. If an architectural decision changes, update the HTML source and regenerate the PDF so documentation and code stay aligned.

Before handing off, report exactly what was validated and any remaining failures caused by the incomplete scaffold or unavailable local services/tools.
