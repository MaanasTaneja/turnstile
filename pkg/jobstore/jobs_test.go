package jobstore

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/MaanasTaneja/turnstile/pkg/postgres"
	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newJobTestStore connects to the test database and returns a Store plus the
// raw pool, so tests can set up and inspect rows directly.
func newJobTestStore(t *testing.T) (context.Context, *pgxpool.Pool, *Store) {
	t.Helper()
	db := postgres.NewTestDB(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return t.Context(), db.Pool, New(logger, db)
}

// testPool returns a pool name unique to this test, so ClaimJob only ever sees
// this test's jobs, and deletes every job in it when the test ends.
func testPool(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	name := fmt.Sprintf("test-%s-%d", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(ctx, `DELETE FROM jobs WHERE pool = $1`, name)
	})
	return name
}

// testJob describes a row to insert. Zero values get sensible defaults.
type testJob struct {
	pool        string
	status      string // default "queued"
	deadline    time.Time
	attempts    int
	maxAttempts int // default 3
	runAfter    time.Time
}

func insertJob(t *testing.T, ctx context.Context, pool *pgxpool.Pool, j testJob) string {
	t.Helper()
	if j.status == "" {
		j.status = "queued"
	}
	if j.maxAttempts == 0 {
		j.maxAttempts = 3
	}
	if j.deadline.IsZero() {
		j.deadline = time.Now()
	}
	if j.runAfter.IsZero() {
		j.runAfter = time.Now().Add(-time.Minute)
	}

	var startedAt *time.Time
	if j.status == "running" {
		now := time.Now()
		startedAt = &now
	}

	var id string
	err := pool.QueryRow(ctx, `
		INSERT INTO jobs (status, pool, deadline, attempts, max_attempts, run_after, started_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id`,
		j.status, j.pool, j.deadline, j.attempts, j.maxAttempts, j.runAfter, startedAt,
	).Scan(&id)
	if err != nil {
		t.Fatalf("insert %s job: %v", j.status, err)
	}
	return id
}

func TestJobStatusRoundTrip(t *testing.T) {
	cases := map[string]turnstilev1.Job_ProcessingStatus_Status{
		"queued":    turnstilev1.Job_ProcessingStatus_STATUS_QUEUED,
		"running":   turnstilev1.Job_ProcessingStatus_STATUS_RUNNING,
		"succeeded": turnstilev1.Job_ProcessingStatus_STATUS_SUCCEEDED,
		"failed":    turnstilev1.Job_ProcessingStatus_STATUS_FAILED,
	}
	for db, proto := range cases {
		got, err := jobStatusFromDB(db)
		if err != nil || got != proto {
			t.Errorf("jobStatusFromDB(%q) = %v, %v; want %v", db, got, err, proto)
		}
		back, err := jobStatusToDB(proto)
		if err != nil || back != db {
			t.Errorf("jobStatusToDB(%v) = %q, %v; want %q", proto, back, err, db)
		}
	}

	if _, err := jobStatusFromDB("cancelled"); err == nil {
		t.Error("jobStatusFromDB(\"cancelled\"): expected error")
	}
	if _, err := jobStatusToDB(turnstilev1.Job_ProcessingStatus_STATUS_UNSPECIFIED); err == nil {
		t.Error("jobStatusToDB(UNSPECIFIED): expected error")
	}
}

func TestScanJob(t *testing.T) {
	ctx, pool, _ := newJobTestStore(t)
	poolName := testPool(t, pool)

	deadline := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	key := fmt.Sprintf("scan-job-test-%d", time.Now().UnixNano())

	var id string
	err := pool.QueryRow(ctx, `
		INSERT INTO jobs (status, namespace, name, description, script, requirements, args,
		                  pool, timeout_seconds, max_attempts, idempotency_key, deadline)
		VALUES ('queued', 'acme', 'hello', 'says hi', 'print("hi")', '{requests==2.32.3}', '{--n,3}',
		        $1, 60, 5, $2, $3)
		RETURNING id`,
		poolName, key, deadline,
	).Scan(&id)
	if err != nil {
		t.Fatalf("insert job: %v", err)
	}

	job, err := scanJob(pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	if err != nil {
		t.Fatalf("scanJob: %v", err)
	}

	if job.GetUuid() != id {
		t.Errorf("uuid: got %q, want %q", job.GetUuid(), id)
	}
	if got := job.GetTenantMeta().GetNamespace(); got != "acme" {
		t.Errorf("namespace: got %q, want acme", got)
	}
	if job.GetMeta().GetName() != "hello" || job.GetMeta().GetDescription() != "says hi" {
		t.Errorf("meta: got %v", job.GetMeta())
	}
	spec := job.GetSpec()
	if spec.GetScript() != `print("hi")` {
		t.Errorf("script: got %q", spec.GetScript())
	}
	if len(spec.GetRequirements()) != 1 || spec.GetRequirements()[0] != "requests==2.32.3" {
		t.Errorf("requirements: got %v", spec.GetRequirements())
	}
	if len(spec.GetArgs()) != 2 || spec.GetArgs()[0] != "--n" || spec.GetArgs()[1] != "3" {
		t.Errorf("args: got %v", spec.GetArgs())
	}
	if spec.GetPool() != poolName || spec.GetTimeoutSeconds() != 60 || spec.GetMaxAttempts() != 5 {
		t.Errorf("spec: got pool %q timeout %d max_attempts %d", spec.GetPool(), spec.GetTimeoutSeconds(), spec.GetMaxAttempts())
	}
	if spec.GetIdempotencyKey() != key {
		t.Errorf("idempotency key: got %q, want %q", spec.GetIdempotencyKey(), key)
	}

	ps := job.GetProcessingStatus()
	if ps.GetStatus() != turnstilev1.Job_ProcessingStatus_STATUS_QUEUED {
		t.Errorf("status: got %v", ps.GetStatus())
	}
	if !ps.GetDeadline().AsTime().Equal(deadline) {
		t.Errorf("deadline: got %v, want %v", ps.GetDeadline().AsTime(), deadline)
	}
	// Nullable columns that are NULL on a fresh queued job.
	if ps.GetExitCode() != 0 {
		t.Errorf("exit code: got %d, want 0 for NULL", ps.GetExitCode())
	}
	if ps.GetStartTime() != nil || ps.GetCompletionTime() != nil {
		t.Errorf("start/completion time: want nil, got %v / %v", ps.GetStartTime(), ps.GetCompletionTime())
	}
	if job.GetMeta().GetCreateTime() == nil || job.GetMeta().GetUpdateTime() == nil {
		t.Error("create/update time: want set")
	}
}

func TestScanJobNullIdempotencyKey(t *testing.T) {
	ctx, pool, _ := newJobTestStore(t)
	poolName := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: poolName})

	job, err := scanJob(pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	if err != nil {
		t.Fatalf("scanJob: %v", err)
	}
	if got := job.GetSpec().GetIdempotencyKey(); got != "" {
		t.Errorf("idempotency key: got %q, want empty for NULL", got)
	}
}

func TestHelpers(t *testing.T) {
	s := "x"
	if derefString(nil) != "" || derefString(&s) != "x" {
		t.Error("derefString")
	}
	n := int32(7)
	if derefInt32(nil) != 0 || derefInt32(&n) != 7 {
		t.Error("derefInt32")
	}
	now := time.Now()
	if optionalTimestamp(nil) != nil || !optionalTimestamp(&now).AsTime().Equal(now) {
		t.Error("optionalTimestamp")
	}
	if got := nonNil(nil); got == nil || len(got) != 0 {
		t.Errorf("nonNil(nil) = %#v, want empty non-nil slice", got)
	}
	if got := nonNil([]string{"a"}); len(got) != 1 || got[0] != "a" {
		t.Errorf("nonNil([a]) = %v", got)
	}
}
