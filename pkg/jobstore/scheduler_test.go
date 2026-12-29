package jobstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

// jobRow is what the scheduler tests read back to check a job's state.
type jobRow struct {
	status         string
	attempts       int
	exitCode       *int32
	stdout, stderr string
	errorMessage   string
	started        bool
	completed      bool
	runAfterFuture bool
}

func readJob(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string) jobRow {
	t.Helper()
	var r jobRow
	err := pool.QueryRow(ctx, `
		SELECT status, attempts, exit_code, stdout, stderr, error_message,
		       started_at IS NOT NULL, completed_at IS NOT NULL, run_after > NOW()
		FROM jobs WHERE id = $1`, id,
	).Scan(&r.status, &r.attempts, &r.exitCode, &r.stdout, &r.stderr, &r.errorMessage,
		&r.started, &r.completed, &r.runAfterFuture)
	if err != nil {
		t.Fatalf("read job %s: %v", id, err)
	}
	return r
}

// ---------- ClaimJob ----------

func TestClaimJobEarliestDeadlineFirst(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)

	now := time.Now()
	late := insertJob(t, ctx, pool, testJob{pool: p, deadline: now.Add(-time.Minute)})
	early := insertJob(t, ctx, pool, testJob{pool: p, deadline: now.Add(-time.Hour)})

	job, err := store.ClaimJob(ctx, p)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if job == nil || job.GetUuid() != early {
		t.Fatalf("claimed %v, want the earliest-deadline job %s", job.GetUuid(), early)
	}
	if got := job.GetProcessingStatus().GetStatus(); got != turnstilev1.Job_ProcessingStatus_STATUS_RUNNING {
		t.Errorf("returned status: got %v, want RUNNING", got)
	}
	if job.GetProcessingStatus().GetStartTime() == nil {
		t.Error("returned start time: want set")
	}

	r := readJob(t, ctx, pool, early)
	if r.status != "running" || !r.started {
		t.Errorf("db row: got status %q started %v, want running/started", r.status, r.started)
	}
	if r.attempts != 0 {
		t.Errorf("attempts: got %d, want 0 (claiming must not count an attempt)", r.attempts)
	}
	if r := readJob(t, ctx, pool, late); r.status != "queued" {
		t.Errorf("later job: got %q, want still queued", r.status)
	}
}

func TestClaimJobEmptyQueue(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)

	job, err := store.ClaimJob(ctx, p)
	if err != nil || job != nil {
		t.Fatalf("claim on empty pool: got %v, %v; want nil, nil", job, err)
	}
}

func TestClaimJobOnlyQueuedJobsInItsPool(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	other := testPool(t, pool)

	insertJob(t, ctx, pool, testJob{pool: other})                                  // wrong pool
	insertJob(t, ctx, pool, testJob{pool: p, status: "running"})                   // not queued
	insertJob(t, ctx, pool, testJob{pool: p, runAfter: time.Now().Add(time.Hour)}) // backing off

	job, err := store.ClaimJob(ctx, p)
	if err != nil || job != nil {
		t.Fatalf("claim: got %v, %v; want nil, nil (no claimable job in pool)", job, err)
	}
}

func TestClaimJobConcurrentClaimsNeverShareAJob(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)

	const n = 10
	want := map[string]bool{}
	for range n {
		want[insertJob(t, ctx, pool, testJob{pool: p})] = true
	}

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		claimed = map[string]int{}
		errs    []error
	)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job, err := store.ClaimJob(ctx, p)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if job != nil {
				claimed[job.GetUuid()]++
			}
		}()
	}
	wg.Wait()

	for _, err := range errs {
		t.Errorf("claim: %v", err)
	}
	for id, count := range claimed {
		if count > 1 {
			t.Errorf("job %s claimed %d times", id, count)
		}
		if !want[id] {
			t.Errorf("claimed unexpected job %s", id)
		}
	}
	if len(claimed) != n {
		t.Errorf("claimed %d distinct jobs, want %d", len(claimed), n)
	}

	if job, err := store.ClaimJob(ctx, p); err != nil || job != nil {
		t.Errorf("claim after all taken: got %v, %v; want nil, nil", job, err)
	}
}

// ---------- MarkJobSucceeded ----------

func TestMarkJobSucceeded(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: p, status: "running"})

	if err := store.MarkJobSucceeded(ctx, id, 0, "hello\n", "warn\n"); err != nil {
		t.Fatalf("mark succeeded: %v", err)
	}

	r := readJob(t, ctx, pool, id)
	if r.status != "succeeded" || !r.completed {
		t.Errorf("got status %q completed %v, want succeeded/completed", r.status, r.completed)
	}
	if r.exitCode == nil || *r.exitCode != 0 {
		t.Errorf("exit code: got %v, want 0", r.exitCode)
	}
	if r.stdout != "hello\n" || r.stderr != "warn\n" {
		t.Errorf("output: got stdout %q stderr %q", r.stdout, r.stderr)
	}
}

func TestMarkJobSucceededNotRunning(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: p}) // queued, not running

	if err := store.MarkJobSucceeded(ctx, id, 0, "", ""); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("got %v, want ErrJobNotFound", err)
	}
	if r := readJob(t, ctx, pool, id); r.status != "queued" {
		t.Errorf("status: got %q, want unchanged queued", r.status)
	}
}

// ---------- MarkJobFailed ----------

func TestMarkJobFailedNotRetryable(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: p, status: "running"})

	requeued, err := store.MarkJobFailed(ctx, id, "exit code 1", 1, "Traceback...", "partial out", false)
	if err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	if requeued {
		t.Error("requeued: got true, want false for a script failure")
	}

	r := readJob(t, ctx, pool, id)
	if r.status != "failed" || !r.completed {
		t.Errorf("got status %q completed %v, want failed/completed", r.status, r.completed)
	}
	if r.attempts != 1 {
		t.Errorf("attempts: got %d, want 1", r.attempts)
	}
	if r.errorMessage != "exit code 1" {
		t.Errorf("error message: got %q", r.errorMessage)
	}
	if r.exitCode == nil || *r.exitCode != 1 {
		t.Errorf("exit code: got %v, want 1", r.exitCode)
	}
	if r.stdout != "partial out" || r.stderr != "Traceback..." {
		t.Errorf("output: got stdout %q stderr %q", r.stdout, r.stderr)
	}
}

func TestMarkJobFailedRetryableRequeues(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: p, status: "running", maxAttempts: 3})

	requeued, err := store.MarkJobFailed(ctx, id, "pip install failed", 0, "", "", true)
	if err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	if !requeued {
		t.Fatal("requeued: got false, want true (attempts remain)")
	}

	r := readJob(t, ctx, pool, id)
	if r.status != "queued" {
		t.Errorf("status: got %q, want queued", r.status)
	}
	if r.attempts != 1 {
		t.Errorf("attempts: got %d, want 1", r.attempts)
	}
	if r.started || r.completed {
		t.Errorf("started %v completed %v, want both cleared for a requeued job", r.started, r.completed)
	}
	if !r.runAfterFuture {
		t.Error("run_after: want in the future (backoff)")
	}
	if r.errorMessage != "pip install failed" {
		t.Errorf("error message: got %q", r.errorMessage)
	}

	// Backing off: not claimable yet.
	if job, err := store.ClaimJob(ctx, p); err != nil || job != nil {
		t.Errorf("claim during backoff: got %v, %v; want nil, nil", job, err)
	}
}

func TestMarkJobFailedRetryableUntilOutOfAttempts(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: p, status: "running", maxAttempts: 3})

	for attempt := 1; attempt <= 3; attempt++ {
		requeued, err := store.MarkJobFailed(ctx, id, "venv failed", 0, "", "", true)
		if err != nil {
			t.Fatalf("attempt %d: mark failed: %v", attempt, err)
		}
		wantRequeued := attempt < 3
		if requeued != wantRequeued {
			t.Fatalf("attempt %d: requeued %v, want %v", attempt, requeued, wantRequeued)
		}
		if wantRequeued {
			// Simulate the scheduler claiming it again after the backoff.
			if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'running', started_at = NOW() WHERE id = $1`, id); err != nil {
				t.Fatalf("attempt %d: re-run job: %v", attempt, err)
			}
		}
	}

	r := readJob(t, ctx, pool, id)
	if r.status != "failed" || !r.completed {
		t.Errorf("got status %q completed %v, want failed/completed", r.status, r.completed)
	}
	if r.attempts != 3 {
		t.Errorf("attempts: got %d, want 3", r.attempts)
	}
}

func TestMarkJobFailedNotRunning(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)
	id := insertJob(t, ctx, pool, testJob{pool: p}) // queued

	if _, err := store.MarkJobFailed(ctx, id, "x", 1, "", "", false); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("got %v, want ErrJobNotFound", err)
	}
}

// ---------- RequeueStrandedJobs ----------

func TestRequeueStrandedJobs(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	p := testPool(t, pool)

	stranded := insertJob(t, ctx, pool, testJob{pool: p, status: "running", attempts: 1})
	queued := insertJob(t, ctx, pool, testJob{pool: p})

	n, err := store.RequeueStrandedJobs(ctx)
	if err != nil {
		t.Fatalf("requeue stranded: %v", err)
	}
	if n < 1 {
		t.Errorf("requeued %d jobs, want at least 1", n)
	}

	r := readJob(t, ctx, pool, stranded)
	if r.status != "queued" || r.started {
		t.Errorf("stranded job: got status %q started %v, want queued/not started", r.status, r.started)
	}
	if r.attempts != 1 {
		t.Errorf("attempts: got %d, want 1 (requeueing a stranded job is not an attempt)", r.attempts)
	}
	if r := readJob(t, ctx, pool, queued); r.status != "queued" {
		t.Errorf("queued job: got %q, want unchanged", r.status)
	}

	// It is claimable again.
	job, err := store.ClaimJob(ctx, p)
	if err != nil || job == nil {
		t.Fatalf("claim after requeue: got %v, %v", job, err)
	}
}
