package jobstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

func newJobTestStore(t *testing.T) (context.Context, *pgxpool.Pool, *PostgresStore) {
	t.Helper()

	databaseURL := os.Getenv("TURNSTILE_TEST_DATABASE_URL")
	if databaseURL == "" {
		databaseURL = "postgres://maanas:maanas@localhost:5432/turnstile?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		cancel()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		pool.Close()
		cancel()
	})

	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return ctx, pool, New(logger, pool)
}

func TestClaimJob(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)

	var queuedJobs int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE status = 'queued'`).Scan(&queuedJobs); err != nil {
		t.Fatalf("count queued jobs: %v", err)
	}
	if queuedJobs != 0 {
		t.Skipf("database contains %d queued job(s); refusing to claim non-test work", queuedJobs)
	}

	var jobID string
	err := pool.QueryRow(
		ctx,
		`
		INSERT INTO jobs (status, idempotency_key)
		VALUES ('queued', $1)
		RETURNING id
		`,
		fmt.Sprintf("claim-job-test-%d", time.Now().UnixNano()),
	).Scan(&jobID)
	if err != nil {
		t.Fatalf("create queued job: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE id = $1`, jobID)
	})

	const claimant = "jobs-test-worker"
	job, err := store.ClaimJob(ctx, claimant, 3)
	if err != nil {
		t.Fatalf("claim job: %v", err)
	}
	if job == nil {
		t.Fatal("expected claimed job, got nil")
	}
	if job.GetUuid() != jobID {
		t.Errorf("job id: got %s, want %s", job.GetUuid(), jobID)
	}
	if got := job.GetProcessingStatus().GetStatus(); got != turnstilev1.Job_ProcessingStatus_STATUS_RUNNING {
		t.Errorf("status: got %s, want %s", got, turnstilev1.Job_ProcessingStatus_STATUS_RUNNING)
	}

	var status, lockedBy string
	var attempts int
	var hasLease bool
	err = pool.QueryRow(
		ctx,
		`
		SELECT status, attempts, locked_by, lease_expires_at IS NOT NULL
		FROM jobs
		WHERE id = $1
		`,
		jobID,
	).Scan(&status, &attempts, &lockedBy, &hasLease)
	if err != nil {
		t.Fatalf("read claimed job: %v", err)
	}
	if status != "running" {
		t.Errorf("database status: got %q, want %q", status, "running")
	}
	if attempts != 1 {
		t.Errorf("attempts: got %d, want 1", attempts)
	}
	if lockedBy != claimant {
		t.Errorf("locked_by: got %q, want %q", lockedBy, claimant)
	}
	if !hasLease {
		t.Error("expected claimed job to have a lease")
	}
}

func TestMarkJobFailed(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	var jobID string
	err := pool.QueryRow(
		ctx,
		`
		INSERT INTO jobs (
			status,
			idempotency_key,
			attempts,
			locked_by,
			lease_expires_at
		)
		VALUES ('running', $1, 1, 'jobs-test-worker', NOW() + INTERVAL '5 minutes')
		RETURNING id
		`,
		fmt.Sprintf("fail-job-test-%d", time.Now().UnixNano()),
	).Scan(&jobID)
	if err != nil {
		t.Fatalf("create running job: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE id = $1`, jobID)
	})

	job := &turnstilev1.Job{
		Uuid: jobID,
		ProcessingStatus: &turnstilev1.Job_ProcessingStatus{
			Status: turnstilev1.Job_ProcessingStatus_STATUS_RUNNING,
		},
	}
	wantMessage := "script exited unsuccessfully"
	if err := store.MarkJobFailed(ctx, job, errors.New(wantMessage)); err != nil {
		t.Fatalf("mark job failed: %v", err)
	}

	var status, message string
	var completed bool
	var lockCleared, leaseCleared bool
	err = pool.QueryRow(
		ctx,
		`
		SELECT
			status,
			error_message,
			completed_at IS NOT NULL,
			locked_by IS NULL,
			lease_expires_at IS NULL
		FROM jobs
		WHERE id = $1
		`,
		jobID,
	).Scan(&status, &message, &completed, &lockCleared, &leaseCleared)
	if err != nil {
		t.Fatalf("read failed job: %v", err)
	}
	if status != "failed" {
		t.Errorf("status: got %q, want %q", status, "failed")
	}
	if message != wantMessage {
		t.Errorf("error message: got %q, want %q", message, wantMessage)
	}
	if !completed {
		t.Error("expected completed_at to be set")
	}
	if !lockCleared || !leaseCleared {
		t.Error("expected lock and lease to be cleared")
	}
}
