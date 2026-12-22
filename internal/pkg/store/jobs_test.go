package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
	"github.com/jackc/pgx/v5/pgxpool"
)

func newJobTestStore(t *testing.T) (context.Context, *pgxpool.Pool, *PostgresStore) {
	t.Helper()

	databaseURL := os.Getenv("REPLAY_TEST_DATABASE_URL")
	if databaseURL == "" {
		databaseURL = "postgres://maanas:maanas@localhost:5432/replay?sslmode=disable"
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

func insertJobTestVideo(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int64 {
	t.Helper()

	var videoID int64
	err := pool.QueryRow(
		ctx,
		`
		INSERT INTO videos (
			storage_uri,
			status,
			original_filename,
			content_type,
			stored_bytes,
			sha256
		)
		VALUES ($1, 'uploaded', 'job-test.mp4', 'video/mp4', 123, $2)
		RETURNING id
		`,
		fmt.Sprintf("test://job-video/%d", time.Now().UnixNano()),
		fmt.Sprintf("job-test-sha-%d", time.Now().UnixNano()),
	).Scan(&videoID)
	if err != nil {
		t.Fatalf("create test video: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM videos WHERE id = $1`, videoID)
	})

	return videoID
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

	videoID := insertJobTestVideo(t, ctx, pool)

	var jobID int64
	err := pool.QueryRow(
		ctx,
		`
		INSERT INTO jobs (
			video_id,
			status,
			idempotency_key,
			parser_version,
			settings_hash
		)
		VALUES ($1, 'queued', $2, 'test-parser', 'test-settings')
		RETURNING id
		`,
		videoID,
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
	job, err := store.ClaimJob(ctx, "test-parser", claimant, 3)
	if err != nil {
		t.Fatalf("claim job: %v", err)
	}
	if job == nil {
		t.Fatal("expected claimed job, got nil")
	}
	if job.GetJobId() != jobID {
		t.Errorf("job id: got %d, want %d", job.GetJobId(), jobID)
	}
	if job.GetVideoId() != videoID {
		t.Errorf("video id: got %d, want %d", job.GetVideoId(), videoID)
	}
	if job.GetStatus() != replayv1.JobStatus_JOB_STATUS_RUNNING {
		t.Errorf("status: got %s, want %s", job.GetStatus(), replayv1.JobStatus_JOB_STATUS_RUNNING)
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
	videoID := insertJobTestVideo(t, ctx, pool)

	var jobID int64
	err := pool.QueryRow(
		ctx,
		`
		INSERT INTO jobs (
			video_id,
			status,
			idempotency_key,
			parser_version,
			settings_hash,
			attempts,
			locked_by,
			lease_expires_at
		)
		VALUES ($1, 'running', $2, 'test-parser', 'test-settings', 1, 'jobs-test-worker', NOW() + INTERVAL '5 minutes')
		RETURNING id
		`,
		videoID,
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

	job := &replayv1.Job{JobId: jobID, VideoId: videoID, Status: replayv1.JobStatus_JOB_STATUS_RUNNING}
	wantMessage := "parser exited unsuccessfully"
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

func TestFindOrCreateParseJob(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	videoID := insertJobTestVideo(t, ctx, pool)
	idempotencyKey := fmt.Sprintf("find-create-job-test-%d", time.Now().UnixNano())

	first, err := store.FindOrCreateParseJob(
		ctx,
		videoID,
		idempotencyKey,
		"test-parser",
		"test-settings",
	)
	if err != nil {
		t.Fatalf("create parse job: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE id = $1`, first.GetJobId())
	})

	if first.GetVideoId() != videoID {
		t.Errorf("video id: got %d, want %d", first.GetVideoId(), videoID)
	}
	if first.GetStatus() != replayv1.JobStatus_JOB_STATUS_QUEUED {
		t.Errorf("status: got %s, want %s", first.GetStatus(), replayv1.JobStatus_JOB_STATUS_QUEUED)
	}

	second, err := store.FindOrCreateParseJob(
		ctx,
		videoID,
		idempotencyKey,
		"test-parser",
		"test-settings",
	)
	if err != nil {
		t.Fatalf("find existing parse job: %v", err)
	}

	if second.GetJobId() != first.GetJobId() {
		t.Errorf("job id: got %d, want %d", second.GetJobId(), first.GetJobId())
	}

	var count int
	if err := pool.QueryRow(
		ctx,
		`SELECT COUNT(*) FROM jobs WHERE idempotency_key = $1`,
		idempotencyKey,
	).Scan(&count); err != nil {
		t.Fatalf("count idempotent jobs: %v", err)
	}
	if count != 1 {
		t.Errorf("job count: got %d, want 1", count)
	}
}

func TestGetJobByID(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	videoID := insertJobTestVideo(t, ctx, pool)

	created, err := store.FindOrCreateParseJob(
		ctx,
		videoID,
		fmt.Sprintf("get-job-test-%d", time.Now().UnixNano()),
		"test-parser",
		"test-settings",
	)
	if err != nil {
		t.Fatalf("create parse job: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE id = $1`, created.GetJobId())
	})

	got, err := store.GetJobByID(ctx, created.GetJobId())
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got == nil {
		t.Fatal("expected job, got nil")
	}
	if got.GetJobId() != created.GetJobId() {
		t.Errorf("job id: got %d, want %d", got.GetJobId(), created.GetJobId())
	}
	if got.GetVideoId() != videoID {
		t.Errorf("video id: got %d, want %d", got.GetVideoId(), videoID)
	}
	if got.GetStatus() != replayv1.JobStatus_JOB_STATUS_QUEUED {
		t.Errorf("status: got %s, want %s", got.GetStatus(), replayv1.JobStatus_JOB_STATUS_QUEUED)
	}
}

func TestFindLatestSuccessfulJob(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	videoID := insertJobTestVideo(t, ctx, pool)
	baseKey := fmt.Sprintf("latest-job-test-%d", time.Now().UnixNano())

	var olderJobID int64
	if err := pool.QueryRow(
		ctx,
		`
		INSERT INTO jobs (
			video_id,
			status,
			idempotency_key,
			parser_version,
			settings_hash,
			completed_at
		)
		VALUES ($1, 'done', $2, 'test-parser', 'test-settings', NOW() - INTERVAL '1 hour')
		RETURNING id
		`,
		videoID,
		baseKey+"-older",
	).Scan(&olderJobID); err != nil {
		t.Fatalf("create older completed job: %v", err)
	}

	var latestJobID int64
	if err := pool.QueryRow(
		ctx,
		`
		INSERT INTO jobs (
			video_id,
			status,
			idempotency_key,
			parser_version,
			settings_hash,
			completed_at
		)
		VALUES ($1, 'done', $2, 'test-parser', 'test-settings', NOW())
		RETURNING id
		`,
		videoID,
		baseKey+"-latest",
	).Scan(&latestJobID); err != nil {
		t.Fatalf("create latest completed job: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(
			cleanupCtx,
			`DELETE FROM jobs WHERE id = $1 OR id = $2`,
			olderJobID,
			latestJobID,
		)
	})

	job, err := store.FindLatestSuccessfulJob(ctx, videoID)
	if err != nil {
		t.Fatalf("find latest successful job: %v", err)
	}
	if job == nil {
		t.Fatal("expected successful job, got nil")
	}
	if job.GetJobId() != latestJobID {
		t.Errorf("job id: got %d, want %d", job.GetJobId(), latestJobID)
	}
	if job.GetVideoId() != videoID {
		t.Errorf("video id: got %d, want %d", job.GetVideoId(), videoID)
	}
	if job.GetStatus() != replayv1.JobStatus_JOB_STATUS_DONE {
		t.Errorf("status: got %s, want %s", job.GetStatus(), replayv1.JobStatus_JOB_STATUS_DONE)
	}
}
