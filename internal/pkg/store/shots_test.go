package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
	"github.com/jackc/pgx/v5/pgxpool"
)

func insertRunningShotTestJob(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
) (*replayv1.Job, string) {
	t.Helper()

	videoID := insertJobTestVideo(t, ctx, pool)
	claimant := fmt.Sprintf("shots-test-worker-%d", time.Now().UnixNano())

	var jobID int64
	if err := pool.QueryRow(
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
		VALUES (
			$1,
			'running',
			$2,
			'test-parser',
			'test-settings',
			1,
			$3,
			NOW() + INTERVAL '5 minutes'
		)
		RETURNING id
		`,
		videoID,
		fmt.Sprintf("shots-test-job-%d", time.Now().UnixNano()),
		claimant,
	).Scan(&jobID); err != nil {
		t.Fatalf("create running job: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE id = $1`, jobID)
	})

	return &replayv1.Job{
		JobId:   jobID,
		VideoId: videoID,
		Status:  replayv1.JobStatus_JOB_STATUS_RUNNING,
	}, claimant
}

func TestCommitParseResult(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	job, _ := insertRunningShotTestJob(t, ctx, pool)

	shots := []*replayv1.Shot{
		{Ordinal: 0, StartMs: 0, EndMs: 4000},
		{Ordinal: 1, StartMs: 4000, EndMs: 9000},
		{Ordinal: 2, StartMs: 9000, EndMs: 15000},
	}

	if err := store.CommitParseResult(ctx, job, shots); err != nil {
		t.Fatalf("commit parse result: %v", err)
	}

	var status string
	var completed bool
	var lockCleared bool
	var leaseCleared bool
	if err := pool.QueryRow(
		ctx,
		`
		SELECT
			status,
			completed_at IS NOT NULL,
			locked_by IS NULL,
			lease_expires_at IS NULL
		FROM jobs
		WHERE id = $1
		`,
		job.GetJobId(),
	).Scan(
		&status,
		&completed,
		&lockCleared,
		&leaseCleared,
	); err != nil {
		t.Fatalf("read completed job: %v", err)
	}

	if status != "done" {
		t.Errorf("status: got %q, want %q", status, "done")
	}
	if !completed {
		t.Error("expected completed_at to be set")
	}
	if !lockCleared || !leaseCleared {
		t.Error("expected lock and lease to be cleared")
	}

	rows, err := pool.Query(
		ctx,
		`
		SELECT ordinal, start_ms, end_ms
		FROM shots
		WHERE job_id = $1
		ORDER BY ordinal
		`,
		job.GetJobId(),
	)
	if err != nil {
		t.Fatalf("read committed shots: %v", err)
	}
	defer rows.Close()

	var got []*replayv1.Shot
	for rows.Next() {
		shot := &replayv1.Shot{}
		if err := rows.Scan(&shot.Ordinal, &shot.StartMs, &shot.EndMs); err != nil {
			t.Fatalf("scan committed shot: %v", err)
		}
		got = append(got, shot)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate committed shots: %v", err)
	}

	if len(got) != len(shots) {
		t.Fatalf("shot count: got %d, want %d", len(got), len(shots))
	}

	for index := range shots {
		if got[index].GetOrdinal() != shots[index].GetOrdinal() {
			t.Errorf("shot %d ordinal: got %d, want %d", index, got[index].GetOrdinal(), shots[index].GetOrdinal())
		}
		if got[index].GetStartMs() != shots[index].GetStartMs() {
			t.Errorf("shot %d start: got %d, want %d", index, got[index].GetStartMs(), shots[index].GetStartMs())
		}
		if got[index].GetEndMs() != shots[index].GetEndMs() {
			t.Errorf("shot %d end: got %d, want %d", index, got[index].GetEndMs(), shots[index].GetEndMs())
		}
	}
}

func TestCommitParseResultRollsBack(t *testing.T) {
	ctx, pool, store := newJobTestStore(t)
	job, _ := insertRunningShotTestJob(t, ctx, pool)

	shots := []*replayv1.Shot{
		{Ordinal: 0, StartMs: 0, EndMs: 4000},
		{Ordinal: 0, StartMs: 4000, EndMs: 9000},
	}

	if err := store.CommitParseResult(ctx, job, shots); err == nil {
		t.Fatal("expected commit parse result to fail")
	}

	var shotCount int
	if err := pool.QueryRow(
		ctx,
		`SELECT COUNT(*) FROM shots WHERE job_id = $1`,
		job.GetJobId(),
	).Scan(&shotCount); err != nil {
		t.Fatalf("count rolled back shots: %v", err)
	}
	if shotCount != 0 {
		t.Errorf("shot count after rollback: got %d, want 0", shotCount)
	}

	var status string
	var completed bool
	if err := pool.QueryRow(
		ctx,
		`
		SELECT status, completed_at IS NOT NULL
		FROM jobs
		WHERE id = $1
		`,
		job.GetJobId(),
	).Scan(&status, &completed); err != nil {
		t.Fatalf("read rolled back job: %v", err)
	}
	if status != "running" {
		t.Errorf("status after rollback: got %q, want %q", status, "running")
	}
	if completed {
		t.Error("expected completed_at to remain unset")
	}
}
