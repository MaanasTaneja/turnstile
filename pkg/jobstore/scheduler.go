package jobstore

import (
	"context"
	"fmt"

	"github.com/MaanasTaneja/turnstile/pkg/postgres"
	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/jackc/pgx/v5"
)

// claim job which goes like select job i the right pool based on the deadline.
// and then update, the whole thing, update the marked status
func (p *Store) ClaimJob(ctx context.Context, pool string) (*turnstilev1.Job, error) {
	// now to claim job we need a transation we have two steps
	// first get the job and mark as claiemd since this is a parallel system
	// and we have have two threads trying to claim a job
	// and also lock that row when we have selected it.
	var job *turnstilev1.Job

	// a few important thkngs about sql and databases
	// Update and delete statements auto lock the rows they touch, so second writers wait unil commit/rollback
	// select for update paradig locsk at read time - i will use this row for writing so nobody can touch this.
	// and skip locked can skip locked rows, so we dont wait on them.
	// and locks always relased at commit/rollback(exists only in trnasaction)

	err := p.db.WithTx(ctx, func(tx pgx.Tx) error {
		var id string

		err := tx.QueryRow(ctx, `
		SELECT id FROM jobs
		WHERE status = 'queued' AND pool = $1 AND run_after <= NOW()
		ORDER BY deadline, id
		FOR UPDATE SKIP LOCKED
		LIMIT 1
		`,
			pool).Scan(&id)

		if postgres.IsNoRows(err) {
			return nil // if no rows nil.
		}

		if err != nil {
			return err
		}

		// in the same transaction also set this same job as runing
		job, err = scanJob(tx.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'running', started_at = NOW(), updated_at = NOW()
		WHERE id = $1
		RETURNING `+jobColumns, id))

		return err
	})

	if err != nil {
		return nil, fmt.Errorf("claim job: %w", err)
	}

	// then

	return job, nil // would be nil, nil if no jobs to claim currently.

}

func (p *Store) MarkJobFailed(ctx context.Context, id string, errorMessage string, exitCode int32, stderr string, stdout string, retryable bool) (requeued bool, err error) {
	var status string
	// if status is still queued, then that means it has been requeued.
	err = p.db.Pool.QueryRow(ctx, `
		UPDATE jobs
		SET attempts      = attempts + 1,
			status        = CASE WHEN $2 AND attempts + 1 < max_attempts THEN 'queued' ELSE 'failed' END,
			run_after     = CASE WHEN $2 AND attempts + 1 < max_attempts
								THEN NOW() + make_interval(secs => 10 * power(2, attempts))
								ELSE run_after END,
			completed_at  = CASE WHEN $2 AND attempts + 1 < max_attempts THEN NULL ELSE NOW() END,
			started_at    = CASE WHEN $2 AND attempts + 1 < max_attempts THEN NULL ELSE started_at END,
			error_message = $3,
			exit_code     = $4,
			stdout        = $5,
			stderr        = $6,
			updated_at    = NOW()
		WHERE id = $1 AND status = 'running'
		RETURNING status`,
		id, retryable, errorMessage, exitCode, stdout, stderr,
	).Scan(&status)

	if postgres.IsNoRows(err) {
		return false, ErrJobNotFound
	}

	if err != nil {
		return false, fmt.Errorf("mark job %s failed: %w", id, err)
	}

	return status == "queued", nil
}

func (p *Store) MarkJobSucceeded(ctx context.Context, id string, exitCode int32, stdout, stderr string) error {
	tag, err := p.db.Pool.Exec(ctx, `
			UPDATE jobs
			SET status = 'succeeded',
				exit_code = $2,
				stdout = $3,
				stderr = $4,
				completed_at = NOW(),
				updated_at = NOW()
			WHERE id = $1 AND status = 'running'`,
		id, exitCode, stdout, stderr,
	)
	if err != nil {
		return fmt.Errorf("mark job %s succeeded: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound // no running job with that id
	}
	return nil
}

func (p *Store) RequeueStrandedJobs(ctx context.Context) (int64, error) {
	// exec is used when i dont want any rows back right.
	tag, err := p.db.Pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'queued',
			started_at = NULL,
			updated_at = NOW()
		WHERE status = 'running'`)
	if err != nil {
		return 0, fmt.Errorf("requeue stranded jobs :%w", err)
	}

	return tag.RowsAffected(), nil
}
