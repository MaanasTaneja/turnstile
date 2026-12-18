package jobstore

import (
	"context"
	"fmt"

	replayv1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
)

func jobStatusFromDB(jobStatus string) (replayv1.JobStatus, error) {
	switch jobStatus {
	case "done":
		return replayv1.JobStatus_JOB_STATUS_DONE, nil
	case "queued":
		return replayv1.JobStatus_JOB_STATUS_QUEUED, nil
	case "running":
		return replayv1.JobStatus_JOB_STATUS_RUNNING, nil
	case "failed":
		return replayv1.JobStatus_JOB_STATUS_FAILED, nil
	default:
		return replayv1.JobStatus_JOB_STATUS_UNSPECIFIED, fmt.Errorf("unknown jobstatus")
	}
}

func jobStatusToDB(jobStatus replayv1.JobStatus) (string, error) {
	switch jobStatus {
	case replayv1.JobStatus_JOB_STATUS_DONE:
		return "done", nil
	case replayv1.JobStatus_JOB_STATUS_QUEUED:
		return "queued", nil
	case replayv1.JobStatus_JOB_STATUS_RUNNING:
		return "running", nil
	case replayv1.JobStatus_JOB_STATUS_FAILED:
		return "failed", nil
	default:
		return "unspecified", fmt.Errorf("unknown jobstatus")
	}
}

func (p *PostgresStore) ClaimJob(ctx context.Context, parserPath string, claimant string, maxRetries int) (*replayv1.Job, error) {
	select {
	case <-ctx.Done():
		p.logger.Info("context revoked for claim job")
		return nil, nil
	default: // non blocing if context is not done.
	}

	if err := p.pool.Ping(ctx); err != nil {
		// error channel gets set in parent function.
		p.logger.Info("ping failed worker claim job")
		return nil, err
	}

	rows, err := p.pool.Query(
		ctx,
		`
		WITH candidate AS (
			SELECT id
			FROM jobs
			WHERE status = 'queued'
				AND parser_version = $1
				AND attempts < max_attempts
				AND attempts < $3
				AND run_after <= NOW()
			ORDER BY run_after, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs AS job
		SET
			status = 'running',
			attempts = job.attempts + 1,
			updated_at = NOW(),
			locked_by = $2,
			lease_expires_at = NOW() + INTERVAL '5 minutes'
		FROM candidate
		WHERE job.id = candidate.id
		RETURNING job.id, job.video_id, job.status;
		`,
		parserPath,
		claimant,
		maxRetries,
	)

	// okay this will work tehcnically, since we onluy select these
	// columns which sucks.. since alot of other cols, what ar they for
	// yeah we can keep these other fields fully internal
	// in our store jobs.go, we will handle this shitinternally
	// and in the worker we will deal with this.

	// nvm here this query needs to update as well the attempts and updated, since
	// lock ends as soon as this query is done, then race condition ensues.
	// okay so this shoudl attempt += 1, updated at time and check attempts.

	if err != nil {
		p.logger.Info("query to postgres failed worker claim job")
		return nil, err
	}

	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			p.logger.Info("worker could not select video row from table.")
			return nil, err
		}
		return nil, nil // no such row found in the db. basicaly a skip / no op inside the worker
	}

	var jobId int64
	var videoId int64
	var jobStatus string

	err = rows.Scan(
		&jobId,
		&videoId,
		&jobStatus,
	)

	protoStatus, err := jobStatusFromDB(jobStatus)
	if err != nil {
		return nil, err
	}

	return &replayv1.Job{
		JobId:   jobId,
		VideoId: videoId,
		Status:  protoStatus,
	}, nil
}

func (p *PostgresStore) MarkJobFailed(ctx context.Context, job *replayv1.Job, errorMessage error) error {

	// now lets go insie the job table and fix this.
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Info("ping failed worker mark fail")
		return err
	}

	rows, err := p.pool.Query(
		ctx,
		`
        UPDATE jobs
        SET
            status = 'failed',
            error_message = $1,
            completed_at = NOW(),
            updated_at = NOW(),
            locked_by = NULL,
            lease_expires_at = NULL
        WHERE id = $2
			AND status = 'running'
        RETURNING id;
		`,
		errorMessage.Error(),
		job.GetJobId(),
	)

	if err != nil {
		p.logger.Info("insert failed worker mark fail")
		return err
	}

	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			p.logger.Error("could not insert")
			return err
		}

		return fmt.Errorf("we should not be having no returned id for a mark nil?") // tehcnicaly a sucess? but this sholld also not happen?
	}

	return nil
}
