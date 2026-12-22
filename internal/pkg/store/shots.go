package store

import (
	"context"
	"fmt"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
	"github.com/jackc/pgx/v5"
)

// tx is the begin pgx context. since we want to make this whole op atomic.
func (p *PostgresStore) upsertShotsTx(ctx context.Context, tx pgx.Tx, jobID int64, shots []*replayv1.Shot) error {
	ordinals := make(map[int32]struct{}, len(shots))

	for _, shot := range shots {
		if shot == nil {
			return fmt.Errorf("shot cannot be nil")
		}

		if shot.GetOrdinal() < 0 {
			return fmt.Errorf("shot ordinal cannot be negative")
		}

		if _, exists := ordinals[shot.GetOrdinal()]; exists {
			return fmt.Errorf("duplicate shot ordinal %d", shot.GetOrdinal())
		}
		ordinals[shot.GetOrdinal()] = struct{}{}

		if shot.GetStartMs() < 0 {
			return fmt.Errorf("shot start cannot be negative")
		}

		if shot.GetEndMs() <= shot.GetStartMs() {
			return fmt.Errorf("shot end must be greater than shot start")
		}

		_, err := tx.Exec(
			ctx,
			`
			INSERT INTO shots (
				job_id,
				ordinal,
				start_ms,
				end_ms
			)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (job_id, ordinal)
			DO UPDATE SET
				start_ms = EXCLUDED.start_ms,
				end_ms = EXCLUDED.end_ms
			`,
			jobID,
			shot.GetOrdinal(),
			shot.GetStartMs(),
			shot.GetEndMs(),
		)
		if err != nil {
			return fmt.Errorf("upsert shot %d for job %d: %w", shot.GetOrdinal(), jobID, err)
		}
	}

	return nil
}

func (p *PostgresStore) CommitParseResult(
	ctx context.Context,
	job *replayv1.Job,
	shots []*replayv1.Shot,
) error {
	if job == nil {
		return fmt.Errorf("job cannot be nil")
	}

	if job.GetJobId() <= 0 {
		return fmt.Errorf("job ID must be positive")
	}

	if len(shots) == 0 {
		return fmt.Errorf("parse result cannot be empty")
	}

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin parse result transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := p.upsertShotsTx(ctx, tx, job.GetJobId(), shots); err != nil {
		return err
	}

	if err := p.markJobCompleteTx(ctx, tx, job.GetJobId()); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit parse result for job %d: %w", job.GetJobId(), err)
	}

	return nil
}
