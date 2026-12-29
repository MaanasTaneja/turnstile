package jobstore

import (
	"errors"
	"fmt"
	"time"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"
)

/*
okay so a few of the functions i need to make here
first few functions are scheduler specific
The scheduler uses:
- ClaimJob
- MarkJobSucceeded
- MarkJobFailed
- RequeueStrandedJobs

and then these are contorl plane specific
The control plane uses:
- TenantSchedule
- CreateJob
- GetJob
- ListJobs
- GetJobLogs
- DeleteJob

and then i need a const job columns that defines the job columns?
and then i need a private scdan jobs funciton to transalte pg rows into tuenstile job objects.
and getJobByIdempotencyKey
*/

var (
	ErrJobNotFound    = errors.New("jobstore: job not found")
	ErrTenantNotFound = errors.New("jobstore: tenant not found")
	ErrNotDeletable   = errors.New("jobstore: job is not finished")
)

const jobColumns = `
        id, namespace, name, description,
        script, requirements, args, pool, timeout_seconds, max_attempts, idempotency_key,
        status, deadline, attempts, exit_code, error_message,
        started_at, completed_at, created_at, updated_at`

func jobStatusFromDB(jobStatus string) (turnstilev1.Job_ProcessingStatus_Status, error) {
	switch jobStatus {
	case "queued":
		return turnstilev1.Job_ProcessingStatus_STATUS_QUEUED, nil
	case "running":
		return turnstilev1.Job_ProcessingStatus_STATUS_RUNNING, nil
	case "succeeded":
		return turnstilev1.Job_ProcessingStatus_STATUS_SUCCEEDED, nil
	case "failed":
		return turnstilev1.Job_ProcessingStatus_STATUS_FAILED, nil
	default:
		return turnstilev1.Job_ProcessingStatus_STATUS_UNSPECIFIED, fmt.Errorf("unknown job status %q", jobStatus)
	}
}

func jobStatusToDB(jobStatus turnstilev1.Job_ProcessingStatus_Status) (string, error) {
	switch jobStatus {
	case turnstilev1.Job_ProcessingStatus_STATUS_QUEUED:
		return "queued", nil
	case turnstilev1.Job_ProcessingStatus_STATUS_RUNNING:
		return "running", nil
	case turnstilev1.Job_ProcessingStatus_STATUS_SUCCEEDED:
		return "succeeded", nil
	case turnstilev1.Job_ProcessingStatus_STATUS_FAILED:
		return "failed", nil
	default:
		return "", fmt.Errorf("unknown job status %v", jobStatus)
	}
}

func scanJob(row pgx.Row) (*turnstilev1.Job, error) {
	var (
		id, namespace, name, description   string
		script, pool, status, errorMessage string
		requirements, args                 []string
		timeoutSeconds, maxAttempts        int32
		attempts                           int32
		idempotencyKey                     *string // nullable → pointer
		exitCode                           *int32  // NULL until the script exits
		deadline, createdAt, updatedAt     time.Time
		startedAt, completedAt             *time.Time
	)

	if err := row.Scan(
		&id, &namespace, &name, &description,
		&script, &requirements, &args, &pool, &timeoutSeconds, &maxAttempts, &idempotencyKey,
		&status, &deadline, &attempts, &exitCode, &errorMessage,
		&startedAt, &completedAt, &createdAt, &updatedAt,
	); err != nil {
		return nil, err
	}

	protoStatus, err := jobStatusFromDB(status)
	if err != nil {
		return nil, err
	}

	return &turnstilev1.Job{
		Uuid: id,
		TenantMeta: &turnstilev1.TenantMeta{
			Namespace: namespace,
		},
		Meta: &turnstilev1.Meta{
			Name:        name,
			Description: description,
			CreateTime:  timestamppb.New(createdAt),
			UpdateTime:  timestamppb.New(updatedAt),
		},
		Spec: &turnstilev1.Job_Spec{
			Script:         script,
			Requirements:   requirements,
			Args:           args,
			Pool:           pool,
			TimeoutSeconds: timeoutSeconds,
			MaxAttempts:    maxAttempts,
			IdempotencyKey: derefString(idempotencyKey),
		},
		ProcessingStatus: &turnstilev1.Job_ProcessingStatus{
			Status:         protoStatus,
			Deadline:       timestamppb.New(deadline),
			Attempts:       attempts,
			ExitCode:       derefInt32(exitCode),
			ErrorMessage:   errorMessage,
			StartTime:      optionalTimestamp(startedAt),
			CompletionTime: optionalTimestamp(completedAt),
		},
	}, nil
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func derefInt32(n *int32) int32 {
	if n == nil {
		return 0
	}
	return *n
}

func optionalTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// pgx writes a nil slice as NULL; requirements/args are NOT NULL.
func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
