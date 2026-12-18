package server

import (
	"context"
	"log/slog"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// JobStore is the slice of pkg/jobstore that the control plane needs.
// Keep it small and owned here; *jobstore.PostgresStore satisfies it implicitly.
type JobStore interface {
	// TODO: add methods as the handlers need them, e.g.
	// CreateJob(ctx context.Context, job *turnstilev1.Job) (*turnstilev1.Job, error)
	// GetJob(ctx context.Context, namespace, uuid string) (*turnstilev1.Job, error)
}

// Server implements turnstilev1.JobServiceServer.
type Server struct {
	turnstilev1.UnimplementedJobServiceServer

	jobStore JobStore
	logger   *slog.Logger
}

func New(logger *slog.Logger, jobStore JobStore) *Server {
	return &Server{
		jobStore: jobStore,
		logger:   logger,
	}
}

// CreateJob validates the spec, stamps the virtual-clock deadline, and inserts a queued job.
func (s *Server) CreateJob(ctx context.Context, job *turnstilev1.Job) (*turnstilev1.Job, error) {
	return nil, status.Error(codes.Unimplemented, "CreateJob not implemented")
}

func (s *Server) GetJob(ctx context.Context, req *turnstilev1.GetRequest) (*turnstilev1.Job, error) {
	return nil, status.Error(codes.Unimplemented, "GetJob not implemented")
}

func (s *Server) ListJobs(ctx context.Context, req *turnstilev1.ListRequest) (*turnstilev1.ListJobsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "ListJobs not implemented")
}

// UpdateJob is how a job gets cancelled (processing_status.status = CANCELLED).
func (s *Server) UpdateJob(ctx context.Context, req *turnstilev1.UpdateJobRequest) (*turnstilev1.Job, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateJob not implemented")
}

func (s *Server) DeleteJob(ctx context.Context, req *turnstilev1.DeleteRequest) (*turnstilev1.Job, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteJob not implemented")
}

func (s *Server) GetJobLogs(ctx context.Context, req *turnstilev1.GetRequest) (*turnstilev1.JobLogs, error) {
	return nil, status.Error(codes.Unimplemented, "GetJobLogs not implemented")
}
