package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/MaanasTaneja/turnstile/pkg/jobstore"
	"github.com/MaanasTaneja/turnstile/pkg/postgres"
	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
)

type Store interface {
	ClaimJob(ctx context.Context, claimant string, maxRetries int) (*turnstilev1.Job, error)
	MarkJobFailed(ctx context.Context, job *turnstilev1.Job, errorMessage error) error
}

// so the paradigm i am going with here, is going to be pretty simple
// worker work runs in this thread, and we split off into mutliple concurrent loops that process and run
// jobs, and each is a wthin an errgroup, once top context cancels or we max out err channel limit
// we cancel the context and it shoudl propagate down everything.

func main() {
	concurrency := flag.Int("concurrency", 4, "number of python scripts this scheduler runs at once")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	signalCtx, cancel := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer cancel()

	pgConnString := os.Getenv("TURNSTILE_POSTGRES_DB")
	if pgConnString == "" {
		pgConnString = "postgres://maanas:maanas@localhost:5432/turnstile?sslmode=disable"
	}

	dbConfig := postgres.DefaultConfig()
	dbConfig.ApplicationName = "jobscheduler"
	db, err := postgres.New(signalCtx, pgConnString, dbConfig, logger)
	if err != nil {
		logger.Error("pg pool was not initialized", "error", err)
		os.Exit(1)
	}

	defer db.Pool.Close()

	workerStore := jobstore.New(logger, db)
	// TODO: toolchains are per job now (each job brings its own requirements),
	// so this shared one is only a placeholder until runJob provisions per job.
	toolChain := NewPythonToolChain(logger, "toolchain")
	worker := NewWorker(workerStore, logger, toolChain)

	workCtx, cancelWork := context.WithCancel(signalCtx)
	defer cancelWork()

	logger.Info("turnstile jobscheduler started", "concurrency", *concurrency)
	worker.run(workCtx, cancelWork, *concurrency)

}
