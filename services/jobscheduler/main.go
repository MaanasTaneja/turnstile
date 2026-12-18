package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MaanasTaneja/turnstile/pkg/jobstore"
	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/jackc/pgx/v5/pgxpool"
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

	postgresPool, err := initPostgresPool(signalCtx, logger, pgConnString)
	if err != nil {
		logger.Error("pg pool was not initialized", "error", err)
		os.Exit(1)
	}

	defer postgresPool.Close()

	workerStore := jobstore.New(logger, postgresPool)
	// TODO: toolchains are per job now (each job brings its own requirements),
	// so this shared one is only a placeholder until runJob provisions per job.
	toolChain := NewPythonToolChain(logger, "toolchain")
	worker := NewWorker(workerStore, logger, toolChain)

	workCtx, cancelWork := context.WithCancel(signalCtx)
	defer cancelWork()

	logger.Info("turnstile jobscheduler started", "concurrency", *concurrency)
	worker.run(workCtx, cancelWork, *concurrency)

}

func initPostgresPool(ctx context.Context, logger *slog.Logger, connString string) (*pgxpool.Pool, error) {
	const (
		defaultMaxConns          = int32(25)
		defaultMinConns          = int32(5)
		defaultMaxConnLifetime   = time.Hour
		defaultMinConnLifetime   = 30 * time.Minute
		defaultMaxConnIdleTime   = 15 * time.Minute // cap idle connections to 15 minutes. to save db memory.
		defaultHealthCheckPeriod = time.Minute
		defaultConnectTimeout    = time.Second * 5
	)

	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		logger.Error("could not parse postgres pool config", "error", err)
		return nil, err
	}

	config.MaxConns = defaultMaxConns
	config.MaxConnLifetime = defaultMaxConnLifetime
	config.HealthCheckPeriod = defaultHealthCheckPeriod
	config.MinConns = defaultMinConns
	config.ConnConfig.ConnectTimeout = defaultConnectTimeout

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		logger.Error("could not create postgres connection pool", "error", err)
		return nil, err
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		logger.Error("pool ping failed!", "error", err)
		return nil, err
	}

	return pool, nil
}
