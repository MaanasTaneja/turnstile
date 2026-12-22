package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	replaystore "github.com/MaanasTaneja/replay/internal/pkg/store"
	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store interface {
	ClaimJob(ctx context.Context, parserPath string, claimant string, maxRetries int) (*replayv1.Job, error)
	MarkJobFailed(ctx context.Context, job *replayv1.Job, errorMessage error) error

	GetVideoByID(ctx context.Context, id int64) (*replayv1.Video, error)
	CommitParseResult(ctx context.Context, job *replayv1.Job, shots []*replayv1.Shot) error
}

// so the paradigm i am going with here, is going to be pretty simple
// worker work runs in this thread, and we split off into mutliple concurrent loops that process and run
// jobs, and each is a wthin an errgroup, once top context cancels or we max out err channel limit
// we cancel the context and it shoudl propagate down everything.

func main() {
	// here i need an argument as well that points to the parser scrupt and a verison
	parserBackend := flag.String("parser", "", "point to a parser python script")
	yamlConfigPath := flag.String("config", "", "point to a config path for provisioning")
	concurrency := flag.Int("concurrency", 1, "concurrency limit of this worker")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	signalCtx, cancel := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer cancel()

	pgConnString := os.Getenv("REPLAY_POSTGRES_DB")
	if pgConnString == "" {
		pgConnString = "postgres://maanas:maanas@localhost:5432/replay?sslmode=disable"
	}

	postgresPool, err := initPostgresPool(signalCtx, logger, pgConnString)
	if err != nil {
		logger.Error("pg pool was not initialized %s: %v", pgConnString, err)
		os.Exit(1)
	}

	workerUUID := uuid.NewString()

	workerStore := replaystore.New(logger, postgresPool)
	toolchain := NewPythonToolChain(logger, workerUUID)
	// proivisn the tol chain and then provide it to the worker

	_, err = toolchain.Provision(signalCtx, *yamlConfigPath)
	if err != nil {
		// youre done bro..
		logger.Error("toolchain could not be proviosned fro worker")
		os.Exit(-1)
	}

	worker := NewReplayWorker(workerStore, logger, toolchain, *parserBackend)

	worker.run(signalCtx, cancel, *concurrency)

	logger.Info("worker ends")
	os.Exit(0)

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
