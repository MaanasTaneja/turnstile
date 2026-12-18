package main

// package main is the only one that creates a executable.
// A complete executable must have a package main containing func main() with no parameters or return values.
// go run ./services/controlplane compiles and executes this package.

import (
	"context" // Context is a google package.
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MaanasTaneja/turnstile/pkg/jobstore"
	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/MaanasTaneja/turnstile/services/controlplane/server"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

// Context in go is a standard idomatic way to cancel tasks and propagate signals down the call stack.
// A relevant example is, since the server opens new goroutines when it accepts new connections.
// and go routines are akin to threads (lightweight threads)
// context provides a controlled, coordinated way to stop goroutines early before the entire program crashes or exits

// WithCancel returns a copy of parent whose Done channel is closed as soon as
// parent.Done is closed or cancel is called. func WithCancel(parent Context) (ctx Context, cancel CancelFunc)

func main() {
	// Turnstile control plane: serves the JobService gRPC API that turnstilectl talks to.
	// It only writes queued jobs and reads results; the jobscheduler does the running.

	if err := run(); err != nil {
		slog.Error("main run method error", "error", err)
		os.Exit(1)
	}

}

func initPostgresPool(ctx context.Context, logger *slog.Logger, connString string) (*pgxpool.Pool, error) {
	// Create pg pool config. I will hardcode the config here but we can later have it load from a file.
	// Pass the same logger inside this thing.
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

	// Ping pool and attempt to connect
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		logger.Error("pool ping failed!", "error", err)
		return nil, err
	}

	return pool, nil
}

func run() error {

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// Give signal context.
	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer stopSignals() // Stop the signal handlers. Reset to orignal.
	// Why are signals used? Since we want to make sure we terminate gracefully, let the connections shut down
	// Then only kill process. (so we catch sig term and sig kill)

	address := os.Getenv("TURNSTILE_GRPC_ADDRESS")
	if address == "" {
		address = ":50052" // Default grpc port
	}

	pgConnString := os.Getenv("TURNSTILE_POSTGRES_DB")
	if pgConnString == "" {
		pgConnString = "postgres://maanas:maanas@localhost:5432/turnstile?sslmode=disable"
	}

	pgPool, err := initPostgresPool(signalCtx, logger, pgConnString)
	if err != nil {
		logger.Error("pg pool was not initialized", "error", err)
		return fmt.Errorf("pg pool was not initialized: %w", err)
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		logger.Error("could not listen", "address", address, "error", err)
		return fmt.Errorf("listen on %s: %w", address, err)
	}

	grpcServer := grpc.NewServer()

	// Create postgres database object
	postgresStore := jobstore.New(logger, pgPool)

	handler := server.New(logger, postgresStore)

	turnstilev1.RegisterJobServiceServer(grpcServer, handler)

	// Now we must have throw a subroutine that will block until ctx dies (signal recieved)
	// and close grpc server

	go func() {
		<-signalCtx.Done() // if singal cuaght the ctrl c or sig term, we close this context and we get an out from this channel
		// basically we stop blocking and can now go into graceful stop.
		pgPool.Close() // Close pool on ctrl-c
		grpcServer.GracefulStop()
	}()

	logger.Info("turnstile control plane listening", "address", address)
	// Now start server

	if err := grpcServer.Serve(listener); err != nil {
		logger.Error("cannot serve grpcServer", "error", err)
		return fmt.Errorf("cannot serve grpcServer: %w", err)
	}

	return nil

}
