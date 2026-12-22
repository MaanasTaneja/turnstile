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

	"github.com/MaanasTaneja/turnstile/pkg/jobstore"
	"github.com/MaanasTaneja/turnstile/pkg/postgres"
	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"github.com/MaanasTaneja/turnstile/services/controlplane/server"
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

	dbConfig := postgres.DefaultConfig()
	dbConfig.ApplicationName = "controlplane"
	db, err := postgres.New(signalCtx, pgConnString, dbConfig, logger)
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
	jobStore := jobstore.New(logger, db)

	handler := server.New(logger, jobStore)

	turnstilev1.RegisterJobServiceServer(grpcServer, handler)

	// Now we must have throw a subroutine that will block until ctx dies (signal recieved)
	// and close grpc server

	go func() {
		<-signalCtx.Done() // if singal cuaght the ctrl c or sig term, we close this context and we get an out from this channel
		// basically we stop blocking and can now go into graceful stop.
		grpcServer.GracefulStop() // let in-flight requests finish first...
		db.Pool.Close()           // ...then close the pool they were using
	}()

	logger.Info("turnstile control plane listening", "address", address)
	// Now start server

	if err := grpcServer.Serve(listener); err != nil {
		logger.Error("cannot serve grpcServer", "error", err)
		return fmt.Errorf("cannot serve grpcServer: %w", err)
	}

	return nil

}
