package main

// This is the HTTP gateway to our microservices, gRPC proxy to translate HTTP requests to gRPC.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const _serverAddress = 8080

func main() {
	err := run()
	if err != nil {
		slog.Error("server stopped", "error", err)
		os.Exit(1) // Exit with error
	}
}

// Main server runner.
func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	grpcAddress := os.Getenv("REPLAY_GRPC_ENDPOINT")
	if grpcAddress == "" {
		grpcAddress = "localhost:50052"
	}

	conn, err := grpc.NewClient(
		grpcAddress,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)

	if err != nil {
		logger.Error("unable to open grpc connection", "error", err)
	}

	defer conn.Close()

	grpcClient := replayv1.NewReplayServiceClient(conn)

	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(), // Derived context is the background parent context.
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer stopSignals() // defer stop collecting signals once we are done with this funciton.
	// it registers new callbacks for the signals right, so we must restore on call end.

	// Now use the signal ctx for any later functions

	mux := http.NewServeMux()

	// Server handlers
	mux.HandleFunc("/health", healthCheck)
	mux.HandleFunc("/debug/identity", identity)
	mux.HandleFunc("/httpecho", httpEcho)
	mux.HandleFunc("/grpcecho", initiateParse(grpcClient))

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", _serverAddress),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second, // 5 seconds
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,

		MaxHeaderBytes: 1 << 20, // 1 mb
	}

	// Server error channels

	serverErrors := make(chan error, 1)

	go func() {
		logger.Info("starting server listen on address", "address", _serverAddress)
		serverErrors <- server.ListenAndServe() // If error in the listen and serve thread we send server errors
		// indiviudal conneciton and request handler goroutines are handled by that function itself
		// does not kill server.
	}()

	// Select is a bit diff, it waits on both at the same time, whichever happens first we
	// go into that branch (in go) both blocking functionsa re being evaluated.
	// if any channel stops blocking and we retireve an error. boom we can quit.
	select {
	case err := <-serverErrors:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve HTTP: %w", err) // Return error to the run function.

	case <-signalCtx.Done():
		logger.Info("server close signal receieved, context is cancelled")
	}

	stopSignals() // Reset signal handler again.

	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.Background(),
		10*time.Second, // 10 second timer to let client connections shut down.
	)

	defer cancelShutdown()

	// now close all connections. shutdown closes all the connections.
	// you can give this a context.Background but, then we are not giving a timer for all connections to end
	// we are forcing 10 second timer for each.

	// Shutdown roughly stops taking in new connnecitons and let current request gorutines finish
	// But with a timer of 10 seconds, and will auto revoke the context when done
	// so that shutdown is not indefnietly waiting for a broken request handler.
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("error in client connection while shutting down", "error", err)

		// Must close server immediatly.
		closeErr := server.Close()
		if closeErr != nil {
			return fmt.Errorf("server shutdown error : %w", closeErr)
		}
	}

	// now close listen and server once all conncections are closed, so we dont accept anymore

	// this is like a join basically, waiting until errserverclosed is recieved from the listen and server goroutine
	// without this we are not confirmed that the listenserve go routine has ended.
	if err := <-serverErrors; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("server shutdown: %w", err)
	}

	logger.Info("HTTP server stopped")
	return nil
}

func healthCheck(w http.ResponseWriter, _ *http.Request) {
	// Request is empty so. http response writer is creating the http response basically.
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK) // Set the 200 status

	_, _ = w.Write([]byte("replay gateway is okay\n")) // returns n bytes and error if any , but we dont care as we literally cant do shit
}

func identity(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	// Write body
	_, _ = w.Write([]byte("Replay gRPC Proxy\n"))
}

func httpEcho(w http.ResponseWriter, r *http.Request) {
	type EchoRequest struct {
		Text string
	}

	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)

	var req EchoRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	_, _ = w.Write([]byte(fmt.Sprintf("%s \n", req.Text)))

}

func initiateParse(client replayv1.ReplayServiceClient) http.HandlerFunc {
	// any mux handler must be a http handler func ! so if you want a wrapper on it
	// you must create a function that returns the handler func!
	// got it?

	return func(w http.ResponseWriter, r *http.Request) {
		videoID, err := strconv.ParseInt(
			r.URL.Query().Get("video_id"),
			10,
			64,
		)
		if err != nil {
			http.Error(w, "video_id must be an integer", http.StatusBadRequest)
			return
		}

		ctx, ctxCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)

		defer ctxCancel() // get a 10 second context so that we dont spend all day in the rpc

		response, err := client.InitiateParse(
			ctx,
			&replayv1.InitiateParseRequest{
				VideoId:        videoID,
				IdempotencyKey: "ffnfuf",
			},
		)

		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}

		// get response

		job := response.Job

		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]any{
			"job_id":   job.GetJobId(),
			"video_id": job.GetVideoId(),
			"status":   job.GetStatus().String(),
		})

	}
}
