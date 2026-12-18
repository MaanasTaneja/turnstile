package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// if i make each turnstilectl command have an execute or run funciton in itself that takesin the grpc client an then
// has a func that has all the running mechanics i thikn this could work
// what do you think?

func turnstilectlExec(args []string, commandMap map[string]TurnstilectlCommand, logger *slog.Logger) (TurnstilectlCommand, error) {
	if len(args) < 2 {
		return TurnstilectlCommand{}, fmt.Errorf("no command supplied")
	}

	// Set up signals so we can always gracefully exit and close down all connections before dying

	signalCtx, cancelSignals := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM)

	// not useful in shiutting the server down since its a client.
	// but useful if we stop a straming operation might need to delete some file in the server or something.

	defer cancelSignals()

	grpcAddress := os.Getenv("TURNSTILE_GRPC_ENDPOINT")
	if grpcAddress == "" {
		grpcAddress = "localhost:50052"
	}

	conn, err := grpc.NewClient(
		grpcAddress,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		logger.Error("was not able to initalize client - server connection with api", "error", err)
		return TurnstilectlCommand{}, err
	}

	defer conn.Close()

	// now creatre the grpc job service client object, so we can call methods.
	grpcClient := turnstilev1.NewJobServiceClient(conn)
	logger.Info("turnstilectl connected to control plane", "address", grpcAddress)

	// read the map based on the input arguments
	command, ok := commandMap[args[1]]
	if !ok {
		return TurnstilectlCommand{}, fmt.Errorf("unknown command %q", args[1])
		// I  should echo back the command that run suecfully or unsucessfully depends on subcommands
	}

	// Parse the flags belonging to the selected command.
	// this insane manouver works, because go doesnt destoyr memory when out of scope
	// so the flad variables are kept alive since the funcitonexecute is kept alive!
	// if this was c, yeah this shit wasnt wokring. Thank you go
	if err := command.flagSet.Parse(args[2:]); err != nil {
		return command, fmt.Errorf("%s: %w", command.errorMessage, err)
	}
	if command.flagSet.NArg() != 0 {
		return command, fmt.Errorf("%s: unexpected arguments: %v", command.errorMessage, command.flagSet.Args())
	}

	if err := command.execute(signalCtx, grpcClient, logger); err != nil {
		return command, fmt.Errorf("%s: %w", command.errorMessage, err)
	}

	return command, nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if len(os.Args) < 2 {
		fmt.Println("turnstilectl v0.01 usage: turnstilectl <submit|get>")
		os.Exit(1)
	}

	commandMap := GenerateTurnstilectlCommandMap()

	// Parse the arguments and supply them to execute.
	if _, err := turnstilectlExec(os.Args, commandMap, logger); err != nil {
		logger.Error("turnstilectl command failed", "error", err)
		os.Exit(1)
	}
}
