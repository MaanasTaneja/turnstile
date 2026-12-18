package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// this one will dfine the command map stuff, i would say a registry is probably better?
// have main liek create ths comands regsitry
// and in the main we can define the core thigns each command needs?
// yeah thats good design i think
// in main you can be like create command regiustry
// and then commandRegistyr.AddCommand()

const _numCommands = 2

type TurnstilectlCommand struct {
	flagSet      *flag.FlagSet
	errorMessage string

	execute func(ctx context.Context,
		client turnstilev1.JobServiceClient,
		logger *slog.Logger,
	) error
	// Execute is a type of fucntion of this setup, so when I create
	//  a turnstilectl command i can do it like ths, store the actual funciton inside this command
}

func GenerateTurnstilectlCommandMap() map[string]TurnstilectlCommand {
	commands := make(map[string]TurnstilectlCommand, _numCommands)

	// Submit

	submitCommand := flag.NewFlagSet("submit", flag.ContinueOnError)
	submitScript := submitCommand.String("f", "", "path to the python script to run")
	submitRequirements := submitCommand.String("r", "", "optional path to a requirements.txt")
	submitNamespace := submitCommand.String("namespace", "default", "tenant namespace")
	submitPool := submitCommand.String("pool", "", "pool to run in (empty = default)")

	commands["submit"] = TurnstilectlCommand{
		flagSet:      submitCommand,
		errorMessage: "usage: turnstilectl submit -f <script.py> [-r requirements.txt] [-namespace ns] [-pool name]",
		execute: func(ctx context.Context, client turnstilev1.JobServiceClient, logger *slog.Logger) error {
			if *submitScript == "" {
				return fmt.Errorf("script path is required")
			}

			script, err := os.ReadFile(*submitScript)
			if err != nil {
				return fmt.Errorf("read script: %w", err)
			}

			var requirements []string
			if *submitRequirements != "" {
				requirements, err = readRequirements(*submitRequirements)
				if err != nil {
					return err
				}
			}

			submitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			job, err := client.CreateJob(submitCtx, &turnstilev1.Job{
				TenantMeta: &turnstilev1.TenantMeta{Namespace: *submitNamespace},
				Meta:       &turnstilev1.Meta{Name: *submitScript},
				Spec: &turnstilev1.Job_Spec{
					Script:       string(script),
					Requirements: requirements,
					Pool:         *submitPool,
				},
			})
			if err != nil {
				return fmt.Errorf("submit job: %w", err)
			}

			fmt.Printf("submitted job %s\n", job.GetUuid())
			return nil
		},
	}

	// Get

	getCommand := flag.NewFlagSet("get", flag.ContinueOnError)
	getUUID := getCommand.String("uuid", "", "job uuid")
	getNamespace := getCommand.String("namespace", "default", "tenant namespace")

	commands["get"] = TurnstilectlCommand{
		flagSet:      getCommand,
		errorMessage: "usage: turnstilectl get -uuid <job-uuid> [-namespace ns]",
		execute: func(ctx context.Context, client turnstilev1.JobServiceClient, logger *slog.Logger) error {
			if *getUUID == "" {
				return fmt.Errorf("job uuid is required")
			}

			getCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			job, err := client.GetJob(getCtx, &turnstilev1.GetRequest{
				TenantMeta: &turnstilev1.TenantMeta{Namespace: *getNamespace},
				Uuid:       *getUUID,
			})
			if err != nil {
				return fmt.Errorf("get job %s: %w", *getUUID, err)
			}

			out, err := protojson.MarshalOptions{Multiline: true}.Marshal(job)
			if err != nil {
				return fmt.Errorf("encode job: %w", err)
			}

			fmt.Println(string(out))
			return nil
		},
	}

	return commands
}

// readRequirements reads a requirements.txt into pip specs, skipping blanks and comments.
func readRequirements(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open requirements: %w", err)
	}
	defer file.Close()

	var requirements []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		requirements = append(requirements, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read requirements: %w", err)
	}

	return requirements, nil
}
