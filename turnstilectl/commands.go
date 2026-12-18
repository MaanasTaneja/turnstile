package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	replayv1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
)

// this one will dfine the command map stuff, i would say a registry is probably better?
// have main liek create ths comands regsitry
// and in the main we can define the core thigns each command needs?
// yeah thats good design i think
// in main you can be like create command regiustry
// and then commandRegistyr.AddCommand()

const _numCommands = 3

type ReplayctlCommand struct {
	flagSet      *flag.FlagSet
	errorMessage string

	execute func(ctx context.Context,
		client replayv1.ReplayServiceClient,
		logger *slog.Logger,
	) error
	// Execute is a type of fucntion of this setup, so when I create
	//  a replay ctl command i can do it like ths, store the actual funciton inside this replayctl command
}

func GenerateReplayctlCommandMap() map[string]ReplayctlCommand {
	commands := make(map[string]ReplayctlCommand, _numCommands)

	// Debug Video Query

	debugVideoQueryCommand := flag.NewFlagSet("debug-query", flag.ContinueOnError)
	queryid := debugVideoQueryCommand.Int(
		"id",
		0,
		"enter id to query from postgres",
	)

	commands["debug-query"] = ReplayctlCommand{
		flagSet:      debugVideoQueryCommand,
		errorMessage: "usage: replayctl debug-query -id <video-id>",
		execute: func(ctx context.Context, client replayv1.ReplayServiceClient, logger *slog.Logger) error {
			if *queryid <= 0 {
				return fmt.Errorf("video id must be greater than zero")
			}

			debugctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			video, err := client.Debug_VideoQuery(
				debugctx,
				&replayv1.DebugVideoQueryRequest{
					VideoId: int64(*queryid),
				},
			)

			if err != nil {
				return fmt.Errorf("query video %d: %w", *queryid, err)
			}

			if video.GetVideo() == nil {
				return fmt.Errorf("query video %d: server returned an empty video", *queryid)
			}

			fmt.Printf("Video has been queried, id: %d, storage uri: %s, sha: %s\n", video.Video.GetId(), video.Video.GetStorageUri(), video.Video.GetSha256())
			return nil
		},
	}

	// Debug Insert

	debugVideoInsertCommand := flag.NewFlagSet("debug-insert", flag.ContinueOnError)

	insertJsonFile := debugVideoInsertCommand.String(
		"json",
		"",
		"give the path to a file that we will read, and construct video record object",
	)

	commands["debug-insert"] = ReplayctlCommand{
		flagSet:      debugVideoInsertCommand,
		errorMessage: "usage: replayctl debug-insert -json <path>",
		execute: func(ctx context.Context, client replayv1.ReplayServiceClient, logger *slog.Logger) error {
			if *insertJsonFile == "" {
				return fmt.Errorf("json file path is required")
			}

			debugctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			data, err := os.ReadFile(*insertJsonFile)
			if err != nil {
				return fmt.Errorf("read video JSON file: %w", err)
			}

			var video replayv1.Video
			err = json.Unmarshal(data, &video)
			if err != nil {
				return fmt.Errorf("decode video JSON file: %w", err)
			}

			response, err := client.Debug_VideoInsert(
				debugctx,
				&replayv1.DebugVideoInsertRequest{
					Video: &video,
				},
			)

			if err != nil {
				return fmt.Errorf("insert video: %w", err)
			}

			fmt.Printf("Video has been inserted, id: %d\n", response.GetId())
			return nil
		},
	}

	// Debug Delete

	debugVideoDeleteCommand := flag.NewFlagSet("debug-delete", flag.ContinueOnError)

	deleteid := debugVideoDeleteCommand.Int(
		"id",
		0,
		"which id to delete",
	)

	commands["debug-delete"] = ReplayctlCommand{
		flagSet:      debugVideoDeleteCommand,
		errorMessage: "usage: replayctl debug-delete -id <video-id>",
		execute: func(ctx context.Context, client replayv1.ReplayServiceClient, logger *slog.Logger) error {
			if *deleteid <= 0 {
				return fmt.Errorf("video id must be greater than zero")
			}

			debugctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			response, err := client.Debug_VideoDelete(
				debugctx,
				&replayv1.DebugVideoDeleteRequest{
					VideoId: int64(*deleteid),
				},
			)
			if err != nil {
				return fmt.Errorf("delete video %d: %w", *deleteid, err)
			}
			if !response.GetSucess() {
				return fmt.Errorf("delete video %d: server reported failure", *deleteid)
			}

			fmt.Printf("Video has been deleted, id: %d\n", *deleteid)
			return nil
		},
	}

	return commands
}
