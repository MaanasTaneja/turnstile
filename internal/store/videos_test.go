package store

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestVideoStorage(t *testing.T) {
	databaseURL := os.Getenv("REPLAY_TEST_DATABASE_URL")
	if databaseURL == "" {
		databaseURL = "postgres://maanas:maanas@localhost:5432/replay?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}

	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	store := New(logger, pool)

	input := &replayv1.Video{
		StorageUri: fmt.Sprintf(
			"test://video/%d",
			time.Now().UnixNano(),
		),
		Status:          replayv1.VideoStatus_VIDEO_STATUS_UPLOADED,
		OrignalFilename: "test-video.mp4",
		ContentType:     "video/mp4",
		StoredBytes:     12345,
		Sha256:          "test-sha256",
	}

	id, err := store.UpsertVideo(ctx, input)
	if err != nil {
		t.Fatalf("create video: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cleanupCancel()

		_, _ = pool.Exec(
			cleanupCtx,
			`DELETE FROM videos WHERE id = $1`,
			id,
		)
	})

	got, err := store.GetVideoByID(ctx, int64(id))
	if err != nil {
		t.Fatalf("get video: %v", err)
	}

	if got == nil {
		t.Fatal("expected video, got nil")
	}

	if got.GetId() != int64(id) {
		t.Errorf("id: got %d, want %d", got.GetId(), id)
	}

	if got.GetStorageUri() != input.GetStorageUri() {
		t.Errorf(
			"storage URI: got %q, want %q",
			got.GetStorageUri(),
			input.GetStorageUri(),
		)
	}

	if got.GetStatus() != input.GetStatus() {
		t.Errorf(
			"status: got %s, want %s",
			got.GetStatus(),
			input.GetStatus(),
		)
	}

}
