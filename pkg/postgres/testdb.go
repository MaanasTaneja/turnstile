package postgres

import (
	"io"
	"log/slog"
	"os"
	"testing"
	"time"
)

const defaultTestDatabaseURL = "postgres://maanas:maanas@localhost:5432/turnstile?sslmode=disable"

// NewTestDB connects to the compose test database and closes it when the test ends.
// Set TURNSTILE_TEST_DATABASE_URL to use a different database.
func NewTestDB(t *testing.T) *Postgres {
	t.Helper()

	url := os.Getenv("TURNSTILE_TEST_DATABASE_URL")
	if url == "" {
		url = defaultTestDatabaseURL
	}

	cfg := DefaultConfig()
	cfg.ApplicationName = "turnstile-test"
	cfg.InitializationTimeout = 5 * time.Second

	db, err := New(t.Context(), url, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("connect to test database (is `docker compose up -d` running?): %v", err)
	}
	t.Cleanup(db.Pool.Close)

	return db
}
