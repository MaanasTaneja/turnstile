package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const defaultTestDatabaseURL = "postgres://maanas:maanas@localhost:5432/turnstile?sslmode=disable"

// unreachableURL points at a port nothing listens on, so every ping fails.
const unreachableURL = "postgres://x:x@127.0.0.1:1/x?sslmode=disable"

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// newTestDB connects to the compose database and closes it when the test ends.
func newTestDB(t *testing.T) *Postgres {
	t.Helper()

	url := os.Getenv("TURNSTILE_TEST_DATABASE_URL")
	if url == "" {
		url = defaultTestDatabaseURL
	}

	cfg := DefaultConfig()
	cfg.ApplicationName = "turnstile-test"
	cfg.InitializationTimeout = 5 * time.Second

	db, err := New(t.Context(), url, cfg, discardLogger)
	if err != nil {
		t.Fatalf("connect to test database (is `docker compose up -d` running?): %v", err)
	}
	t.Cleanup(db.Pool.Close)

	return db
}

// testNamespace returns a unique tenant name and deletes that tenant when the test ends.
func testNamespace(t *testing.T, db *Postgres) string {
	t.Helper()

	ns := fmt.Sprintf("test-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = db.Pool.Exec(ctx, `DELETE FROM tenants WHERE namespace = $1`, ns)
	})

	return ns
}

func insertTenant(ctx context.Context, db DBTX, ns string) error {
	_, err := db.Exec(ctx, `INSERT INTO tenants (namespace) VALUES ($1)`, ns)
	return err
}

func tenantExists(t *testing.T, db *Postgres, ns string) bool {
	t.Helper()

	var exists bool
	err := db.Pool.QueryRow(
		t.Context(),
		`SELECT EXISTS (SELECT 1 FROM tenants WHERE namespace = $1)`,
		ns,
	).Scan(&exists)
	if err != nil {
		t.Fatalf("check tenant exists: %v", err)
	}

	return exists
}

func TestNewAndReady(t *testing.T) {
	db := newTestDB(t)

	if err := db.Ready(t.Context()); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	var appName string
	if err := db.Pool.QueryRow(t.Context(), `SHOW application_name`).Scan(&appName); err != nil {
		t.Fatalf("read application_name: %v", err)
	}
	if appName != "turnstile-test" {
		t.Errorf("application_name: got %q, want %q", appName, "turnstile-test")
	}
}

func TestNewFailsWhenUnreachable(t *testing.T) {
	cfg := DefaultConfig()
	cfg.InitializationTimeout = 2 * time.Second

	start := time.Now()
	db, err := New(t.Context(), unreachableURL, cfg, discardLogger)
	if err == nil {
		db.Pool.Close()
		t.Fatal("expected an error for an unreachable database, got nil")
	}
	if db != nil {
		t.Error("expected a nil *Postgres when New fails")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("New took %v; it should give up near the 2s InitializationTimeout", elapsed)
	}
}

func TestNewStopsOnCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // already cancelled, like Ctrl-C during startup

	start := time.Now()
	db, err := New(ctx, unreachableURL, nil, discardLogger)
	if err == nil {
		db.Pool.Close()
		t.Fatal("expected an error for a cancelled context, got nil")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("New took %v after cancellation; it should return immediately", elapsed)
	}
}

func TestWithTxCommits(t *testing.T) {
	db := newTestDB(t)
	ns := testNamespace(t, db)

	err := db.WithTx(t.Context(), func(tx pgx.Tx) error {
		return insertTenant(t.Context(), tx, ns)
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}

	if !tenantExists(t, db, ns) {
		t.Error("tenant missing: the transaction should have committed")
	}
}

func TestWithTxRollsBackOnError(t *testing.T) {
	db := newTestDB(t)
	ns := testNamespace(t, db)
	boom := errors.New("boom")

	err := db.WithTx(t.Context(), func(tx pgx.Tx) error {
		if err := insertTenant(t.Context(), tx, ns); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx error: got %v, want %v", err, boom)
	}

	if tenantExists(t, db, ns) {
		t.Error("tenant exists: the transaction should have rolled back")
	}
}

func TestWithTxRollsBackOnPanic(t *testing.T) {
	db := newTestDB(t)
	ns := testNamespace(t, db)

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected the panic to propagate out of WithTx")
			}
		}()

		_ = db.WithTx(t.Context(), func(tx pgx.Tx) error {
			if err := insertTenant(t.Context(), tx, ns); err != nil {
				return err
			}
			panic("boom")
		})
	}()

	if tenantExists(t, db, ns) {
		t.Error("tenant exists: the transaction should have rolled back on panic")
	}
}

func TestErrorHelpers(t *testing.T) {
	db := newTestDB(t)
	ctx := t.Context()

	t.Run("unique violation", func(t *testing.T) {
		ns := testNamespace(t, db)
		if err := insertTenant(ctx, db.Pool, ns); err != nil {
			t.Fatalf("first insert: %v", err)
		}

		err := insertTenant(ctx, db.Pool, ns)
		if !IsUniqueViolation(err) {
			t.Errorf("IsUniqueViolation(%v) = false, want true", err)
		}
		if IsForeignKeyViolation(err) || IsCheckViolation(err) || IsNoRows(err) {
			t.Errorf("unique violation matched another helper: %v", err)
		}
	})

	t.Run("foreign key violation", func(t *testing.T) {
		_, err := db.Pool.Exec(
			ctx,
			`INSERT INTO jobs (status, namespace) VALUES ('queued', $1)`,
			fmt.Sprintf("no-such-tenant-%d", time.Now().UnixNano()),
		)
		if !IsForeignKeyViolation(err) {
			t.Errorf("IsForeignKeyViolation(%v) = false, want true", err)
		}
	})

	t.Run("check violation", func(t *testing.T) {
		ns := testNamespace(t, db)
		_, err := db.Pool.Exec(ctx, `INSERT INTO tenants (namespace, share) VALUES ($1, 0)`, ns)
		if !IsCheckViolation(err) {
			t.Errorf("IsCheckViolation(%v) = false, want true", err)
		}
	})

	t.Run("no rows", func(t *testing.T) {
		var share int
		err := db.Pool.QueryRow(
			ctx,
			`SELECT share FROM tenants WHERE namespace = $1`,
			"definitely-not-a-tenant",
		).Scan(&share)
		if !IsNoRows(err) {
			t.Errorf("IsNoRows(%v) = false, want true", err)
		}
	})

	t.Run("non-postgres errors match nothing", func(t *testing.T) {
		for _, err := range []error{nil, errors.New("plain error")} {
			if IsUniqueViolation(err) || IsForeignKeyViolation(err) || IsCheckViolation(err) || IsNoRows(err) {
				t.Errorf("a helper matched %v", err)
			}
		}
	})
}
