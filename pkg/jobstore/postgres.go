package jobstore

// This represents the whole store object, postgres opening and closing happened here
// and then can have multiple other files in this package that handle crud for different things
// but the store objects is created in one file here.

import (
	"context"
	"log/slog"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct {
	// we should store the connection pool here
	// in each function wehre we require to use the db, acquire a connection
	// defer releasing it from the pool itself once pool is initialized.
	// a pool is a cachebility mechanism, if an already existing conneciton to db exists
	// we should reuse that, lik emultiple handles instead of creating new conns
	pool   *pgxpool.Pool
	logger *slog.Logger
}

func New(logger *slog.Logger, connPool *pgxpool.Pool) *PostgresStore {
	// Build and return a postgres store.
	return &PostgresStore{
		logger: logger,
		pool:   connPool,
	}
}

// Return the table columns
func (p *PostgresStore) listTableColumns(ctx context.Context, table string, exclusionList []string) ([]string, error) {
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Error("postgres not available", "error", err)
		return nil, err
	}

	rows, err := p.pool.Query(
		ctx,
		`
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = $1
			AND table_name = $2
		ORDER BY ordinal_position 
		`,
		"public",
		table,
	)
	if err != nil {
		p.logger.Error("could not fetch table columns", "error", err)
		return nil, err
	}

	defer rows.Close()

	var columns []string

	for rows.Next() {
		var column string

		if err := rows.Scan(&column); err != nil {
			p.logger.Error("could not fetch table columns during loop", "error", err)
			return nil, err
		}

		if slices.Contains(exclusionList, column) {
			continue // Skip if column in exclusion list.
		}

		columns = append(columns, column)
	}

	if err := rows.Err(); err != nil {
		p.logger.Error("could not fetch table columns rows error", "error", err)
		return nil, err
	}

	return columns, nil
}
