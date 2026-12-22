package postgres

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const _connectAttempts = 5

type Postgres struct {
	Pool   *pgxpool.Pool
	logger *slog.Logger

	config *Config
}

func New(ctx context.Context, connString string, suppliedConfig *Config, logger *slog.Logger) (*Postgres, error) {
	poolConfig, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, err
	}

	if suppliedConfig == nil {
		suppliedConfig = DefaultConfig()
	}

	poolConfig.MaxConns = suppliedConfig.MaxConns
	poolConfig.MaxConnLifetime = suppliedConfig.MaxConnLifetime
	poolConfig.MaxConnIdleTime = suppliedConfig.MaxConnIdleTime
	poolConfig.HealthCheckPeriod = suppliedConfig.HealthCheckPeriod
	poolConfig.MinConns = suppliedConfig.MinConns
	poolConfig.ConnConfig.ConnectTimeout = suppliedConfig.ConnectTimeout

	if suppliedConfig.ApplicationName != "" {
		poolConfig.ConnConfig.RuntimeParams["application_name"] = suppliedConfig.ApplicationName
	}

	initContext, cancel := context.WithTimeout(ctx, suppliedConfig.InitializationTimeout)
	defer cancel()

	pool, err := pgxpool.NewWithConfig(initContext, poolConfig)
	if err != nil {
		return nil, err
	}

	var lastErr error

	// try this like 5 times.
	for i := range _connectAttempts {
		lastErr = pool.Ping(initContext)
		if lastErr != nil {
			logger.Warn("postgres ping failed", "attempt", i+1, "of", _connectAttempts, "error", lastErr)

			if i == _connectAttempts-1 {
				break // no point waiting after the last attempt
			}

			select {
			case <-initContext.Done():
				// revoked context, get out.
				pool.Close()
				return nil, lastErr
			case <-time.After(time.Duration(math.Pow(2, float64(i))) * time.Second):
				continue
			}
		} else {
			return &Postgres{
				Pool:   pool,
				logger: logger,
				config: suppliedConfig, // will be default if nothing supplied.
			}, nil
		}
	}

	pool.Close()
	return nil, lastErr
}

func (p *Postgres) Ready(ctx context.Context) error {
	readyContext, cancel := context.WithTimeout(ctx, p.config.InitializationTimeout)
	defer cancel()

	var lastErr error

	// try this like 5 times.
	for i := range _connectAttempts {
		lastErr = p.Pool.Ping(readyContext)
		if lastErr != nil {
			p.logger.Warn("postgres ping failed", "attempt", i+1, "of", _connectAttempts, "error", lastErr)

			if i == _connectAttempts-1 {
				break // no point waiting after the last attempt
			}

			select {
			case <-readyContext.Done():
				// revoked context, get out.
				return lastErr
			case <-time.After(time.Duration(math.Pow(2, float64(i))) * time.Second):
				continue
			}
		} else {
			return nil
		}
	}

	return lastErr
}

func (p *Postgres) WithTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// now run the supplied user instruction fcuntion.
	if err := fn(tx); err != nil {
		return err
	}

	return tx.Commit(ctx)
}
