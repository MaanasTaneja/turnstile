package postgres

import "time"

type Config struct {
	ApplicationName   string
	MaxConns          int32
	MinConns          int32
	MaxConnLifetime   time.Duration
	MinConnLifetime   time.Duration
	MaxConnIdleTime   time.Duration
	HealthCheckPeriod time.Duration
	ConnectTimeout    time.Duration

	InitializationTimeout time.Duration
}

func DefaultConfig() *Config {
	return &Config{
		MaxConns:              int32(25),
		MinConns:              int32(5),
		MaxConnLifetime:       time.Hour,
		MinConnLifetime:       30 * time.Minute,
		MaxConnIdleTime:       15 * time.Minute,
		HealthCheckPeriod:     time.Minute,
		ConnectTimeout:        15 * time.Second,
		InitializationTimeout: 30 * time.Second,
	}
}
