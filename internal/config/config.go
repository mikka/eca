// Package config loads and validates runtime settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	defaultAddr            = ":8080"
	defaultDataPath        = "./data/maildir"
	defaultBatchSize       = 500
	defaultShutdownTimeout = 10 * time.Second
)

// Config holds runtime settings for the service.
type Config struct {
	Addr            string
	DataPath        string
	Workers         int
	BatchSize       int
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
}

// LoadFromEnv reads service settings from process environment variables.
func LoadFromEnv() (Config, error) {
	return Load(os.LookupEnv)
}

// Load reads and validates service settings using the given lookup function.
func Load(lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{
		Addr:            defaultAddr,
		DataPath:        defaultDataPath,
		Workers:         max(runtime.NumCPU(), 1),
		BatchSize:       defaultBatchSize,
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: defaultShutdownTimeout,
	}

	if v, ok := lookup("ECA_ADDR"); ok {
		cfg.Addr = strings.TrimSpace(v)
	}
	if cfg.Addr == "" {
		return Config{}, errors.New("ECA_ADDR must not be empty")
	}

	if v, ok := lookup("ECA_DATA_PATH"); ok {
		cfg.DataPath = strings.TrimSpace(v)
	}
	if cfg.DataPath == "" {
		return Config{}, errors.New("ECA_DATA_PATH must not be empty")
	}

	if v, ok := lookup("ECA_WORKERS"); ok && strings.TrimSpace(v) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("ECA_WORKERS must be a positive integer: %q", v)
		}
		cfg.Workers = n
	}

	if v, ok := lookup("ECA_BATCH_SIZE"); ok && strings.TrimSpace(v) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("ECA_BATCH_SIZE must be a positive integer: %q", v)
		}
		cfg.BatchSize = n
	}

	if v, ok := lookup("ECA_LOG_LEVEL"); ok && strings.TrimSpace(v) != "" {
		lvl, err := parseLogLevel(v)
		if err != nil {
			return Config{}, err
		}
		cfg.LogLevel = lvl
	}

	if v, ok := lookup("ECA_SHUTDOWN_TIMEOUT"); ok && strings.TrimSpace(v) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("ECA_SHUTDOWN_TIMEOUT must be a positive duration: %q", v)
		}
		cfg.ShutdownTimeout = d
	}

	return cfg, nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("ECA_LOG_LEVEL must be debug, info, warn, or error: %q", raw)
	}
}
