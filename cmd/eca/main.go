// Command eca runs the Enron email ingestion HTTP service.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mikka/eca/internal/config"
	"github.com/mikka/eca/internal/httpapi"
	"github.com/mikka/eca/internal/ingest"
	"github.com/mikka/eca/internal/metrics"
	"github.com/mikka/eca/internal/source"
	"github.com/mikka/eca/internal/store"
)

type datasetSource interface {
	ingest.Source
	httpapi.ReadinessChecker
}

func main() {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	src := selectSource(cfg.DataPath, logger)
	st := store.NewMemoryStore()
	reg := metrics.NewRegistry()

	svc := ingest.NewService(
		src,
		st,
		ingest.WithWorkers(cfg.Workers),
		ingest.WithBatchSize(cfg.BatchSize),
		ingest.WithLogger(logger),
		ingest.WithObserver(reg),
	)

	handler := httpapi.NewHandler(
		svc,
		httpapi.WithLogger(logger),
		httpapi.WithReadinessChecker(src),
		httpapi.WithMetrics(reg),
		httpapi.WithMetricsHandler(reg),
	)

	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server starting",
			"addr", cfg.Addr,
			"data_path", cfg.DataPath,
			"workers", cfg.Workers,
			"batch_size", cfg.BatchSize,
		)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server failed", "error", err)
			svc.Close()
			os.Exit(1)
		}
	case <-sigCtx.Done():
		logger.Info("shutdown signal received")
		handler.SetReady(false)

		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("http server shutdown failed", "error", err)
		}

		svc.Close()
		logger.Info("service stopped")
	}
}

func selectSource(path string, logger *slog.Logger) datasetSource {
	info, err := os.Stat(path)
	if err == nil {
		if info.IsDir() {
			return source.NewDirSource(path)
		}
		return source.NewTarGzSource(path)
	}

	logger.Warn("data path is not accessible at startup", "data_path", path, "error", err)
	lower := strings.ToLower(path)
	if strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz") {
		return source.NewTarGzSource(path)
	}
	return source.NewDirSource(path)
}
