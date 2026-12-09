// Package httpapi provides the HTTP transport layer for the ingestion service.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mikka/eca/internal/ingest"
	"github.com/mikka/eca/internal/store"
)

const defaultTopSendersLimit = 10

// Starter starts a dataset ingestion run.
type Starter interface {
	Start(ctx context.Context) error
}

// StatusReader reads the current ingestion status.
type StatusReader interface {
	Status(ctx context.Context) (store.RunStatus, error)
}

// TopSendersReader reads the highest-volume email senders.
type TopSendersReader interface {
	TopSenders(ctx context.Context, limit int) ([]store.SenderCount, error)
}

// IngestionService composes the service methods called by HTTP handlers.
type IngestionService interface {
	Starter
	StatusReader
	TopSendersReader
}

// ReadinessChecker checks whether external resources are ready for traffic.
type ReadinessChecker interface {
	Check(ctx context.Context) error
}

// HTTPMetrics records HTTP request counts and durations.
type HTTPMetrics interface {
	ObserveHTTPRequest(method, route string, statusCode int, duration time.Duration)
}

// Option configures a Handler.
type Option func(*Handler)

// WithLogger sets the structured logger for HTTP middleware and errors.
func WithLogger(l *slog.Logger) Option {
	return func(h *Handler) {
		if l != nil {
			h.logger = l
		}
	}
}

// WithReadinessChecker adds a check run by GET /readyz.
func WithReadinessChecker(c ReadinessChecker) Option {
	return func(h *Handler) {
		if c != nil {
			h.readiness = append(h.readiness, c)
		}
	}
}

// WithMetrics attaches an HTTP metrics recorder.
func WithMetrics(m HTTPMetrics) Option {
	return func(h *Handler) {
		h.metrics = m
	}
}

// WithMetricsHandler sets the HTTP handler mounted at GET /metrics.
func WithMetricsHandler(mh http.Handler) Option {
	return func(h *Handler) {
		h.metricsHandler = mh
	}
}

// Handler serves the service HTTP API and operational endpoints.
type Handler struct {
	svc            IngestionService
	readiness      []ReadinessChecker
	metrics        HTTPMetrics
	metricsHandler http.Handler
	logger         *slog.Logger
	notReady       atomic.Bool
	chain          http.Handler
}

// NewHandler creates an HTTP Handler with routes and middleware configured.
func NewHandler(svc IngestionService, opts ...Option) *Handler {
	h := &Handler{
		svc:    svc,
		logger: slog.New(slog.DiscardHandler),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /start", h.handleStart)
	mux.HandleFunc("GET /status", h.handleStatus)
	mux.HandleFunc("GET /top-senders", h.handleTopSenders)
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /readyz", h.handleReadyz)
	if h.metricsHandler != nil {
		mux.Handle("GET /metrics", h.metricsHandler)
	}

	h.chain = h.recoverMiddleware(h.observeMiddleware(mux))
	return h
}

// ServeHTTP dispatches HTTP requests through middleware and route handlers.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.chain.ServeHTTP(w, r)
}

// SetReady toggles readiness state for graceful shutdown draining.
func (h *Handler) SetReady(ready bool) {
	h.notReady.Store(!ready)
}

type startResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

type topSendersResponse struct {
	TopSenders []store.SenderCount `json:"top_senders"`
}

type healthResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func (h *Handler) handleStart(w http.ResponseWriter, r *http.Request) {
	err := h.svc.Start(r.Context())
	if err != nil {
		switch {
		case errors.Is(err, ingest.ErrAlreadyRunning):
			writeJSON(w, http.StatusConflict, errorResponse{Error: "Ingestion is already running."})
		case errors.Is(err, ingest.ErrServiceClosed):
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "Service is shutting down."})
		default:
			h.logger.Error("cannot start ingestion", "error", err)
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "Cannot start ingestion."})
		}
		return
	}

	writeJSON(w, http.StatusAccepted, startResponse{
		Status:  "started",
		Message: "Ingestion started.",
	})
}

func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
	status, err := h.svc.Status(r.Context())
	if err != nil {
		h.logger.Error("cannot read ingestion status", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "Cannot read ingestion status."})
		return
	}

	writeJSON(w, http.StatusOK, status)
}

func (h *Handler) handleTopSenders(w http.ResponseWriter, r *http.Request) {
	senders, err := h.svc.TopSenders(r.Context(), defaultTopSendersLimit)
	if err != nil {
		h.logger.Error("cannot read top senders", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "Cannot read top senders."})
		return
	}
	if senders == nil {
		senders = []store.SenderCount{}
	}

	writeJSON(w, http.StatusOK, topSendersResponse{TopSenders: senders})
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{Status: "ok"})
}

func (h *Handler) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if h.notReady.Load() {
		writeJSON(w, http.StatusServiceUnavailable, healthResponse{
			Status: "not_ready",
			Error:  "Service is shutting down.",
		})
		return
	}

	for _, check := range h.readiness {
		if err := check.Check(r.Context()); err != nil {
			h.logger.Warn("readiness check failed", "error", err)
			writeJSON(w, http.StatusServiceUnavailable, healthResponse{
				Status: "not_ready",
				Error:  "Service dependency is not ready.",
			})
			return
		}
	}

	writeJSON(w, http.StatusOK, healthResponse{Status: "ready"})
}

func (h *Handler) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				h.logger.Error("panic recovered in HTTP handler",
					"panic", rec,
					"path", r.URL.Path,
					"stack", string(debug.Stack()),
				)
				writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "Internal server error."})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) observeMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		next.ServeHTTP(rec, r)

		duration := time.Since(start)
		route := routeLabel(r.Pattern)
		if h.metrics != nil {
			h.metrics.ObserveHTTPRequest(r.Method, route, rec.status, duration)
		}

		h.logger.Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"route", route,
			"status", rec.status,
			"duration_ms", duration.Milliseconds(),
		)
	})
}

func routeLabel(pattern string) string {
	if pattern == "" {
		return "unmatched"
	}
	if _, path, ok := strings.Cut(pattern, " "); ok {
		return path
	}
	return pattern
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}
