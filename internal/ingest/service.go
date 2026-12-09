// Package ingest coordinates concurrent email dataset ingestion and metrics queries.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"github.com/mikka/eca/internal/email"
	"github.com/mikka/eca/internal/source"
	"github.com/mikka/eca/internal/store"
)

const (
	defaultBatchSize = 500
	queueMultiplier  = 4
	finishTimeout    = 5 * time.Second
)

// ErrAlreadyRunning indicates that an ingestion run is currently active.
var ErrAlreadyRunning = errors.New("ingestion is already running")

// ErrServiceClosed indicates that the service is shutting down.
var ErrServiceClosed = errors.New("ingestion service is closed")

// Source streams dataset entries into the ingestion pipeline.
type Source interface {
	Emit(ctx context.Context, send func(source.Entry) error) error
}

// RunRepository manages ingestion lifecycle state and status snapshots.
type RunRepository interface {
	TryStart(ctx context.Context, startedAt time.Time) (bool, error)
	Finish(ctx context.Context, state store.State, finishedAt time.Time, errMsg string) error
	Status(ctx context.Context) (store.RunStatus, error)
}

// SenderRepository records sender batches and queries top senders.
type SenderRepository interface {
	RecordBatch(ctx context.Context, batch store.Batch) (store.BatchResult, error)
	TopSenders(ctx context.Context, limit int) ([]store.SenderCount, error)
}

// Store composes run lifecycle storage and sender count storage.
type Store interface {
	RunRepository
	SenderRepository
}

// Observer receives lifecycle events for telemetry and metrics.
type Observer interface {
	OnIngestionStart()
	OnBatchRecorded(processed, duplicates, failed int64)
	OnIngestionFinish(state store.State, duration time.Duration)
}

// Option configures a Service.
type Option func(*Service)

// WithWorkers sets the number of concurrent ingestion workers.
func WithWorkers(n int) Option {
	return func(s *Service) {
		if n > 0 {
			s.workers = n
		}
	}
}

// WithBatchSize sets how many messages each worker buffers before storage.
func WithBatchSize(n int) Option {
	return func(s *Service) {
		if n > 0 {
			s.batchSize = n
		}
	}
}

// WithLogger sets the structured logger for the service.
func WithLogger(l *slog.Logger) Option {
	return func(s *Service) {
		if l != nil {
			s.logger = l
		}
	}
}

// WithObserver attaches a telemetry observer to the service.
func WithObserver(o Observer) Option {
	return func(s *Service) {
		if o != nil {
			s.observer = o
		}
	}
}

// WithClock overrides the clock function for deterministic tests.
func WithClock(fn func() time.Time) Option {
	return func(s *Service) {
		if fn != nil {
			s.now = fn
		}
	}
}

// Service runs bounded-concurrency ingestion jobs and serves status queries.
type Service struct {
	src       Source
	store     Store
	workers   int
	batchSize int
	logger    *slog.Logger
	observer  Observer
	now       func() time.Time

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// NewService creates a Service with explicit dependencies and options.
func NewService(src Source, st Store, opts ...Option) *Service {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{
		src:       src,
		store:     st,
		workers:   max(runtime.NumCPU(), 1),
		batchSize: defaultBatchSize,
		logger:    slog.New(slog.DiscardHandler),
		observer:  noopObserver{},
		now:       time.Now,
		ctx:       ctx,
		cancel:    cancel,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Start launches an asynchronous ingestion run.
// If a run is active, Start returns ErrAlreadyRunning.
// If a prior run finished, Start clears old results and begins a new run.
func (s *Service) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	startedAt := s.now().UTC()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrServiceClosed
	}

	started, err := s.store.TryStart(ctx, startedAt)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("cannot start ingestion run: %w", err)
	}
	if !started {
		s.mu.Unlock()
		return ErrAlreadyRunning
	}

	s.wg.Add(1)
	s.mu.Unlock()

	s.observer.OnIngestionStart()
	s.logger.Info("ingestion started", "workers", s.workers, "batch_size", s.batchSize)

	go s.run(startedAt)
	return nil
}

// Status returns the current ingestion state and message totals.
func (s *Service) Status(ctx context.Context) (store.RunStatus, error) {
	return s.store.Status(ctx)
}

// TopSenders returns at most limit top senders from the store.
func (s *Service) TopSenders(ctx context.Context, limit int) ([]store.SenderCount, error) {
	return s.store.TopSenders(ctx, limit)
}

// Close stops any active ingestion run and waits for all workers to exit.
func (s *Service) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.cancel()
	}
	s.mu.Unlock()

	s.wg.Wait()
}

func (s *Service) run(startedAt time.Time) {
	defer s.wg.Done()

	runCtx, cancelRun := context.WithCancel(s.ctx)
	defer cancelRun()

	jobs := make(chan source.Entry, s.workers*queueMultiplier)

	var (
		errMu    sync.Mutex
		fatalErr error
		workerWG sync.WaitGroup
	)
	recordFatal := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		errMu.Unlock()
		cancelRun()
	}

	for range s.workers {
		workerWG.Go(func() {
			if err := s.work(runCtx, jobs); err != nil {
				recordFatal(err)
			}
		})
	}

	emitErr := s.src.Emit(runCtx, func(entry source.Entry) error {
		select {
		case jobs <- entry:
			return nil
		case <-runCtx.Done():
			return runCtx.Err()
		}
	})
	close(jobs)
	workerWG.Wait()

	errMu.Lock()
	runErr := fatalErr
	errMu.Unlock()
	if runErr == nil {
		runErr = emitErr
	}

	finishedAt := s.now().UTC()
	duration := finishedAt.Sub(startedAt)

	finalState := store.StateCompleted
	errMsg := ""
	if runErr != nil {
		finalState = store.StateFailed
		errMsg = runErr.Error()
	}

	finishCtx, cancelFinish := context.WithTimeout(context.Background(), finishTimeout)
	defer cancelFinish()

	if finishErr := s.store.Finish(finishCtx, finalState, finishedAt, errMsg); finishErr != nil {
		s.logger.Error("cannot save ingestion finish state", "error", finishErr)
	}
	s.observer.OnIngestionFinish(finalState, duration)

	status, _ := s.store.Status(finishCtx)
	if finalState == store.StateCompleted {
		s.logger.Info("ingestion completed",
			"total_messages", status.TotalMessages,
			"duplicate_messages", status.DuplicateMessages,
			"failed_messages", status.FailedMessages,
			"duration_ms", duration.Milliseconds(),
		)
		return
	}

	s.logger.Error("ingestion failed",
		"error", errMsg,
		"total_messages", status.TotalMessages,
		"duplicate_messages", status.DuplicateMessages,
		"failed_messages", status.FailedMessages,
		"duration_ms", duration.Milliseconds(),
	)
}

func (s *Service) work(ctx context.Context, jobs <-chan source.Entry) error {
	messages := make([]store.MessageRecord, 0, s.batchSize)
	localSeen := make(map[string]struct{}, s.batchSize)
	var localDups int64
	var failed int64

	flush := func() error {
		if len(messages) == 0 && localDups == 0 && failed == 0 {
			return nil
		}
		batch := store.Batch{
			Messages:   messages,
			Duplicates: localDups,
			Failed:     failed,
		}
		res, err := s.store.RecordBatch(ctx, batch)
		if err != nil {
			return fmt.Errorf("cannot record batch: %w", err)
		}
		s.observer.OnBatchRecorded(res.Processed, res.Duplicates, res.Failed)

		messages = make([]store.MessageRecord, 0, s.batchSize)
		localSeen = make(map[string]struct{}, s.batchSize)
		localDups = 0
		failed = 0
		return nil
	}

	for entry := range jobs {
		if ctx.Err() != nil {
			continue
		}

		msg, err := parseEntry(entry)
		if err != nil {
			failed++
			s.logger.Debug("skipping email entry", "entry", entry.Name, "error", err)
		} else if _, dup := localSeen[msg.Fingerprint]; dup {
			localDups++
		} else {
			localSeen[msg.Fingerprint] = struct{}{}
			messages = append(messages, store.MessageRecord{
				Fingerprint: msg.Fingerprint,
				Sender:      msg.Sender,
			})
		}

		if len(messages)+int(localDups+failed) >= s.batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	return flush()
}

func parseEntry(entry source.Entry) (email.Message, error) {
	rc, err := entry.Open()
	if err != nil {
		return email.Message{}, err
	}
	defer func() { _ = rc.Close() }()

	return email.Parse(rc)
}

type noopObserver struct{}

func (noopObserver) OnIngestionStart()                            {}
func (noopObserver) OnBatchRecorded(int64, int64, int64)          {}
func (noopObserver) OnIngestionFinish(store.State, time.Duration) {}
