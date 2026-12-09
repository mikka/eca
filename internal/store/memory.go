// Package store persists ingestion run status and sender message counts.
package store

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"time"
)

// State represents the current lifecycle stage of an ingestion run.
type State string

const (
	StateIdle      State = "idle"
	StateRunning   State = "running"
	StateCompleted State = "completed"
	StateFailed    State = "failed"
)

// RunStatus holds a snapshot of ingestion progress and totals.
type RunStatus struct {
	State          State      `json:"state"`
	Finished       bool       `json:"finished"`
	TotalMessages  int64      `json:"total_messages"`
	FailedMessages int64      `json:"failed_messages"`
	StartedAt      *time.Time `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at"`
	Error          string     `json:"error"`
}

// Batch holds aggregated counts from a worker before storage.
type Batch struct {
	Processed int64
	Failed    int64
	Senders   map[string]int64
}

// SenderCount pairs a normalized sender email address with its message count.
type SenderCount struct {
	Sender string `json:"sender"`
	Count  int64  `json:"count"`
}

// MemoryStore stores ingestion status and sender counts safely in memory.
type MemoryStore struct {
	mu             sync.RWMutex
	state          State
	totalMessages  int64
	failedMessages int64
	startedAt      *time.Time
	finishedAt     *time.Time
	errMsg         string
	senders        map[string]int64
}

// NewMemoryStore creates an initialized MemoryStore in the idle state.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		state:   StateIdle,
		senders: make(map[string]int64),
	}
}

// Check confirms that the in-memory store is ready for requests.
func (s *MemoryStore) Check(ctx context.Context) error {
	return ctx.Err()
}

// Close releases store resources.
func (s *MemoryStore) Close() error {
	return nil
}

// TryStart moves the store to the running state and clears prior run data.
// If the store is already running, TryStart returns false without changes.
func (s *MemoryStore) TryStart(ctx context.Context, startedAt time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state == StateRunning {
		return false, nil
	}

	ts := startedAt.UTC()
	s.state = StateRunning
	s.totalMessages = 0
	s.failedMessages = 0
	s.startedAt = &ts
	s.finishedAt = nil
	s.errMsg = ""
	s.senders = make(map[string]int64)
	return true, nil
}

// RecordBatch adds processed totals, failed totals, and sender counts atomically.
func (s *MemoryStore) RecordBatch(ctx context.Context, batch Batch) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.totalMessages += batch.Processed
	s.failedMessages += batch.Failed
	for sender, count := range batch.Senders {
		s.senders[sender] += count
	}
	return nil
}

// Finish marks the current ingestion run as completed or failed.
func (s *MemoryStore) Finish(ctx context.Context, state State, finishedAt time.Time, errMsg string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	ts := finishedAt.UTC()
	s.state = state
	s.finishedAt = &ts
	s.errMsg = errMsg
	return nil
}

// Status returns a consistent snapshot of the current ingestion run.
func (s *MemoryStore) Status(ctx context.Context) (RunStatus, error) {
	if err := ctx.Err(); err != nil {
		return RunStatus{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	return RunStatus{
		State:          s.state,
		Finished:       s.state == StateCompleted,
		TotalMessages:  s.totalMessages,
		FailedMessages: s.failedMessages,
		StartedAt:      copyTimePtr(s.startedAt),
		FinishedAt:     copyTimePtr(s.finishedAt),
		Error:          s.errMsg,
	}, nil
}

// TopSenders returns at most limit senders ordered by count descending,
// then sender address ascending for deterministic ties.
func (s *MemoryStore) TopSenders(ctx context.Context, limit int) ([]SenderCount, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []SenderCount{}, nil
	}

	s.mu.RLock()
	result := make([]SenderCount, 0, len(s.senders))
	for sender, count := range s.senders {
		result = append(result, SenderCount{
			Sender: sender,
			Count:  count,
		})
	}
	s.mu.RUnlock()

	slices.SortFunc(result, func(a, b SenderCount) int {
		if c := cmp.Compare(b.Count, a.Count); c != 0 {
			return c
		}
		return strings.Compare(a.Sender, b.Sender)
	})

	if len(result) > limit {
		result = result[:limit]
	}
	return result, nil
}

func copyTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}
