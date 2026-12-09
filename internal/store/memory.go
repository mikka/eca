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
	State             State      `json:"state"`
	Finished          bool       `json:"finished"`
	TotalMessages     int64      `json:"total_messages"`
	DuplicateMessages int64      `json:"duplicate_messages"`
	FailedMessages    int64      `json:"failed_messages"`
	StartedAt         *time.Time `json:"started_at"`
	FinishedAt        *time.Time `json:"finished_at"`
	Error             string     `json:"error"`
}

// MessageRecord pairs a deduplication fingerprint with a normalized sender address.
type MessageRecord struct {
	Fingerprint string
	Sender      string
}

// Batch holds parsed messages and error counts from a worker before storage.
type Batch struct {
	Messages   []MessageRecord
	Duplicates int64
	Failed     int64
}

// BatchResult reports exact counts applied by the store after deduplication.
type BatchResult struct {
	Processed  int64
	Duplicates int64
	Failed     int64
}

// SenderCount pairs a normalized sender email address with its message count.
type SenderCount struct {
	Sender string `json:"sender"`
	Count  int64  `json:"count"`
}

// MemoryStore stores ingestion status and sender counts safely in memory.
type MemoryStore struct {
	mu                sync.RWMutex
	state             State
	totalMessages     int64
	duplicateMessages int64
	failedMessages    int64
	startedAt         *time.Time
	finishedAt        *time.Time
	errMsg            string
	senders           map[string]int64
	seen              map[string]struct{}
}

// NewMemoryStore creates an initialized MemoryStore in the idle state.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		state:   StateIdle,
		senders: make(map[string]int64),
		seen:    make(map[string]struct{}),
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
	s.duplicateMessages = 0
	s.failedMessages = 0
	s.startedAt = &ts
	s.finishedAt = nil
	s.errMsg = ""
	s.senders = make(map[string]int64)
	s.seen = make(map[string]struct{})
	return true, nil
}

// RecordBatch deduplicates messages and updates counters and sender totals atomically.
func (s *MemoryStore) RecordBatch(ctx context.Context, batch Batch) (BatchResult, error) {
	if err := ctx.Err(); err != nil {
		return BatchResult{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var processed int64
	dups := batch.Duplicates
	for _, msg := range batch.Messages {
		if msg.Fingerprint != "" {
			if _, exists := s.seen[msg.Fingerprint]; exists {
				dups++
				continue
			}
			s.seen[msg.Fingerprint] = struct{}{}
		}
		processed++
		s.senders[msg.Sender]++
	}

	s.totalMessages += processed
	s.duplicateMessages += dups
	s.failedMessages += batch.Failed

	return BatchResult{
		Processed:  processed,
		Duplicates: dups,
		Failed:     batch.Failed,
	}, nil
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
		State:             s.state,
		Finished:          s.state == StateCompleted,
		TotalMessages:     s.totalMessages,
		DuplicateMessages: s.duplicateMessages,
		FailedMessages:    s.failedMessages,
		StartedAt:         copyTimePtr(s.startedAt),
		FinishedAt:        copyTimePtr(s.finishedAt),
		Error:             s.errMsg,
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
