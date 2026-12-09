package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestMemoryStoreLifecycleAndReset(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	if err := st.Check(ctx); err != nil {
		t.Fatalf("Check error: %v", err)
	}

	status, err := st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.State != StateIdle || status.Finished {
		t.Fatalf("initial status = %+v, want idle and not finished", status)
	}

	t0 := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	started, err := st.TryStart(ctx, t0)
	if err != nil || !started {
		t.Fatalf("first TryStart = (%v, %v), want (true, nil)", started, err)
	}

	// Second TryStart while running must return false.
	startedAgain, err := st.TryStart(ctx, t0.Add(time.Second))
	if err != nil || startedAgain {
		t.Fatalf("second TryStart = (%v, %v), want (false, nil)", startedAgain, err)
	}

	if err := st.RecordBatch(ctx, Batch{
		Processed: 3,
		Failed:    1,
		Senders:   map[string]int64{"a@enron.com": 2, "b@enron.com": 1},
	}); err != nil {
		t.Fatalf("RecordBatch error: %v", err)
	}

	if err := st.Finish(ctx, StateCompleted, t0.Add(2*time.Second), ""); err != nil {
		t.Fatalf("Finish error: %v", err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if !status.Finished || status.State != StateCompleted || status.TotalMessages != 3 || status.FailedMessages != 1 {
		t.Fatalf("completed status = %+v", status)
	}

	// Restarting after completion resets prior metrics.
	restarted, err := st.TryStart(ctx, t0.Add(3*time.Second))
	if err != nil || !restarted {
		t.Fatalf("TryStart after completion = (%v, %v), want (true, nil)", restarted, err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.Finished || status.State != StateRunning || status.TotalMessages != 0 || status.FailedMessages != 0 {
		t.Fatalf("reset status = %+v", status)
	}

	top, err := st.TopSenders(ctx, 10)
	if err != nil {
		t.Fatalf("TopSenders error: %v", err)
	}
	if len(top) != 0 {
		t.Fatalf("TopSenders after reset = %v, want empty", top)
	}
}

func TestMemoryStoreTopSendersTieBreakAndConcurrency(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	if _, err := st.TryStart(ctx, time.Now()); err != nil {
		t.Fatalf("TryStart error: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = st.RecordBatch(ctx, Batch{
				Processed: 4,
				Senders: map[string]int64{
					"charlie@enron.com": 1,
					"alice@enron.com":   2,
					"bob@enron.com":     1,
				},
			})
		}()
	}
	wg.Wait()

	top, err := st.TopSenders(ctx, 2)
	if err != nil {
		t.Fatalf("TopSenders error: %v", err)
	}
	if len(top) != 2 {
		t.Fatalf("len(top) = %d, want 2", len(top))
	}
	if top[0].Sender != "alice@enron.com" || top[0].Count != 16 {
		t.Errorf("top[0] = %+v, want alice@enron.com:16", top[0])
	}
	// bob and charlie tie at 8; bob comes first alphabetically.
	if top[1].Sender != "bob@enron.com" || top[1].Count != 8 {
		t.Errorf("top[1] = %+v, want bob@enron.com:8", top[1])
	}
}

func TestMemoryStoreCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	st := NewMemoryStore()
	if err := st.Check(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Check error = %v, want context.Canceled", err)
	}
	if _, err := st.Status(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Status error = %v, want context.Canceled", err)
	}
	if _, err := st.TopSenders(ctx, 10); !errors.Is(err, context.Canceled) {
		t.Errorf("TopSenders error = %v, want context.Canceled", err)
	}
}
