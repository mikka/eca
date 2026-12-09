package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestMemoryStoreLifecycleAndReset(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer func() { _ = st.Close() }()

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

	res1, err := st.RecordBatch(ctx, Batch{
		Messages: []MessageRecord{
			{Fingerprint: "fp1", Sender: "a@enron.com"},
			{Fingerprint: "fp2", Sender: "a@enron.com"},
			{Fingerprint: "fp3", Sender: "b@enron.com"},
		},
		Failed: 1,
	})
	if err != nil {
		t.Fatalf("first RecordBatch error: %v", err)
	}
	if res1.Processed != 3 || res1.Duplicates != 0 || res1.Failed != 1 {
		t.Fatalf("first BatchResult = %+v, want {3 0 1}", res1)
	}

	// Cross-batch duplicate fp1 must be skipped and counted as duplicate.
	res2, err := st.RecordBatch(ctx, Batch{
		Messages: []MessageRecord{
			{Fingerprint: "fp1", Sender: "a@enron.com"},
		},
		Duplicates: 1,
	})
	if err != nil {
		t.Fatalf("second RecordBatch error: %v", err)
	}
	if res2.Processed != 0 || res2.Duplicates != 2 || res2.Failed != 0 {
		t.Fatalf("second BatchResult = %+v, want {0 2 0}", res2)
	}

	if err := st.Finish(ctx, StateCompleted, t0.Add(2*time.Second), ""); err != nil {
		t.Fatalf("Finish error: %v", err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if !status.Finished || status.State != StateCompleted || status.TotalMessages != 3 || status.DuplicateMessages != 2 || status.FailedMessages != 1 {
		t.Fatalf("completed status = %+v", status)
	}

	// Restarting after completion resets prior metrics and seen set.
	restarted, err := st.TryStart(ctx, t0.Add(3*time.Second))
	if err != nil || !restarted {
		t.Fatalf("TryStart after completion = (%v, %v), want (true, nil)", restarted, err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.Finished || status.State != StateRunning || status.TotalMessages != 0 || status.DuplicateMessages != 0 || status.FailedMessages != 0 {
		t.Fatalf("reset status = %+v", status)
	}

	// fp1 must be accepted again after reset.
	res3, err := st.RecordBatch(ctx, Batch{
		Messages: []MessageRecord{{Fingerprint: "fp1", Sender: "a@enron.com"}},
	})
	if err != nil || res3.Processed != 1 || res3.Duplicates != 0 {
		t.Fatalf("RecordBatch after reset = (%+v, %v), want processed=1", res3, err)
	}
}

func TestMemoryStoreTopSendersTieBreakAndConcurrency(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	if _, err := st.TryStart(ctx, time.Now()); err != nil {
		t.Fatalf("TryStart error: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		workerID := i
		wg.Go(func() {
			_, _ = st.RecordBatch(ctx, Batch{
				Messages: []MessageRecord{
					{Fingerprint: fmt.Sprintf("c-%d", workerID), Sender: "charlie@enron.com"},
					{Fingerprint: fmt.Sprintf("a1-%d", workerID), Sender: "alice@enron.com"},
					{Fingerprint: fmt.Sprintf("a2-%d", workerID), Sender: "alice@enron.com"},
					{Fingerprint: fmt.Sprintf("b-%d", workerID), Sender: "bob@enron.com"},
					// Shared duplicate fingerprint across all 8 workers; should only count once.
					{Fingerprint: "shared-dup", Sender: "zoe@enron.com"},
				},
			})
		})
	}
	wg.Wait()

	status, err := st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.TotalMessages != 33 || status.DuplicateMessages != 7 {
		t.Fatalf("status counts = (total=%d, dup=%d), want (33, 7)", status.TotalMessages, status.DuplicateMessages)
	}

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
