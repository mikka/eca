package redis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"github.com/mikka/eca/internal/store"
)

func newTestStore(t *testing.T, opts ...Option) (*Store, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	st := NewStore(client, opts...)
	t.Cleanup(func() {
		_ = st.Close()
	})
	return st, mr
}

func TestRedisStoreLifecycleAndReset(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t, WithKeyPrefix("test"), WithLockTTL(5*time.Second))

	if err := st.Check(ctx); err != nil {
		t.Fatalf("Check error: %v", err)
	}

	status, err := st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.State != store.StateIdle || status.Finished {
		t.Fatalf("initial status = %+v, want idle and not finished", status)
	}

	t0 := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	started, err := st.TryStart(ctx, t0)
	if err != nil || !started {
		t.Fatalf("first TryStart = (%v, %v), want (true, nil)", started, err)
	}

	startedAgain, err := st.TryStart(ctx, t0.Add(time.Second))
	if err != nil || startedAgain {
		t.Fatalf("second TryStart = (%v, %v), want (false, nil)", startedAgain, err)
	}

	res1, err := st.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{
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

	res2, err := st.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{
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

	if err := st.Finish(ctx, store.StateCompleted, t0.Add(2*time.Second), ""); err != nil {
		t.Fatalf("Finish error: %v", err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if !status.Finished || status.State != store.StateCompleted || status.TotalMessages != 3 || status.DuplicateMessages != 2 || status.FailedMessages != 1 {
		t.Fatalf("completed status = %+v", status)
	}
	if status.StartedAt == nil || !status.StartedAt.Equal(t0) {
		t.Errorf("StartedAt = %v, want %v", status.StartedAt, t0)
	}
	if status.FinishedAt == nil || !status.FinishedAt.Equal(t0.Add(2*time.Second)) {
		t.Errorf("FinishedAt = %v, want %v", status.FinishedAt, t0.Add(2*time.Second))
	}

	// Re-starting after completion clears prior counts and seen fingerprints.
	restarted, err := st.TryStart(ctx, t0.Add(3*time.Second))
	if err != nil || !restarted {
		t.Fatalf("TryStart after completion = (%v, %v), want (true, nil)", restarted, err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status after reset error: %v", err)
	}
	if status.Finished || status.State != store.StateRunning || status.TotalMessages != 0 || status.DuplicateMessages != 0 || status.FailedMessages != 0 {
		t.Fatalf("reset status = %+v", status)
	}

	res3, err := st.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{{Fingerprint: "fp1", Sender: "a@enron.com"}},
	})
	if err != nil || res3.Processed != 1 || res3.Duplicates != 0 {
		t.Fatalf("RecordBatch after reset = (%+v, %v), want processed=1", res3, err)
	}
}

func TestRedisStoreTopSendersTieBreakAndConcurrency(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	if _, err := st.TryStart(ctx, time.Now()); err != nil {
		t.Fatalf("TryStart error: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		workerID := i
		wg.Go(func() {
			_, _ = st.RecordBatch(ctx, store.Batch{
				Messages: []store.MessageRecord{
					{Fingerprint: fmt.Sprintf("z-%d", workerID), Sender: "zoe@enron.com"},
					{Fingerprint: fmt.Sprintf("c-%d", workerID), Sender: "charlie@enron.com"},
					{Fingerprint: fmt.Sprintf("a1-%d", workerID), Sender: "alice@enron.com"},
					{Fingerprint: fmt.Sprintf("a2-%d", workerID), Sender: "alice@enron.com"},
					{Fingerprint: fmt.Sprintf("b-%d", workerID), Sender: "bob@enron.com"},
					// Shared duplicate fingerprint across all 8 workers; should only count once.
					{Fingerprint: "shared-dup", Sender: "dup@enron.com"},
				},
			})
		})
	}
	wg.Wait()

	status, err := st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.TotalMessages != 41 || status.DuplicateMessages != 7 {
		t.Fatalf("status counts = (total=%d, dup=%d), want (41, 7)", status.TotalMessages, status.DuplicateMessages)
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
	// bob, charlie, and zoe tie at 8; bob must win alphabetically despite ZREVRANGE order.
	if top[1].Sender != "bob@enron.com" || top[1].Count != 8 {
		t.Errorf("top[1] = %+v, want bob@enron.com:8", top[1])
	}
}

func TestRedisStoreLockLeaseExpiryRecovery(t *testing.T) {
	ctx := context.Background()
	st, mr := newTestStore(t, WithLockTTL(2*time.Second))

	started, err := st.TryStart(ctx, time.Now())
	if err != nil || !started {
		t.Fatalf("TryStart = (%v, %v), want (true, nil)", started, err)
	}

	// Simulate an ungraceful process crash by stopping the heartbeat without calling Finish.
	_ = st.stopHeartbeatAndTakeToken()

	// Advance miniredis time past lock TTL.
	mr.FastForward(3 * time.Second)

	status, err := st.Status(ctx)
	if err != nil {
		t.Fatalf("Status after lease expiry error: %v", err)
	}
	if status.State != store.StateFailed || status.Finished {
		t.Fatalf("status after lease expiry = %+v, want failed and not finished", status)
	}
	if status.Error == "" {
		t.Error("expected non-empty error message after lease expiry")
	}

	// Next TryStart must succeed after the expired lock clears.
	recovered, err := st.TryStart(ctx, time.Now())
	if err != nil || !recovered {
		t.Fatalf("TryStart after lease expiry = (%v, %v), want (true, nil)", recovered, err)
	}
}

func TestRedisStoreFencingPreventsSplitBrain(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)

	clientA := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	runnerA := NewStore(clientA, WithKeyPrefix("fence"), WithLockTTL(2*time.Second))
	t.Cleanup(func() { _ = runnerA.Close() })

	clientB := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	runnerB := NewStore(clientB, WithKeyPrefix("fence"), WithLockTTL(5*time.Second))
	t.Cleanup(func() { _ = runnerB.Close() })

	// Runner A starts and records a batch.
	startedA, err := runnerA.TryStart(ctx, time.Now())
	if err != nil || !startedA {
		t.Fatalf("runnerA TryStart = (%v, %v), want (true, nil)", startedA, err)
	}
	if _, err := runnerA.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{{Fingerprint: "fp-a1", Sender: "a@enron.com"}},
	}); err != nil {
		t.Fatalf("runnerA first RecordBatch error: %v", err)
	}

	// Simulate runner A stalling so its lease expires without clearing its activeToken.
	runnerA.mu.Lock()
	cancelA := runnerA.stopHeartbeat
	doneA := runnerA.heartbeatDone
	runnerA.stopHeartbeat = nil
	runnerA.heartbeatDone = nil
	runnerA.mu.Unlock()
	cancelA()
	<-doneA

	mr.FastForward(3 * time.Second)

	// Runner B takes over with a new run.
	startedB, err := runnerB.TryStart(ctx, time.Now())
	if err != nil || !startedB {
		t.Fatalf("runnerB TryStart = (%v, %v), want (true, nil)", startedB, err)
	}
	if _, err := runnerB.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{{Fingerprint: "fp-b1", Sender: "b@enron.com"}},
	}); err != nil {
		t.Fatalf("runnerB RecordBatch error: %v", err)
	}

	// Stale runner A attempts to write a batch and finish; both must fail with ErrLockLost.
	if _, err := runnerA.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{{Fingerprint: "fp-a2", Sender: "a@enron.com"}},
		Failed:   5,
	}); !errors.Is(err, ErrLockLost) {
		t.Fatalf("stale runnerA RecordBatch error = %v, want ErrLockLost", err)
	}
	if err := runnerA.Finish(ctx, store.StateFailed, time.Now(), "stale error"); !errors.Is(err, ErrLockLost) {
		t.Fatalf("stale runnerA Finish error = %v, want ErrLockLost", err)
	}

	// Runner B's run state and data must remain completely uncorrupted.
	status, err := runnerB.Status(ctx)
	if err != nil {
		t.Fatalf("runnerB Status error: %v", err)
	}
	if status.State != store.StateRunning || status.TotalMessages != 1 || status.FailedMessages != 0 || status.Error != "" {
		t.Fatalf("runnerB status after stale runnerA writes = %+v, want running with total=1 failed=0", status)
	}

	if err := runnerB.Finish(ctx, store.StateCompleted, time.Now(), ""); err != nil {
		t.Fatalf("runnerB Finish error: %v", err)
	}

	top, err := runnerB.TopSenders(ctx, 10)
	if err != nil {
		t.Fatalf("runnerB TopSenders error: %v", err)
	}
	if len(top) != 1 || top[0].Sender != "b@enron.com" || top[0].Count != 1 {
		t.Fatalf("runnerB TopSenders = %+v, want only b@enron.com:1", top)
	}
}

func TestRedisStoreCheckFailsWhenServerStops(t *testing.T) {
	ctx := context.Background()
	st, mr := newTestStore(t)

	if err := st.Check(ctx); err != nil {
		t.Fatalf("Check while running error: %v", err)
	}

	mr.Close()

	if err := st.Check(ctx); err == nil {
		t.Fatal("Check succeeded after Redis stopped, want error")
	}
}

func TestRedisStoreLiveIntegration(t *testing.T) {
	addr := os.Getenv("ECA_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("ECA_TEST_REDIS_ADDR not set; skipping live Redis integration test")
	}

	ctx := context.Background()
	client := goredis.NewClient(&goredis.Options{Addr: addr})
	prefix := "eca-it-" + time.Now().UTC().Format("20060102150405.000000000")
	st := NewStore(client, WithKeyPrefix(prefix), WithLockTTL(10*time.Second))
	defer func() {
		_ = client.Del(ctx, st.lockKey(), st.runKey(), st.sendersKey(), st.seenKey()).Err()
		_ = st.Close()
	}()

	if err := st.Check(ctx); err != nil {
		t.Fatalf("live Redis Check error: %v", err)
	}

	started, err := st.TryStart(ctx, time.Now())
	if err != nil || !started {
		t.Fatalf("live TryStart = (%v, %v), want (true, nil)", started, err)
	}
	res, err := st.RecordBatch(ctx, store.Batch{
		Messages: []store.MessageRecord{
			{Fingerprint: "fp-k1", Sender: "kay.mann@enron.com"},
			{Fingerprint: "fp-k2", Sender: "kay.mann@enron.com"},
			{Fingerprint: "fp-k1", Sender: "kay.mann@enron.com"}, // duplicate
			{Fingerprint: "fp-z1", Sender: "zoe@enron.com"},
			{Fingerprint: "fp-a1", Sender: "alice@enron.com"},
		},
	})
	if err != nil {
		t.Fatalf("live RecordBatch error: %v", err)
	}
	if res.Processed != 4 || res.Duplicates != 1 {
		t.Fatalf("live BatchResult = %+v, want {4 1 0}", res)
	}
	if err := st.Finish(ctx, store.StateCompleted, time.Now(), ""); err != nil {
		t.Fatalf("live Finish error: %v", err)
	}

	top, err := st.TopSenders(ctx, 2)
	if err != nil {
		t.Fatalf("live TopSenders error: %v", err)
	}
	if len(top) != 2 || top[0].Sender != "kay.mann@enron.com" || top[1].Sender != "alice@enron.com" {
		t.Fatalf("live TopSenders = %+v, want [kay.mann, alice]", top)
	}
}
