package redis

import (
	"context"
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

	if err := st.RecordBatch(ctx, store.Batch{
		Processed: 3,
		Failed:    1,
		Senders:   map[string]int64{"a@enron.com": 2, "b@enron.com": 1},
	}); err != nil {
		t.Fatalf("RecordBatch error: %v", err)
	}

	if err := st.Finish(ctx, store.StateCompleted, t0.Add(2*time.Second), ""); err != nil {
		t.Fatalf("Finish error: %v", err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if !status.Finished || status.State != store.StateCompleted || status.TotalMessages != 3 || status.FailedMessages != 1 {
		t.Fatalf("completed status = %+v", status)
	}
	if status.StartedAt == nil || !status.StartedAt.Equal(t0) {
		t.Errorf("StartedAt = %v, want %v", status.StartedAt, t0)
	}
	if status.FinishedAt == nil || !status.FinishedAt.Equal(t0.Add(2*time.Second)) {
		t.Errorf("FinishedAt = %v, want %v", status.FinishedAt, t0.Add(2*time.Second))
	}

	// Re-starting after completion clears prior counts.
	restarted, err := st.TryStart(ctx, t0.Add(3*time.Second))
	if err != nil || !restarted {
		t.Fatalf("TryStart after completion = (%v, %v), want (true, nil)", restarted, err)
	}

	status, err = st.Status(ctx)
	if err != nil {
		t.Fatalf("Status after reset error: %v", err)
	}
	if status.Finished || status.State != store.StateRunning || status.TotalMessages != 0 || status.FailedMessages != 0 {
		t.Fatalf("reset status = %+v", status)
	}

	top, err := st.TopSenders(ctx, 10)
	if err != nil {
		t.Fatalf("TopSenders after reset error: %v", err)
	}
	if len(top) != 0 {
		t.Fatalf("TopSenders after reset = %v, want empty", top)
	}
}

func TestRedisStoreTopSendersTieBreakAndConcurrency(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	if _, err := st.TryStart(ctx, time.Now()); err != nil {
		t.Fatalf("TryStart error: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = st.RecordBatch(ctx, store.Batch{
				Processed: 5,
				Senders: map[string]int64{
					"zoe@enron.com":     1,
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
		_ = client.Del(ctx, st.lockKey(), st.runKey(), st.sendersKey()).Err()
		_ = st.Close()
	}()

	if err := st.Check(ctx); err != nil {
		t.Fatalf("live Redis Check error: %v", err)
	}

	started, err := st.TryStart(ctx, time.Now())
	if err != nil || !started {
		t.Fatalf("live TryStart = (%v, %v), want (true, nil)", started, err)
	}
	if err := st.RecordBatch(ctx, store.Batch{
		Processed: 4,
		Senders: map[string]int64{
			"kay.mann@enron.com":       2,
			"zoe@enron.com":            1,
			"alice@enron.com":          1,
		},
	}); err != nil {
		t.Fatalf("live RecordBatch error: %v", err)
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
