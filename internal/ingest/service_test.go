package ingest

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mikka/eca/internal/source"
	"github.com/mikka/eca/internal/store"
)

type fakeSource struct {
	entries []string
	blockCh chan struct{}
	emitErr error
}

func (f *fakeSource) Emit(ctx context.Context, send func(source.Entry) error) error {
	if f.blockCh != nil {
		select {
		case <-f.blockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.emitErr != nil {
		return f.emitErr
	}
	for i, body := range f.entries {
		content := body
		err := send(source.Entry{
			Name: string(rune('a' + i)),
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(content)), nil
			},
		})
		if err != nil {
			return err
		}
	}
	return nil
}

type spyObserver struct {
	starts     atomic.Int64
	processed  atomic.Int64
	duplicates atomic.Int64
	failed     atomic.Int64
	finishes   atomic.Int64
}

func (o *spyObserver) OnIngestionStart() { o.starts.Add(1) }
func (o *spyObserver) OnBatchRecorded(p, d, f int64) {
	o.processed.Add(p)
	o.duplicates.Add(d)
	o.failed.Add(f)
}
func (o *spyObserver) OnIngestionFinish(store.State, time.Duration) { o.finishes.Add(1) }

func TestServiceStartAndComplete(t *testing.T) {
	src := &fakeSource{
		entries: []string{
			"Message-ID: <1@thyme>\r\nDate: Mon, 1 Jan 2001 00:00:00 +0000\r\nFrom: alice@enron.com\r\nSubject: Hi\r\n\r\nhello",
			// Duplicate copy in another folder (different Message-ID, same content).
			"Message-ID: <2@thyme>\r\nDate: Mon, 1 Jan 2001 00:00:00 +0000\r\nFrom: \"Alice\" <ALICE@enron.com>\r\nSubject: Hi\r\nX-Folder: Sent\r\n\r\nhello",
			"Message-ID: <3@thyme>\r\nDate: Mon, 1 Jan 2001 01:00:00 +0000\r\nFrom: \"Alice\" <ALICE@enron.com>\r\nSubject: Hi 2\r\n\r\nhello 2",
			"Message-ID: <4@thyme>\r\nDate: Mon, 1 Jan 2001 02:00:00 +0000\r\nFrom: bob@enron.com\r\nSubject: Update\r\n\r\nhi",
			"Subject: Missing sender\r\n\r\nno from header",
		},
	}
	st := store.NewMemoryStore()
	obs := &spyObserver{}
	svc := NewService(src, st, WithWorkers(2), WithBatchSize(2), WithObserver(obs))
	defer svc.Close()

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	waitForFinish(t, svc)

	status, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if !status.Finished || status.State != store.StateCompleted {
		t.Fatalf("status = %+v, want completed", status)
	}
	if status.TotalMessages != 3 || status.DuplicateMessages != 1 || status.FailedMessages != 1 {
		t.Fatalf("counts = (total=%d, dup=%d, failed=%d), want (3, 1, 1)", status.TotalMessages, status.DuplicateMessages, status.FailedMessages)
	}

	top, err := svc.TopSenders(context.Background(), 10)
	if err != nil {
		t.Fatalf("TopSenders error: %v", err)
	}
	if len(top) != 2 || top[0].Sender != "alice@enron.com" || top[0].Count != 2 {
		t.Fatalf("TopSenders = %+v", top)
	}
	if obs.starts.Load() != 1 || obs.processed.Load() != 3 || obs.duplicates.Load() != 1 || obs.failed.Load() != 1 || obs.finishes.Load() != 1 {
		t.Fatalf("observer recorded unexpected values: starts=%d processed=%d duplicates=%d failed=%d finishes=%d",
			obs.starts.Load(), obs.processed.Load(), obs.duplicates.Load(), obs.failed.Load(), obs.finishes.Load())
	}

	// Re-running after completion resets and completes cleanly.
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("second Start error: %v", err)
	}
	waitForFinish(t, svc)

	status, _ = svc.Status(context.Background())
	if status.TotalMessages != 3 || status.DuplicateMessages != 1 || status.FailedMessages != 1 {
		t.Fatalf("counts after rerun = (total=%d, dup=%d, failed=%d), want (3, 1, 1)", status.TotalMessages, status.DuplicateMessages, status.FailedMessages)
	}
}

func TestServiceConflictWhileRunning(t *testing.T) {
	gate := make(chan struct{})
	src := &fakeSource{
		entries: []string{"From: alice@enron.com\r\n\r\nhi"},
		blockCh: gate,
	}
	svc := NewService(src, store.NewMemoryStore(), WithWorkers(1))
	defer svc.Close()

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("first Start error: %v", err)
	}

	if err := svc.Start(context.Background()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second Start error = %v, want ErrAlreadyRunning", err)
	}

	close(gate)
	waitForFinish(t, svc)
}

func TestServiceCloseCancelsRun(t *testing.T) {
	gate := make(chan struct{})
	src := &fakeSource{blockCh: gate}
	svc := NewService(src, store.NewMemoryStore(), WithWorkers(2))

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	svc.Close()

	status, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if status.State != store.StateFailed || status.Finished {
		t.Fatalf("status after Close = %+v, want failed and not finished", status)
	}

	if err := svc.Start(context.Background()); !errors.Is(err, ErrServiceClosed) {
		t.Fatalf("Start after Close error = %v, want ErrServiceClosed", err)
	}
}

func waitForFinish(t *testing.T, svc *Service) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		status, err := svc.Status(context.Background())
		if err != nil {
			t.Fatalf("Status error: %v", err)
		}
		if status.State == store.StateCompleted || status.State == store.StateFailed {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for ingestion to finish")
}
