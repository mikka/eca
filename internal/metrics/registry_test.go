package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikka/eca/internal/store"
)

func TestRegistryServeHTTP(t *testing.T) {
	reg := NewRegistry()
	reg.OnIngestionStart()
	reg.OnBatchRecorded(100, 15, 2)
	reg.OnIngestionFinish(store.StateCompleted, 1500*time.Millisecond)
	reg.ObserveHTTPRequest(http.MethodPost, "/start", http.StatusAccepted, 5*time.Millisecond)
	reg.ObserveHTTPRequest(http.MethodGet, "/status", http.StatusOK, 2*time.Millisecond)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reg.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != contentTypePrometheus {
		t.Errorf("Content-Type = %q, want %q", ct, contentTypePrometheus)
	}

	body := rec.Body.String()
	wantLines := []string{
		`eca_ingestion_state{state="completed"} 1`,
		`eca_ingestion_state{state="running"} 0`,
		`eca_messages_processed_current 100`,
		`eca_messages_processed_total 100`,
		`eca_messages_duplicates_current 15`,
		`eca_messages_duplicates_total 15`,
		`eca_messages_failed_current 2`,
		`eca_messages_failed_total 2`,
		`eca_ingestion_runs_total{outcome="completed"} 1`,
		`eca_ingestion_duration_seconds 1.500000`,
		`eca_http_requests_total{method="POST",route="/start",status="202"} 1`,
		`eca_http_requests_total{method="GET",route="/status",status="200"} 1`,
		`go_goroutines `,
		`go_memstats_alloc_bytes `,
	}

	for _, want := range wantLines {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", want, body)
		}
	}
}

func TestRegistryConcurrency(t *testing.T) {
	reg := NewRegistry()

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			reg.OnBatchRecorded(10, 3, 1)
			reg.ObserveHTTPRequest(http.MethodGet, "/status", http.StatusOK, time.Millisecond)
		})
	}
	wg.Wait()

	rec := httptest.NewRecorder()
	reg.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "eca_messages_processed_total 80") {
		t.Fatalf("unexpected total processed count:\n%s", rec.Body.String())
	}
}
