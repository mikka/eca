package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mikka/eca/internal/ingest"
	"github.com/mikka/eca/internal/metrics"
	"github.com/mikka/eca/internal/store"
)

type stubService struct {
	startErr   error
	status     store.RunStatus
	statusErr  error
	senders    []store.SenderCount
	sendersErr error
	lastLimit  int
}

func (s *stubService) Start(context.Context) error { return s.startErr }
func (s *stubService) Status(context.Context) (store.RunStatus, error) {
	return s.status, s.statusErr
}
func (s *stubService) TopSenders(_ context.Context, limit int) ([]store.SenderCount, error) {
	s.lastLimit = limit
	return s.senders, s.sendersErr
}

type stubReadiness struct {
	err error
}

func (s *stubReadiness) Check(context.Context) error { return s.err }

func TestHandleStart(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		h := NewHandler(&stubService{})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/start", nil))

		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", rec.Code)
		}
	})

	t.Run("conflict when running", func(t *testing.T) {
		h := NewHandler(&stubService{startErr: ingest.ErrAlreadyRunning})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/start", nil))

		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
	})

	t.Run("wrong method returns 405", func(t *testing.T) {
		h := NewHandler(&stubService{})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/start", nil))

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})
}

func TestHandleStatusAndTopSenders(t *testing.T) {
	svc := &stubService{
		status: store.RunStatus{
			State:          store.StateCompleted,
			Finished:       true,
			TotalMessages:  42,
			FailedMessages: 1,
		},
		senders: []store.SenderCount{
			{Sender: "kay.mann@enron.com", Count: 25},
			{Sender: "vince.kaminski@enron.com", Count: 17},
		},
	}
	reg := metrics.NewRegistry()
	h := NewHandler(svc, WithMetrics(reg), WithMetricsHandler(reg))

	statusRec := httptest.NewRecorder()
	h.ServeHTTP(statusRec, httptest.NewRequest(http.MethodGet, "/status", nil))
	if statusRec.Code != http.StatusOK {
		t.Fatalf("GET /status = %d, want 200", statusRec.Code)
	}
	var gotStatus store.RunStatus
	if err := json.Unmarshal(statusRec.Body.Bytes(), &gotStatus); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if !gotStatus.Finished || gotStatus.TotalMessages != 42 {
		t.Fatalf("status = %+v", gotStatus)
	}

	topRec := httptest.NewRecorder()
	h.ServeHTTP(topRec, httptest.NewRequest(http.MethodGet, "/top-senders", nil))
	if topRec.Code != http.StatusOK {
		t.Fatalf("GET /top-senders = %d, want 200", topRec.Code)
	}
	if svc.lastLimit != 10 {
		t.Errorf("TopSenders limit = %d, want 10", svc.lastLimit)
	}
	var gotTop topSendersResponse
	if err := json.Unmarshal(topRec.Body.Bytes(), &gotTop); err != nil {
		t.Fatalf("unmarshal top-senders: %v", err)
	}
	if len(gotTop.TopSenders) != 2 || gotTop.TopSenders[0].Sender != "kay.mann@enron.com" {
		t.Fatalf("top_senders = %+v", gotTop.TopSenders)
	}

	metricsRec := httptest.NewRecorder()
	h.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", metricsRec.Code)
	}
	if !strings.Contains(metricsRec.Body.String(), `eca_http_requests_total{method="GET",route="/status",status="200"} 1`) {
		t.Fatalf("metrics missing /status counter:\n%s", metricsRec.Body.String())
	}
}

func TestHealthAndReadinessProbes(t *testing.T) {
	sourceCheck := &stubReadiness{}
	storeCheck := &stubReadiness{}
	h := NewHandler(
		&stubService{},
		WithReadinessChecker(sourceCheck),
		WithReadinessChecker(storeCheck),
	)

	healthRec := httptest.NewRecorder()
	h.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", healthRec.Code)
	}

	readyRec := httptest.NewRecorder()
	h.ServeHTTP(readyRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyRec.Code != http.StatusOK {
		t.Fatalf("GET /readyz = %d, want 200", readyRec.Code)
	}

	sourceCheck.err = errors.New("missing volume")
	unhealthySourceRec := httptest.NewRecorder()
	h.ServeHTTP(unhealthySourceRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if unhealthySourceRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz with source error = %d, want 503", unhealthySourceRec.Code)
	}

	sourceCheck.err = nil
	storeCheck.err = errors.New("redis unavailable")
	unhealthyStoreRec := httptest.NewRecorder()
	h.ServeHTTP(unhealthyStoreRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if unhealthyStoreRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz with store error = %d, want 503", unhealthyStoreRec.Code)
	}

	storeCheck.err = nil
	h.SetReady(false)
	drainingRec := httptest.NewRecorder()
	h.ServeHTTP(drainingRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if drainingRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz during shutdown = %d, want 503", drainingRec.Code)
	}
}
