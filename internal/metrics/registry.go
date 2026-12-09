// Package metrics collects service metrics and renders Prometheus text output.
package metrics

import (
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mikka/eca/internal/store"
)

const contentTypePrometheus = "text/plain; version=0.0.4; charset=utf-8"

type httpReqKey struct {
	method string
	route  string
	status int
}

type httpRouteKey struct {
	method string
	route  string
}

type durationTotals struct {
	sumSeconds float64
	count      int64
}

// Registry tracks ingestion, HTTP, and runtime metrics without global state.
type Registry struct {
	mu                   sync.RWMutex
	ingestionState       store.State
	currentProcessed     int64
	currentDuplicates    int64
	currentFailed        int64
	totalProcessed       int64
	totalDuplicates      int64
	totalFailed          int64
	runsCompleted        int64
	runsFailed           int64
	lastDurationSeconds  float64
	httpRequests         map[httpReqKey]int64
	httpRequestDurations map[httpRouteKey]*durationTotals
}

// NewRegistry creates an initialized Registry in the idle state.
func NewRegistry() *Registry {
	return &Registry{
		ingestionState:       store.StateIdle,
		httpRequests:         make(map[httpReqKey]int64),
		httpRequestDurations: make(map[httpRouteKey]*durationTotals),
	}
}

// OnIngestionStart records the start of a new ingestion run.
func (r *Registry) OnIngestionStart() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.ingestionState = store.StateRunning
	r.currentProcessed = 0
	r.currentDuplicates = 0
	r.currentFailed = 0
}

// OnBatchRecorded adds processed, duplicate, and failed message counts from one batch.
func (r *Registry) OnBatchRecorded(processed, duplicates, failed int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.currentProcessed += processed
	r.currentDuplicates += duplicates
	r.currentFailed += failed
	r.totalProcessed += processed
	r.totalDuplicates += duplicates
	r.totalFailed += failed
}

// OnIngestionFinish records the final state and duration of an ingestion run.
func (r *Registry) OnIngestionFinish(state store.State, duration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.ingestionState = state
	r.lastDurationSeconds = duration.Seconds()
	if state == store.StateCompleted {
		r.runsCompleted++
	} else {
		r.runsFailed++
	}
}

// ObserveHTTPRequest records one completed HTTP request.
func (r *Registry) ObserveHTTPRequest(method, route string, statusCode int, duration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.httpRequests[httpReqKey{
		method: method,
		route:  route,
		status: statusCode,
	}]++

	rk := httpRouteKey{method: method, route: route}
	totals, ok := r.httpRequestDurations[rk]
	if !ok {
		totals = &durationTotals{}
		r.httpRequestDurations[rk] = totals
	}
	totals.sumSeconds += duration.Seconds()
	totals.count++
}

// ServeHTTP writes all collected metrics in Prometheus text exposition format.
func (r *Registry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	goroutines := runtime.NumGoroutine()

	r.mu.RLock()
	state := r.ingestionState
	curProcessed := r.currentProcessed
	curDuplicates := r.currentDuplicates
	curFailed := r.currentFailed
	totProcessed := r.totalProcessed
	totDuplicates := r.totalDuplicates
	totFailed := r.totalFailed
	runsCompleted := r.runsCompleted
	runsFailed := r.runsFailed
	lastDuration := r.lastDurationSeconds

	reqKeys := make([]httpReqKey, 0, len(r.httpRequests))
	reqCounts := make(map[httpReqKey]int64, len(r.httpRequests))
	for k, v := range r.httpRequests {
		reqKeys = append(reqKeys, k)
		reqCounts[k] = v
	}

	durKeys := make([]httpRouteKey, 0, len(r.httpRequestDurations))
	durValues := make(map[httpRouteKey]durationTotals, len(r.httpRequestDurations))
	for k, v := range r.httpRequestDurations {
		durKeys = append(durKeys, k)
		durValues[k] = *v
	}
	r.mu.RUnlock()

	slices.SortFunc(reqKeys, func(a, b httpReqKey) int {
		if c := strings.Compare(a.method, b.method); c != 0 {
			return c
		}
		if c := strings.Compare(a.route, b.route); c != 0 {
			return c
		}
		return a.status - b.status
	})
	slices.SortFunc(durKeys, func(a, b httpRouteKey) int {
		if c := strings.Compare(a.method, b.method); c != 0 {
			return c
		}
		return strings.Compare(a.route, b.route)
	})

	var b strings.Builder
	b.Grow(2048)

	b.WriteString("# HELP eca_ingestion_state Current ingestion state (1 for active state, 0 otherwise).\n")
	b.WriteString("# TYPE eca_ingestion_state gauge\n")
	for _, s := range []store.State{store.StateIdle, store.StateRunning, store.StateCompleted, store.StateFailed} {
		val := 0
		if state == s {
			val = 1
		}
		fmt.Fprintf(&b, "eca_ingestion_state{state=%q} %d\n", string(s), val)
	}

	b.WriteString("# HELP eca_messages_processed_current Number of valid messages processed in the latest run.\n")
	b.WriteString("# TYPE eca_messages_processed_current gauge\n")
	fmt.Fprintf(&b, "eca_messages_processed_current %d\n", curProcessed)

	b.WriteString("# HELP eca_messages_processed_total Cumulative number of valid messages processed.\n")
	b.WriteString("# TYPE eca_messages_processed_total counter\n")
	fmt.Fprintf(&b, "eca_messages_processed_total %d\n", totProcessed)

	b.WriteString("# HELP eca_messages_duplicates_current Number of duplicate messages skipped in the latest run.\n")
	b.WriteString("# TYPE eca_messages_duplicates_current gauge\n")
	fmt.Fprintf(&b, "eca_messages_duplicates_current %d\n", curDuplicates)

	b.WriteString("# HELP eca_messages_duplicates_total Cumulative number of duplicate messages skipped.\n")
	b.WriteString("# TYPE eca_messages_duplicates_total counter\n")
	fmt.Fprintf(&b, "eca_messages_duplicates_total %d\n", totDuplicates)

	b.WriteString("# HELP eca_messages_failed_current Number of failed files in the latest run.\n")
	b.WriteString("# TYPE eca_messages_failed_current gauge\n")
	fmt.Fprintf(&b, "eca_messages_failed_current %d\n", curFailed)

	b.WriteString("# HELP eca_messages_failed_total Cumulative number of failed files.\n")
	b.WriteString("# TYPE eca_messages_failed_total counter\n")
	fmt.Fprintf(&b, "eca_messages_failed_total %d\n", totFailed)

	b.WriteString("# HELP eca_ingestion_runs_total Total finished ingestion runs by outcome.\n")
	b.WriteString("# TYPE eca_ingestion_runs_total counter\n")
	fmt.Fprintf(&b, "eca_ingestion_runs_total{outcome=\"completed\"} %d\n", runsCompleted)
	fmt.Fprintf(&b, "eca_ingestion_runs_total{outcome=\"failed\"} %d\n", runsFailed)

	b.WriteString("# HELP eca_ingestion_duration_seconds Duration in seconds of the latest finished ingestion run.\n")
	b.WriteString("# TYPE eca_ingestion_duration_seconds gauge\n")
	fmt.Fprintf(&b, "eca_ingestion_duration_seconds %.6f\n", lastDuration)

	b.WriteString("# HELP eca_http_requests_total Total HTTP requests by method, route, and status code.\n")
	b.WriteString("# TYPE eca_http_requests_total counter\n")
	for _, k := range reqKeys {
		fmt.Fprintf(&b, "eca_http_requests_total{method=%q,route=%q,status=%q} %d\n",
			escapeLabel(k.method), escapeLabel(k.route), strconv.Itoa(k.status), reqCounts[k])
	}

	b.WriteString("# HELP eca_http_request_duration_seconds_sum Total HTTP request duration in seconds by method and route.\n")
	b.WriteString("# TYPE eca_http_request_duration_seconds_sum counter\n")
	for _, k := range durKeys {
		fmt.Fprintf(&b, "eca_http_request_duration_seconds_sum{method=%q,route=%q} %.6f\n",
			escapeLabel(k.method), escapeLabel(k.route), durValues[k].sumSeconds)
	}

	b.WriteString("# HELP eca_http_request_duration_seconds_count Total timed HTTP requests by method and route.\n")
	b.WriteString("# TYPE eca_http_request_duration_seconds_count counter\n")
	for _, k := range durKeys {
		fmt.Fprintf(&b, "eca_http_request_duration_seconds_count{method=%q,route=%q} %d\n",
			escapeLabel(k.method), escapeLabel(k.route), durValues[k].count)
	}

	b.WriteString("# HELP go_goroutines Number of goroutines that currently exist.\n")
	b.WriteString("# TYPE go_goroutines gauge\n")
	fmt.Fprintf(&b, "go_goroutines %d\n", goroutines)

	b.WriteString("# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.\n")
	b.WriteString("# TYPE go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(&b, "go_memstats_alloc_bytes %d\n", memStats.Alloc)

	w.Header().Set("Content-Type", contentTypePrometheus)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}
