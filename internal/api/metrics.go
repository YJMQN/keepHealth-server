package api

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Metrics 保存服务运行时指标，使用原子计数器避免并发锁竞争。
type Metrics struct {
	requestsTotal     atomic.Uint64
	requests2xx       atomic.Uint64
	requests4xx       atomic.Uint64
	requests5xx       atomic.Uint64
	rateLimited       atomic.Uint64
	wsCurrent         atomic.Int64
	wsTotal           atomic.Uint64
	wsDrops           atomic.Uint64
	commandsDispatch  atomic.Uint64
	commandsAcked     atomic.Uint64
	telemetryReceived atomic.Uint64
	alertsRaised      atomic.Uint64
	alertsResolved    atomic.Uint64
	idempotentHits    atomic.Uint64
	statusCounts      map[int]*atomic.Uint64
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	dbUp := 0
	if err := s.store.Ping(ctx); err == nil {
		dbUp = 1
	}
	m := s.metrics
	lines := []string{
		"# HELP keephealth_requests_total Total HTTP requests handled",
		"# TYPE keephealth_requests_total counter",
		fmt.Sprintf("keephealth_requests_total %d", m.requestsTotal.Load()),
		"# HELP keephealth_requests_by_class HTTP responses grouped by status class",
		"# TYPE keephealth_requests_by_class counter",
		fmt.Sprintf(`keephealth_requests_by_class{class="2xx"} %d`, m.requests2xx.Load()),
		fmt.Sprintf(`keephealth_requests_by_class{class="4xx"} %d`, m.requests4xx.Load()),
		fmt.Sprintf(`keephealth_requests_by_class{class="5xx"} %d`, m.requests5xx.Load()),
		"# HELP keephealth_rate_limited_total Requests rejected by rate limiter",
		"# TYPE keephealth_rate_limited_total counter",
		fmt.Sprintf("keephealth_rate_limited_total %d", m.rateLimited.Load()),
		"# HELP keephealth_ws_connections_current Active WebSocket connections",
		"# TYPE keephealth_ws_connections_current gauge",
		fmt.Sprintf("keephealth_ws_connections_current %d", m.wsCurrent.Load()),
		"# HELP keephealth_ws_connections_total Total WebSocket connections established",
		"# TYPE keephealth_ws_connections_total counter",
		fmt.Sprintf("keephealth_ws_connections_total %d", m.wsTotal.Load()),
		"# HELP keephealth_ws_send_drops_total WebSocket messages dropped due to backpressure or write errors",
		"# TYPE keephealth_ws_send_drops_total counter",
		fmt.Sprintf("keephealth_ws_send_drops_total %d", m.wsDrops.Load()),
		"# HELP keephealth_commands_dispatched_total Commands dispatched to online endpoints",
		"# TYPE keephealth_commands_dispatched_total counter",
		fmt.Sprintf("keephealth_commands_dispatched_total %d", m.commandsDispatch.Load()),
		"# HELP keephealth_commands_acked_total Commands acknowledged by endpoints",
		"# TYPE keephealth_commands_acked_total counter",
		fmt.Sprintf("keephealth_commands_acked_total %d", m.commandsAcked.Load()),
		"# HELP keephealth_telemetry_received_total Telemetry samples accepted",
		"# TYPE keephealth_telemetry_received_total counter",
		fmt.Sprintf("keephealth_telemetry_received_total %d", m.telemetryReceived.Load()),
		"# HELP keephealth_alerts_raised_total Alerts created",
		"# TYPE keephealth_alerts_raised_total counter",
		fmt.Sprintf("keephealth_alerts_raised_total %d", m.alertsRaised.Load()),
		"# HELP keephealth_alerts_resolved_total Alerts resolved",
		"# TYPE keephealth_alerts_resolved_total counter",
		fmt.Sprintf("keephealth_alerts_resolved_total %d", m.alertsResolved.Load()),
		"# HELP keephealth_idempotent_hits_total Duplicate requests deduplicated",
		"# TYPE keephealth_idempotent_hits_total counter",
		fmt.Sprintf("keephealth_idempotent_hits_total %d", m.idempotentHits.Load()),
		"# HELP keephealth_db_up PostgreSQL connectivity (1=up)",
		"# TYPE keephealth_db_up gauge",
		fmt.Sprintf("keephealth_db_up %d", dbUp),
	}
	keys := make([]int, 0, len(m.statusCounts))
	for k := range m.statusCounts {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	if len(keys) > 0 {
		lines = append(lines, "# HELP keephealth_http_requests_by_status Total HTTP requests by status code",
			"# TYPE keephealth_http_requests_by_status counter")
		for _, code := range keys {
			lines = append(lines, fmt.Sprintf(`keephealth_http_requests_by_status{code="%s"} %d`,
				strconv.Itoa(code), m.statusCounts[code].Load()))
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(strings.Join(lines, "\n") + "\n"))
}
