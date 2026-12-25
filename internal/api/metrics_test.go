package api

import (
	"net/http"
	"strings"
	"testing"
)

func TestMetricsEndpoint(t *testing.T) {
	srv, _, _ := newTestServer(t)
	if w := do(t, srv, "GET", "/healthz", nil, ""); w.Code != http.StatusOK {
		t.Fatal(w.Code)
	}
	if w := do(t, srv, "POST", "/api/v1/telemetry", map[string]interface{}{
		"familyId": "fam-m", "kind": "sos",
	}, "test-token"); w.Code != http.StatusCreated {
		t.Fatal(w.Body.String())
	}
	w := do(t, srv, "GET", "/metrics", nil, "")
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("unexpected metrics response: %d %s", w.Code, w.Header().Get("Content-Type"))
	}
	body := w.Body.String()
	for _, want := range []string{
		"keephealth_requests_total",
		`keephealth_http_requests_by_status{code="200"}`,
		"keephealth_telemetry_received_total 1",
		"keephealth_alerts_raised_total 1",
		"keephealth_db_up 1",
		"keephealth_ws_connections_current",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
	if w := do(t, srv, "POST", "/metrics", nil, ""); w.Code != http.StatusMethodNotAllowed {
		t.Fatal("metrics should be GET-only")
	}
}
