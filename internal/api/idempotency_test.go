package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func httptestRequest(method, path, body, token string) *http.Request {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Token", token)
	return req
}

func httptestResponse(srv *Server, req *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	return w
}

func TestCommandIdempotencyKey(t *testing.T) {
	srv, _, _ := newTestServer(t)
	body := `{"familyId":"fam-1","intent":"checkIn","source":"button"}`
	req := httptestRequest("POST", "/api/v1/commands", body, "test-token")
	req.Header.Set("Idempotency-Key", "watch-checkin-001")
	w := httptestResponse(srv, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("first submit: %d %s", w.Code, w.Body.String())
	}
	var first map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	cmdID := first["command"].(map[string]interface{})["id"]

	req2 := httptestRequest("POST", "/api/v1/commands", body, "test-token")
	req2.Header.Set("Idempotency-Key", "watch-checkin-001")
	w2 := httptestResponse(srv, req2)
	if w2.Code != http.StatusOK || !strings.Contains(w2.Body.String(), `"deduplicated":true`) {
		t.Fatalf("duplicate should be deduplicated: %d %s", w2.Code, w2.Body.String())
	}
	var second map[string]interface{}
	_ = json.Unmarshal(w2.Body.Bytes(), &second)
	if second["command"].(map[string]interface{})["id"] != cmdID {
		t.Fatal("deduplicated command id mismatch")
	}
	if len(srv.store.ListCommands("fam-1", "", "", 10)) != 1 {
		t.Fatal("duplicate command persisted")
	}
}

func TestTelemetryIdempotencyAndSOSAlert(t *testing.T) {
	srv, _, cap := newTestServer(t)
	body := `{"familyId":"fam-1","deviceId":"dev-1","kind":"sos","note":"一键呼救"}`
	req := httptestRequest("POST", "/api/v1/telemetry", body, "test-token")
	req.Header.Set("Idempotency-Key", "sos-001")
	w := httptestResponse(srv, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("first telemetry: %d %s", w.Code, w.Body.String())
	}
	req2 := httptestRequest("POST", "/api/v1/telemetry", body, "test-token")
	req2.Header.Set("Idempotency-Key", "sos-001")
	w2 := httptestResponse(srv, req2)
	if w2.Code != http.StatusOK || !strings.Contains(w2.Body.String(), `"deduplicated":true`) {
		t.Fatalf("duplicate telemetry: %d %s", w2.Code, w2.Body.String())
	}
	if len(srv.store.ListEvents("fam-1", "", "", 10)) != 1 {
		t.Fatal("duplicate event persisted")
	}
	alerts := srv.store.ListAlerts("fam-1", "open", 10)
	if len(alerts) != 1 || alerts[0].Severity != "critical" || cap.count() != 1 {
		t.Fatalf("expected single critical alert and one notification: %+v cap=%d", alerts, cap.count())
	}
}

func TestCancelSosResolvesOpenAlerts(t *testing.T) {
	srv, _, _ := newTestServer(t)
	w := do(t, srv, "POST", "/api/v1/telemetry", map[string]interface{}{
		"familyId": "fam-sos", "deviceId": "dev-1", "kind": "sos", "note": "误触前呼救",
	}, "test-token")
	if w.Code != http.StatusCreated {
		t.Fatal(w.Body.String())
	}
	if len(srv.store.ListAlerts("fam-sos", "open", 10)) != 1 {
		t.Fatal("SOS alert not created")
	}
	w2 := do(t, srv, "POST", "/api/v1/commands", map[string]interface{}{
		"familyId": "fam-sos", "intent": "cancelSos", "source": "voice",
	}, "test-token")
	if w2.Code != http.StatusCreated {
		t.Fatal(w2.Body.String())
	}
	if len(srv.store.ListAlerts("fam-sos", "open", 10)) != 0 {
		t.Fatal("SOS alert should be resolved after cancelSos")
	}
	resolved := srv.store.ListAlerts("fam-sos", "resolved", 10)
	if len(resolved) != 1 || resolved[0].ResolvedBy != "cancelSos" {
		t.Fatalf("unexpected resolved alerts: %+v", resolved)
	}
}
