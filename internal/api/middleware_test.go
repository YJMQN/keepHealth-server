package api

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/config"
	"github.com/YJMQN/keepHealth-server/internal/hub"
	"github.com/YJMQN/keepHealth-server/internal/store"
)

func TestRateLimitAndUrgentBypass(t *testing.T) {
	cfg := config.Config{APIToken: "test-token", CORSOrigin: "*",
		RateLimitRPS: 1, RateLimitBurst: 2, MaxBodyBytes: 1 << 20}
	srv := New(cfg, store.NewMemory(), hub.New(), &captureNotifier{})
	h := srv.Routes()
	for i := 0; i < 2; i++ {
		w := do(t, srv, "GET", "/api/v1/devices", nil, "test-token")
		if w.Code != http.StatusOK {
			t.Fatalf("request %d unexpected status %d", i, w.Code)
		}
	}
	w := do(t, srv, "GET", "/api/v1/devices", nil, "test-token")
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429 with Retry-After, got %d %v", w.Code, w.Header())
	}
	// 紧急呼救直通，不被限流阻断
	req := httptest.NewRequest("POST", "/api/v1/commands", strings.NewReader(`{"familyId":"f1","intent":"sos"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Token", "test-token")
	req.Header.Set("X-Urgent", "1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("urgent request should bypass rate limit, got %d: %s", rec.Code, rec.Body.String())
	}
	// 健康检查不受限流影响
	if w := do(t, srv, "GET", "/healthz", nil, ""); w.Code != http.StatusOK {
		t.Fatalf("healthz should bypass rate limit, got %d", w.Code)
	}
}

func TestRequestLoggerAndBodyLimit(t *testing.T) {
	var buf bytes.Buffer
	orig := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(orig)

	cfg := config.Config{APIToken: "test-token", CORSOrigin: "*", MaxBodyBytes: 128}
	srv := New(cfg, store.NewMemory(), hub.New(), &captureNotifier{})
	req := httptest.NewRequest("POST", "/api/v1/commands?familyId=fam-1",
		strings.NewReader(strings.Repeat("a", 512)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Token", "test-token")
	req.Header.Set("X-Request-ID", "req-trace-001")
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "too large") {
		t.Fatalf("expected 400 body too large, got %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Request-ID") != "req-trace-001" {
		t.Fatal("request id not propagated")
	}
	logged := buf.String()
	for _, want := range []string{`"requestId":"req-trace-001"`, `"path":"/api/v1/commands"`, `"status":400`, `"familyId":"fam-1"`, `"durationMs":`} {
		if !strings.Contains(logged, want) {
			t.Fatalf("structured log missing %s: %s", want, logged)
		}
	}
	if strings.Contains(logged, "test-token") {
		t.Fatal("structured log leaked API token")
	}
}

func TestTokenBucketRefill(t *testing.T) {
	b := newTokenBucket(2, 5)
	now := time.Now()
	if ok, _ := b.allow(now); !ok {
		t.Fatal("first token should be allowed")
	}
	if ok, _ := b.allow(now); !ok {
		t.Fatal("second token should be allowed")
	}
	if ok, _ := b.allow(now); ok {
		t.Fatal("third token should be rejected")
	}
	if ok, _ := b.allow(now.Add(300 * time.Millisecond)); !ok {
		t.Fatal("token should refill after 300ms")
	}
}

func TestMaskRemote(t *testing.T) {
	if got := maskRemote("192.168.10.25:54321"); got != "192.168.*.*" {
		t.Fatalf("unexpected ipv4 mask: %s", got)
	}
	if got := maskRemote("[2001:db8::1]:1234"); got != "2001:db8::1/*" {
		t.Fatalf("unexpected ipv6 mask: %s", got)
	}
}
