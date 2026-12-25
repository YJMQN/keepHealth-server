package config

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLoadDefaults(t *testing.T) {
	c := Load()
	if c.DBConnectTimeout.Seconds() != 30 {
		t.Fatalf("DBConnectTimeout = %v, want 30s", c.DBConnectTimeout)
	}
	if c.DBRetryBackoff.Milliseconds() != 200 {
		t.Fatalf("DBRetryBackoff = %v, want 200ms", c.DBRetryBackoff)
	}
	if c.CommandTTL.Seconds() != 86400 || c.CleanupInterval.Seconds() != 300 {
		t.Fatalf("unexpected command TTL/cleanup: %v / %v", c.CommandTTL, c.CleanupInterval)
	}
	if c.RateLimitRPS != 20 || c.RateLimitBurst != 40 || c.MaxBodyBytes != 1<<20 {
		t.Fatalf("unexpected rate limit/body guard: %+v", c)
	}
}

func TestCORSAllowsProtocolHeaders(t *testing.T) {
	c := Load()
	rec := httptest.NewRecorder()
	c.CORSHeaders(rec)
	allow := rec.Header().Get("Access-Control-Allow-Headers")
	for _, h := range []string{
		"X-API-Token", "X-Device-Token", "Idempotency-Key", "X-Urgent", "X-Request-ID",
	} {
		if !strings.Contains(allow, h) {
			t.Errorf("CORS Allow-Headers missing %s: %s", h, allow)
		}
	}
}

func TestListenAddr(t *testing.T) {
	if got := (Config{Addr: "8081"}).ListenAddr(); got != ":8081" {
		t.Fatalf("ListenAddr(8081) = %s", got)
	}
	if got := (Config{Addr: ":8081"}).ListenAddr(); got != ":8081" {
		t.Fatalf("ListenAddr(:8081) = %s", got)
	}
}
