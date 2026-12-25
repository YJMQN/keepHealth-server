package api

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

// statusRecorder 捕获下游写出的 HTTP 状态码，供访问日志与指标使用。
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := r.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, fmt.Errorf("response writer does not support hijacking")
}

// requestLogger 注入 X-Request-ID 并输出结构化 JSON 访问日志（不记录令牌或请求体）。
func (s *Server) requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if len(reqID) == 0 || len(reqID) > 64 {
			reqID = model.NewID("req")
		}
		w.Header().Set("X-Request-ID", reqID)
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		s.metrics.requestsTotal.Add(1)
		switch {
		case status >= 500:
			s.metrics.requests5xx.Add(1)
		case status >= 400:
			s.metrics.requests4xx.Add(1)
		default:
			s.metrics.requests2xx.Add(1)
		}
		if s.metrics.statusCounts[status] == nil {
			s.metrics.statusCounts[status] = &atomic.Uint64{}
		}
		s.metrics.statusCounts[status].Add(1)
		if status == http.StatusTooManyRequests {
			s.metrics.rateLimited.Add(1)
		}
		entry := map[string]interface{}{
			"ts":         time.Now().UTC().Format(time.RFC3339Nano),
			"requestId":  reqID,
			"method":     r.Method,
			"path":       r.URL.Path,
			"status":     status,
			"durationMs": float64(time.Since(start).Microseconds()) / 1000,
			"remote":     maskRemote(r.RemoteAddr),
			"familyId":   r.URL.Query().Get("familyId"),
		}
		if b, err := json.Marshal(entry); err == nil {
			log.Printf("%s", b)
		}
	})
}

func maskRemote(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.To4() != nil {
			parts := strings.Split(ip.String(), ".")
			if len(parts) == 4 {
				return parts[0] + "." + parts[1] + ".*.*"
			}
		}
		return host + "/*"
	}
	return "*"
}

// tokenBucket 是单实例内存令牌桶，用于抑制异常洪泛。
type tokenBucket struct {
	mu       sync.Mutex
	tokens   float64
	last     time.Time
	capacity float64
	rate     float64
}

func newTokenBucket(capacity, rate float64) *tokenBucket {
	return &tokenBucket{tokens: capacity, last: time.Now(), capacity: capacity, rate: rate}
}

func (b *tokenBucket) allow(now time.Time) (bool, float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.capacity {
			b.tokens = b.capacity
		}
		b.last = now
	}
	if b.tokens < 1 {
		return false, b.tokens
	}
	b.tokens -= 1
	return true, b.tokens
}

// rateLimiter 按调用方身份（API 令牌或设备令牌哈希）限流；紧急呼救标记 X-Urgent 可直通。
func (s *Server) rateLimiter(next http.Handler) http.Handler {
	var mu sync.Mutex
	buckets := map[string]*tokenBucket{}
	capacity := float64(s.cfg.RateLimitBurst)
	rate := s.cfg.RateLimitRPS
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rate > 0 && capacity >= 1 && strings.HasPrefix(r.URL.Path, "/api/v1/") &&
			r.Header.Get("X-Urgent") != "1" {
			key := rateKey(r)
			mu.Lock()
			b := buckets[key]
			if b == nil {
				b = newTokenBucket(capacity, rate)
				buckets[key] = b
			}
			// 防止异常请求头导致键无限增长
			if len(buckets) > 4096 {
				buckets = map[string]*tokenBucket{key: b}
			}
			mu.Unlock()
			ok, remain := b.allow(time.Now())
			w.Header().Set("X-RateLimit-Remaining", fmt.Sprintf("%.0f", remain))
			if !ok {
				retry := int((1 - remain) / rate)
				if retry < 1 {
					retry = 1
				}
				w.Header().Set("Retry-After", fmt.Sprintf("%d", retry))
				writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func rateKey(r *http.Request) string {
	token := r.Header.Get("X-Device-Token")
	if token == "" {
		token = r.Header.Get("Authorization")
	}
	if token == "" {
		token = r.Header.Get("X-API-Token")
	}
	if token == "" {
		token = r.URL.Query().Get("apiToken")
	}
	if token == "" {
		token = r.URL.Query().Get("token")
	}
	sum := sha256.Sum256([]byte(token + "|" + r.RemoteAddr))
	return hex.EncodeToString(sum[:12])
}

// bodyLimit 统一限制请求体大小，避免超大 JSON 消耗内存。
func (s *Server) bodyLimit(next http.Handler) http.Handler {
	limit := s.cfg.MaxBodyBytes
	if limit <= 0 {
		limit = 1 << 20
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// WebSocket 升级需要原始连接体，不能包装 MaxBytesReader。
		if r.Body != nil && !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			r.Body = http.MaxBytesReader(w, r.Body, limit)
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) baseMiddleware(next http.Handler) http.Handler {
	return s.requestLogger(s.bodyLimit(s.rateLimiter(s.cors(next))))
}
