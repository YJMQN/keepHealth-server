package config

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 服务端运行配置，全部通过环境变量注入，持久化使用 PostgreSQL。
type Config struct {
	Addr              string
	DatabaseURL       string
	DBMaxOpenConns    int
	DBMaxIdleConns    int
	DBConnMaxLifetime time.Duration
	DBConnectTimeout  time.Duration
	DBRetryBackoff    time.Duration
	APIToken          string
	CORSOrigin        string
	PushWebhook       string
	PushToken         string
	PingInterval      time.Duration
	RateLimitRPS      float64
	RateLimitBurst    int
	MaxBodyBytes      int64
	CommandTTL        time.Duration
	CleanupInterval   time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

func Load() Config {
	return Config{
		Addr:              env("PORT", ":8081"),
		DatabaseURL:       env("DATABASE_URL", "postgres://kangban:kangban@localhost:5432/keephealth?sslmode=disable"),
		DBMaxOpenConns:    envInt("DB_MAX_OPEN_CONNS", 20),
		DBMaxIdleConns:    envInt("DB_MAX_IDLE_CONNS", 5),
		DBConnMaxLifetime: time.Duration(envInt("DB_CONN_MAX_LIFETIME_SEC", 1800)) * time.Second,
		DBConnectTimeout:  time.Duration(envInt("DB_CONNECT_TIMEOUT_SEC", 30)) * time.Second,
		DBRetryBackoff:    time.Duration(envInt("DB_RETRY_BACKOFF_MS", 200)) * time.Millisecond,
		APIToken:          env("API_TOKEN", "kangban-demo-token"),
		CORSOrigin:        env("CORS_ORIGIN", "*"),
		PushWebhook:       env("PUSH_WEBHOOK_URL", ""),
		PushToken:         env("PUSH_WEBHOOK_TOKEN", ""),
		PingInterval:      time.Duration(envInt("PING_INTERVAL_SEC", 25)) * time.Second,
		RateLimitRPS:      envFloat("RATE_LIMIT_RPS", 20),
		RateLimitBurst:    envInt("RATE_LIMIT_BURST", 40),
		MaxBodyBytes:      int64(envInt("MAX_BODY_BYTES", 1<<20)),
		CommandTTL:        time.Duration(envInt("COMMAND_TTL_SEC", 86400)) * time.Second,
		CleanupInterval:   time.Duration(envInt("CLEANUP_INTERVAL_SEC", 300)) * time.Second,
		ReadTimeout:       time.Duration(envInt("READ_TIMEOUT_SEC", 15)) * time.Second,
		WriteTimeout:      time.Duration(envInt("WRITE_TIMEOUT_SEC", 60)) * time.Second,
		IdleTimeout:       time.Duration(envInt("IDLE_TIMEOUT_SEC", 120)) * time.Second,
	}
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// ListenAddr 保证端口字符串可直接用于 http.Server.Addr。
func (c Config) ListenAddr() string {
	if strings.HasPrefix(c.Addr, ":") || strings.Contains(c.Addr, ":") {
		return c.Addr
	}
	return ":" + c.Addr
}

// CORSHeaders 对浏览器端（Flutter Web / 管理后台）设置跨域头。
func (c Config) CORSHeaders(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", c.CORSOrigin)
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers",
		"Content-Type, X-API-Token, X-Device-Token, Authorization, Idempotency-Key, X-Urgent, X-Request-ID")
	w.Header().Set("Access-Control-Max-Age", "86400")
}
