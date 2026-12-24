package auth

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

const (
	APITokenHeader    = "X-API-Token"
	DeviceTokenHeader = "X-Device-Token"
)

// CheckAPIToken 校验手机端/后台的统一访问令牌；常量时间比较避免时序侧信道。
func CheckAPIToken(r *http.Request, expected string) bool {
	got := strings.TrimSpace(r.Header.Get(APITokenHeader))
	if got == "" {
		got = strings.TrimPrefix(strings.TrimSpace(r.Header.Get("Authorization")), "Bearer ")
	}
	if got == "" || expected == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1
}

func WriteUnauthorized(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"error":"` + msg + `"}`))
}
