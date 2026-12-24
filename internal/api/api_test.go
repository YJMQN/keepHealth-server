package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/config"
	"github.com/YJMQN/keepHealth-server/internal/hub"
	"github.com/YJMQN/keepHealth-server/internal/model"
	"github.com/YJMQN/keepHealth-server/internal/store"
	"github.com/gorilla/websocket"
)

type captureNotifier struct {
	mu     sync.Mutex
	alerts []model.Alert
}

func (c *captureNotifier) Notify(_ context.Context, a model.Alert, _ model.Device) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.alerts = append(c.alerts, a)
	return nil
}

func (c *captureNotifier) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.alerts)
}

func newTestServer(t *testing.T) (*Server, *store.Store, *captureNotifier) {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cap := &captureNotifier{}
	cfg := config.Config{APIToken: "test-token", CORSOrigin: "*", PingInterval: 10 * time.Second}
	return New(cfg, st, hub.New(), cap), st, cap
}

func do(t *testing.T, srv *Server, method, path string, body interface{}, token string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("X-API-Token", token)
	}
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	return w
}

func TestAuthAndDeviceLifecycle(t *testing.T) {
	srv, _, _ := newTestServer(t)
	if w := do(t, srv, "GET", "/api/v1/devices", nil, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", w.Code)
	}
	w := do(t, srv, "POST", "/api/v1/auth/device", map[string]string{
		"familyId": "fam-1", "name": "手表", "model": "watch", "platform": "harmonyos",
	}, "test-token")
	if w.Code != http.StatusCreated {
		t.Fatalf("register failed: %d %s", w.Code, w.Body.String())
	}
	var reg struct {
		Device model.Device `json:"device"`
		Token  string       `json:"token"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &reg); err != nil {
		t.Fatal(err)
	}
	if reg.Token == "" || reg.Device.ID == "" {
		t.Fatal("missing device token")
	}
	if w := do(t, srv, "PATCH", "/api/v1/devices/"+reg.Device.ID, map[string]interface{}{"dnd": true}, "test-token"); w.Code != 200 {
		t.Fatalf("patch failed: %d", w.Code)
	}
	list := do(t, srv, "GET", "/api/v1/devices?familyId=fam-1", nil, "test-token")
	if !strings.Contains(list.Body.String(), `"dnd":true`) || strings.Contains(list.Body.String(), reg.Token) {
		t.Fatalf("device list incorrect or leaked token: %s", list.Body.String())
	}
}

func TestCommandAckTelemetryAndMessage(t *testing.T) {
	srv, _, _ := newTestServer(t)
	reg := do(t, srv, "POST", "/api/v1/auth/device", map[string]string{"familyId": "fam-1"}, "test-token")
	var r struct {
		Device model.Device `json:"device"`
		Token  string       `json:"token"`
	}
	_ = json.Unmarshal(reg.Body.Bytes(), &r)

	w := do(t, srv, "POST", "/api/v1/commands", map[string]interface{}{
		"familyId": "fam-1", "deviceId": r.Device.ID, "intent": model.IntentMeasureBp, "source": "voice",
	}, "test-token")
	if w.Code != http.StatusCreated {
		t.Fatalf("create command: %d %s", w.Code, w.Body.String())
	}
	var cmdResp struct {
		Command model.Command `json:"command"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &cmdResp)

	// 设备令牌可直接回执，无需 API Token
	ack := do(t, srv, "POST", "/api/v1/commands/"+cmdResp.Command.ID+"/ack", map[string]string{
		"status": "acked", "replyText": "血压 126/78",
	}, "")
	// 上面用 API Token 为空模拟非法；改带 Device-Token 的独立请求
	if ack.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", ack.Code)
	}
	req := httptest.NewRequest("POST", "/api/v1/commands/"+cmdResp.Command.ID+"/ack",
		bytes.NewBufferString(`{"status":"acked","replyText":"血压 126/78"}`))
	req.Header.Set("X-Device-Token", r.Token)
	ackW := httptest.NewRecorder()
	srv.Routes().ServeHTTP(ackW, req)
	if ackW.Code != 200 || !strings.Contains(ackW.Body.String(), "血压 126/78") {
		t.Fatalf("ack with device token failed: %d %s", ackW.Code, ackW.Body.String())
	}

	// 上报 SOS 遥测应自动生成告警
	ev := do(t, srv, "POST", "/api/v1/telemetry", map[string]interface{}{
		"familyId": "fam-1", "deviceId": r.Device.ID, "kind": "sos", "note": "手表一键呼救",
	}, "test-token")
	if ev.Code != http.StatusCreated {
		t.Fatalf("telemetry failed: %d", ev.Code)
	}
	alerts := do(t, srv, "GET", "/api/v1/alerts?familyId=fam-1&status=open", nil, "test-token")
	if !strings.Contains(alerts.Body.String(), `"type":"sos"`) {
		t.Fatalf("alert not created: %s", alerts.Body.String())
	}

	// 子女远程喊话生成 TTS 指令
	msg := do(t, srv, "POST", "/api/v1/messages", map[string]interface{}{
		"familyId": "fam-1", "fromRole": "child", "title": "亲情留言", "body": "记得测血压", "tts": true,
	}, "test-token")
	if msg.Code != http.StatusCreated {
		t.Fatalf("message failed: %d", msg.Code)
	}
	cmds := do(t, srv, "GET", "/api/v1/commands?familyId=fam-1", nil, "test-token")
	if !strings.Contains(cmds.Body.String(), model.IntentTTS) {
		t.Fatalf("tts command not created: %s", cmds.Body.String())
	}
}

func TestWebSocketRealtime(t *testing.T) {
	srv, _, cap := newTestServer(t)
	reg := do(t, srv, "POST", "/api/v1/auth/device", map[string]string{"familyId": "fam-ws"}, "test-token")
	var r struct {
		Device model.Device `json:"device"`
		Token  string       `json:"token"`
	}
	_ = json.Unmarshal(reg.Body.Bytes(), &r)

	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/api/v1/ws?token=" + r.Token
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial: %v (resp=%v)", err, resp)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil || !strings.Contains(string(data), `"type":"hello"`) {
		t.Fatalf("hello missing: %s err=%v", string(data), err)
	}

	// 手机端下发指令，设备 WS 应实时收到
	w := do(t, srv, "POST", "/api/v1/commands", map[string]interface{}{
		"familyId": "fam-ws", "deviceId": r.Device.ID, "intent": model.IntentSOS, "source": "hardware",
	}, "test-token")
	if w.Code != 201 {
		t.Fatal(w.Body.String())
	}
	_, data, err = conn.ReadMessage()
	if err != nil || !strings.Contains(string(data), `"intent":"sos"`) {
		t.Fatalf("command not pushed: %s err=%v", string(data), err)
	}

	// 设备通过 WS 上报跌倒，服务端应落盘并产生告警
	if err := conn.WriteJSON(model.Envelope{Type: "telemetry", Payload: model.Event{
		FamilyID: "fam-ws", DeviceID: r.Device.ID, Kind: "fall", Note: "三阶段检测",
	}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		alerts := do(t, srv, "GET", "/api/v1/alerts?familyId=fam-ws&status=open", nil, "test-token")
		if strings.Contains(alerts.Body.String(), `"type":"fall"`) && cap.count() >= 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("fall alert not raised from WS telemetry")
}
