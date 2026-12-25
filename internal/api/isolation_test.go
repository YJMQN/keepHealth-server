package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
	"github.com/gorilla/websocket"
)

func TestDeviceTokenFamilyScope(t *testing.T) {
	srv, st, _ := newTestServer(t)
	d, err := st.RegisterDevice(model.Device{FamilyID: "fam-owner"})
	if err != nil {
		t.Fatal(err)
	}
	deviceHeader := func(req *http.Request) {
		req.Header.Set("X-Device-Token", d.Token)
	}

	// 设备令牌尝试跨家庭下发指令 → 403
	req := httptestRequest("POST", "/api/v1/commands", `{"familyId":"fam-other","intent":"sos"}`, "")
	deviceHeader(req)
	w := httptestResponse(srv, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-family command, got %d %s", w.Code, w.Body.String())
	}
	// 设备令牌上报遥测时自动绑定自身家庭与设备
	req2 := httptestRequest("POST", "/api/v1/telemetry", `{"familyId":"fam-owner","kind":"checkin"}`, "")
	deviceHeader(req2)
	w2 := httptestResponse(srv, req2)
	if w2.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d %s", w2.Code, w2.Body.String())
	}
	events := st.ListEvents("fam-owner", d.ID, "", 10)
	if len(events) != 1 || events[0].DeviceID != d.ID {
		t.Fatalf("telemetry device scope not enforced: %+v", events)
	}
	// 设备令牌尝试回执其他家庭指令 → 403
	other, _ := st.AddCommand(model.Command{FamilyID: "fam-other", Intent: model.IntentSOS})
	req3 := httptestRequest("POST", "/api/v1/commands/"+other.ID+"/ack", `{"status":"acked"}`, "")
	deviceHeader(req3)
	w3 := httptestResponse(srv, req3)
	if w3.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-family ack, got %d %s", w3.Code, w3.Body.String())
	}
}

func TestWebSocketFamilyIsolation(t *testing.T) {
	srv, st, _ := newTestServer(t)
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/api/v1/ws"

	// App WS 缺少 familyId 必须拒绝
	_, resp, err := websocket.DefaultDialer.Dial(wsURL+"?apiToken=test-token&role=child", nil)
	if err == nil || resp.StatusCode == http.StatusSwitchingProtocols {
		t.Fatalf("app websocket without familyId should be rejected, resp=%v", resp)
	}
	// 非法角色拒绝
	_, resp, err = websocket.DefaultDialer.Dial(wsURL+"?apiToken=test-token&role=superadmin&familyId=fam-a", nil)
	if err == nil || resp.StatusCode == http.StatusSwitchingProtocols {
		t.Fatalf("invalid role should be rejected, resp=%v", resp)
	}

	d, _ := st.RegisterDevice(model.Device{FamilyID: "fam-a"})
	conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?token="+d.Token, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	// 设备尝试上报其他家庭遥测 → 应被忽略，数据库无 fam-b 事件
	_ = conn.WriteJSON(model.Envelope{Type: "telemetry", Payload: map[string]interface{}{
		"familyId": "fam-b", "kind": "sos",
	}, TS: time.Now().UTC()})
	// 设备尝试回执其他家庭指令 → 应被忽略
	other, _ := st.AddCommand(model.Command{FamilyID: "fam-b", Intent: model.IntentSOS})
	_ = conn.WriteJSON(model.Envelope{Type: "ack", Payload: map[string]interface{}{
		"commandId": other.ID, "status": "acked",
	}, TS: time.Now().UTC()})
	time.Sleep(150 * time.Millisecond)
	if len(st.ListEvents("fam-b", "", "", 10)) != 0 {
		t.Fatal("cross-family telemetry leaked into fam-b")
	}
	if c, _ := st.GetCommand(other.ID); c.Status != "pending" {
		t.Fatal("cross-family ack should be rejected")
	}
}
