package hub

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

func TestFamilyBroadcast(t *testing.T) {
	h := New()
	c1 := &Client{ID: "a", FamilyID: "f1", Role: "device", DeviceID: "d1", Send: make(chan []byte, 4)}
	c2 := &Client{ID: "b", FamilyID: "f1", Role: "child", Send: make(chan []byte, 4)}
	c3 := &Client{ID: "c", FamilyID: "f2", Role: "device", DeviceID: "d2", Send: make(chan []byte, 4)}
	h.Register(c1)
	h.Register(c2)
	h.Register(c3)
	defer func() {
		h.Unregister("a")
		h.Unregister("b")
		h.Unregister("c")
	}()

	n := h.BroadcastFamily("f1", "a", model.Envelope{Type: "command", Payload: map[string]string{"intent": "sos"}})
	if n != 1 {
		t.Fatalf("expected 1 receiver, got %d", n)
	}
	select {
	case data := <-c2.Send:
		var env model.Envelope
		if err := json.Unmarshal(data, &env); err != nil || env.Type != "command" || env.TS.IsZero() {
			t.Fatalf("bad envelope: %s", string(data))
		}
	case <-time.After(time.Second):
		t.Fatal("message not delivered")
	}
	if len(c1.Send) != 0 || len(c3.Send) != 0 {
		t.Fatal("message leaked to excluded client or other family")
	}
	if !h.IsDeviceOnline("d1") || !h.IsDeviceOnline("d2") || h.IsDeviceOnline("d-absent") {
		t.Fatal("device online tracking failed")
	}
}
