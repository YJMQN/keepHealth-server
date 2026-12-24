package store

import (
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

func testRepository(t *testing.T, s Repository) {
	t.Helper()
	d, err := s.RegisterDevice(model.Device{FamilyID: "fam-1", Name: "客厅养老屏", Model: "screen", Platform: "harmonyos"})
	if err != nil {
		t.Fatal(err)
	}
	if d.ID == "" || d.Token == "" || !d.VoiceReplies {
		t.Fatalf("unexpected device: %+v", d)
	}
	s.SetOnline(d.ID, true)
	got, ok := s.GetDevice(d.ID)
	if !ok || !got.Online {
		t.Fatalf("device online state failed: %+v", got)
	}
	if _, err := s.AddCommand(model.Command{FamilyID: "fam-1", DeviceID: d.ID, Intent: model.IntentSOS,
		Status: "delivered", Payload: map[string]string{"title": "紧急"}}); err != nil {
		t.Fatal(err)
	}
	cmds := s.ListCommands("fam-1", d.ID, "delivered", 10)
	if len(cmds) != 1 || cmds[0].Payload["title"] != "紧急" {
		t.Fatalf("command payload query failed: %+v", cmds)
	}
}

func TestMemoryStoreBasic(t *testing.T) {
	testRepository(t, NewMemory())
}

func TestDeviceTokenRotateAndHistory(t *testing.T) {
	s := NewMemory()
	d, _ := s.RegisterDevice(model.Device{FamilyID: "fam-1"})
	if _, ok := s.GetDeviceByToken(d.Token); !ok {
		t.Fatal("token lookup failed")
	}
	newTok, ok := s.RotateToken(d.ID)
	if !ok || newTok == d.Token {
		t.Fatal("rotate token failed")
	}
	if _, ok := s.GetDeviceByToken(d.Token); ok {
		t.Fatal("old token still valid")
	}
	_, err := s.AddEvent(model.Event{FamilyID: "fam-1", DeviceID: d.ID, Kind: "health", Metric: "bp", Value: 128, Value2: 79, Time: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if len(s.ListEvents("fam-1", d.ID, "bp", 10)) != 1 {
		t.Fatal("event query failed")
	}
	a, _ := s.AddAlert(model.Alert{FamilyID: "fam-1", DeviceID: d.ID, Type: "sos", Message: "help"})
	if len(s.ListAlerts("fam-1", "open", 10)) != 1 {
		t.Fatal("open alert query failed")
	}
	if _, ok := s.ResolveAlert(a.ID); !ok || len(s.ListAlerts("fam-1", "open", 10)) != 0 {
		t.Fatal("resolve alert failed")
	}
}
