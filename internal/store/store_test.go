package store

import (
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

func TestRegisterAndReload(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	d, err := s.RegisterDevice(model.Device{FamilyID: "fam-1", Name: "客厅养老屏", Model: "screen", Platform: "harmonyos"})
	if err != nil {
		t.Fatal(err)
	}
	if d.ID == "" || d.Token == "" || !d.VoiceReplies {
		t.Fatalf("unexpected device: %+v", d)
	}
	s.SetOnline(d.ID, true)
	if _, err := s.AddCommand(model.Command{FamilyID: "fam-1", DeviceID: d.ID, Intent: model.IntentSOS, Status: "delivered"}); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := reopened.GetDevice(d.ID)
	if !ok || got.Online {
		t.Fatalf("device should persist and be offline after restart: %+v", got)
	}
	cmds := reopened.ListCommands("fam-1", d.ID, "", 10)
	if len(cmds) != 1 || cmds[0].Status != "pending" {
		t.Fatalf("delivered command should be re-queued: %+v", cmds)
	}
}

func TestDeviceTokenRotateAndHistory(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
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
	_, err = s.AddEvent(model.Event{FamilyID: "fam-1", DeviceID: d.ID, Kind: "health", Metric: "bp", Value: 128, Value2: 79, Time: time.Now().UTC()})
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
