//go:build integration

package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

func openTestPostgres(t *testing.T, clean bool) *PostgresStore {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL 未设置，跳过 PostgreSQL 集成测试")
	}
	st, err := OpenPostgres(dsn, 10, 2, 30*time.Minute, 10*time.Second)
	if err != nil {
		t.Fatalf("OpenPostgres: %v", err)
	}
	if clean {
		// 集成测试使用独立数据库，每轮清空业务表以便重复执行。
		if _, err := st.db.Exec(`TRUNCATE devices, commands, events, messages, alerts CASCADE`); err != nil {
			t.Fatalf("truncate test tables: %v", err)
		}
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestPostgresFullLifecycle(t *testing.T) {
	st := openTestPostgres(t, true)
	ctx := context.Background()
	if err := st.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	testRepository(t, st)

	// 家庭隔离
	d2, err := st.RegisterDevice(model.Device{FamilyID: "fam-2", Name: "另一家庭手表"})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.ListDevices("fam-1")) != 1 || len(st.ListDevices("fam-2")) != 1 || len(st.ListDevices("")) != 2 {
		t.Fatal("family isolation failed")
	}

	// 设备补丁与令牌轮换
	updated, _, err := st.UpdateDevice(d2.ID, map[string]interface{}{
		"name": "卧室手表", "dnd": true, "voiceReplies": false, "battery": float64(76),
	})
	if err != nil || updated.Name != "卧室手表" || !updated.DND || updated.VoiceReplies || updated.Battery != 76 {
		t.Fatalf("update device failed: %+v err=%v", updated, err)
	}
	tok, ok := st.RotateToken(d2.ID)
	if !ok || tok == d2.Token {
		t.Fatal("rotate token failed")
	}
	if got, ok := st.GetDeviceByToken(tok); !ok || got.ID != d2.ID {
		t.Fatal("new token lookup failed")
	}

	// 指令状态回执与事务更新
	c, err := st.AddCommand(model.Command{FamilyID: "fam-2", DeviceID: d2.ID, Intent: model.IntentCheckIn,
		Source: "voice", Payload: map[string]string{"from": "watch"}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	updatedCmd, ok, err := st.UpdateCommand(c.ID, func(p *model.Command) {
		p.Status = "acked"
		p.ReplyText = "已报平安"
		p.DeliveredAt = &now
		p.AckedAt = &now
	})
	if err != nil || !ok || updatedCmd.Status != "acked" || updatedCmd.ReplyText != "已报平安" || updatedCmd.DeliveredAt == nil {
		t.Fatalf("update command failed: %+v err=%v", updatedCmd, err)
	}
	if len(st.ListCommands("fam-2", d2.ID, "acked", 10)) != 1 {
		t.Fatal("acked command query failed")
	}

	// 遥测、留言与告警
	if _, err := st.AddEvent(model.Event{FamilyID: "fam-2", DeviceID: d2.ID, Kind: "health", Metric: "sugar", Value: 6.1}); err != nil {
		t.Fatal(err)
	}
	if len(st.ListEvents("fam-2", d2.ID, "sugar", 10)) != 1 {
		t.Fatal("event query failed")
	}
	m, err := st.AddMessage(model.Message{FamilyID: "fam-2", FromRole: "child", Title: "留言", Body: "记得吃药", TTS: true})
	if err != nil || !st.MarkMessageRead(m.ID) {
		t.Fatal("message flow failed")
	}
	if msgs := st.ListMessages("fam-2", 10); len(msgs) != 1 || !msgs[0].Read {
		t.Fatalf("message read state failed: %+v", msgs)
	}
	a, err := st.AddAlert(model.Alert{FamilyID: "fam-2", DeviceID: d2.ID, Type: "fall", Message: "检测到跌倒"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := st.ResolveAlert(a.ID); !ok {
		t.Fatal("resolve alert failed")
	}
	if len(st.ListAlerts("fam-2", "resolved", 10)) != 1 {
		t.Fatal("resolved alert query failed")
	}

	// 重启恢复：设备离线、已投递指令重新排队
	st.SetOnline(d2.ID, true)
	if _, err := st.AddCommand(model.Command{FamilyID: "fam-2", DeviceID: d2.ID, Intent: model.IntentSOS, Status: "delivered"}); err != nil {
		t.Fatal(err)
	}
	st2 := openTestPostgres(t, false)
	got, ok := st2.GetDevice(d2.ID)
	if !ok || got.Online {
		t.Fatalf("device should be offline after restart: %+v", got)
	}
	if pending := st2.ListCommands("fam-2", d2.ID, "pending", 10); len(pending) != 1 {
		t.Fatalf("delivered command should be re-queued: %+v", pending)
	}
	if !st2.DeleteDevice(d2.ID) {
		t.Fatal("delete device failed")
	}
}
