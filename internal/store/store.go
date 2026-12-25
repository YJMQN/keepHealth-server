package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

// Repository 是服务层依赖的持久化抽象。生产实现为 PostgreSQL（postgres.go），
// 单元测试与离线模拟使用 MemoryStore。
type Repository interface {
	RegisterDevice(d model.Device) (model.Device, error)
	GetDevice(id string) (model.Device, bool)
	GetDeviceByToken(token string) (model.Device, bool)
	ListDevices(familyID string) []model.Device
	UpdateDevice(id string, patch map[string]interface{}) (model.Device, bool, error)
	SetOnline(id string, online bool)
	DeleteDevice(id string) bool
	RotateToken(id string) (string, bool)

	AddCommand(c model.Command) (model.Command, error)
	GetCommand(id string) (model.Command, bool)
	GetCommandByIdempotencyKey(familyID, key string) (model.Command, bool)
	UpdateCommand(id string, mutate func(*model.Command)) (model.Command, bool, error)
	ListCommands(familyID, deviceID, status string, limit int) []model.Command

	AddEvent(e model.Event) (model.Event, error)
	GetEventByIdempotencyKey(familyID, key string) (model.Event, bool)
	ListEvents(familyID, deviceID, metric string, limit int) []model.Event

	AddMessage(m model.Message) (model.Message, error)
	ListMessages(familyID string, limit int) []model.Message
	MarkMessageRead(id string) bool

	AddAlert(a model.Alert) (model.Alert, error)
	ListAlerts(familyID, status string, limit int) []model.Alert
	ResolveAlert(id string) (model.Alert, bool)
	ResolveAlertBy(id, resolvedBy string) (model.Alert, bool)
	ResolveOpenAlerts(familyID, alertType, resolvedBy string) int

	Ping(ctx context.Context) error
	ExpireCommands(olderThan time.Time) int
	Close() error
}

// State 内存快照（仅用于测试与离线模拟）。
type State struct {
	Devices  map[string]model.Device
	Commands map[string]model.Command
	Events   []model.Event
	Messages []model.Message
	Alerts   []model.Alert
}

// MemoryStore 并发安全的内存实现，不落盘。
type MemoryStore struct {
	mu    sync.RWMutex
	state State
}

var _ Repository = (*MemoryStore)(nil)

func NewMemory() *MemoryStore {
	return &MemoryStore{
		state: State{
			Devices:  map[string]model.Device{},
			Commands: map[string]model.Command{},
		},
	}
}

func (s *MemoryStore) Ping(context.Context) error { return nil }

func (s *MemoryStore) ExpireCommands(olderThan time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, c := range s.state.Commands {
		if c.Status == "pending" && c.CreatedAt.Before(olderThan) {
			c.Status = "expired"
			s.state.Commands[id] = c
			n++
		}
	}
	return n
}

func (s *MemoryStore) Close() error { return nil }

// ---------------- Devices ----------------

func (s *MemoryStore) RegisterDevice(d model.Device) (model.Device, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	if d.ID == "" {
		d.ID = model.NewID("dev")
	}
	if d.FamilyID == "" {
		d.FamilyID = "family-default"
	}
	if d.Token == "" {
		d.Token = model.NewToken()
	}
	if d.Name == "" {
		d.Name = "康伴智能终端"
	}
	if d.Model == "" {
		d.Model = "watch"
	}
	if d.Platform == "" {
		d.Platform = "harmonyos"
	}
	d.VoiceReplies = true
	d.CreatedAt = now
	d.LastSeen = now
	s.state.Devices[d.ID] = d
	return d, nil
}

func (s *MemoryStore) GetDevice(id string) (model.Device, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.state.Devices[id]
	return d, ok
}

func (s *MemoryStore) GetDeviceByToken(token string) (model.Device, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if token == "" {
		return model.Device{}, false
	}
	for _, d := range s.state.Devices {
		if d.Token == token {
			return d, true
		}
	}
	return model.Device{}, false
}

func (s *MemoryStore) ListDevices(familyID string) []model.Device {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Device, 0, len(s.state.Devices))
	for _, d := range s.state.Devices {
		if familyID == "" || d.FamilyID == familyID {
			copyD := d
			copyD.Token = ""
			out = append(out, copyD)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

func (s *MemoryStore) UpdateDevice(id string, patch map[string]interface{}) (model.Device, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.state.Devices[id]
	if !ok {
		return model.Device{}, false, nil
	}
	if v, ok := patch["name"].(string); ok && v != "" {
		d.Name = v
	}
	if v, ok := patch["dnd"].(bool); ok {
		d.DND = v
	}
	if v, ok := patch["voiceReplies"].(bool); ok {
		d.VoiceReplies = v
	}
	if v, ok := patch["battery"].(float64); ok {
		d.Battery = int(v)
	}
	if v, ok := patch["online"].(bool); ok {
		d.Online = v
	}
	s.state.Devices[id] = d
	return d, true, nil
}

func (s *MemoryStore) SetOnline(id string, online bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.state.Devices[id]
	if !ok {
		return
	}
	d.Online = online
	if online {
		d.LastSeen = time.Now().UTC()
	}
	s.state.Devices[id] = d
}

func (s *MemoryStore) DeleteDevice(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.state.Devices[id]; !ok {
		return false
	}
	delete(s.state.Devices, id)
	return true
}

func (s *MemoryStore) RotateToken(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.state.Devices[id]
	if !ok {
		return "", false
	}
	d.Token = model.NewToken()
	s.state.Devices[id] = d
	return d.Token, true
}

// ---------------- Commands ----------------

func (s *MemoryStore) AddCommand(c model.Command) (model.Command, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.ID == "" {
		c.ID = model.NewID("cmd")
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = time.Now().UTC()
	}
	if c.Status == "" {
		c.Status = "pending"
	}
	s.state.Commands[c.ID] = c
	return c, nil
}

func (s *MemoryStore) GetCommandByIdempotencyKey(familyID, key string) (model.Command, bool) {
	if key == "" {
		return model.Command{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, c := range s.state.Commands {
		if c.IdempotencyKey == key && (familyID == "" || c.FamilyID == familyID) {
			return c, true
		}
	}
	return model.Command{}, false
}

func (s *MemoryStore) GetCommand(id string) (model.Command, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.state.Commands[id]
	return c, ok
}

func (s *MemoryStore) UpdateCommand(id string, mutate func(*model.Command)) (model.Command, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.state.Commands[id]
	if !ok {
		return model.Command{}, false, nil
	}
	mutate(&c)
	s.state.Commands[id] = c
	return c, true, nil
}

func (s *MemoryStore) ListCommands(familyID, deviceID, status string, limit int) []model.Command {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []model.Command{}
	for _, c := range s.state.Commands {
		if familyID != "" && c.FamilyID != familyID {
			continue
		}
		if deviceID != "" && c.DeviceID != deviceID {
			continue
		}
		if status != "" && c.Status != status {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return truncate(out, limit)
}

// ---------------- Events / Messages / Alerts ----------------

func (s *MemoryStore) AddEvent(e model.Event) (model.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.ID == "" {
		e.ID = model.NewID("evt")
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	s.state.Events = append([]model.Event{e}, s.state.Events...)
	return e, nil
}

func (s *MemoryStore) GetEventByIdempotencyKey(familyID, key string) (model.Event, bool) {
	if key == "" {
		return model.Event{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, e := range s.state.Events {
		if e.IdempotencyKey == key && (familyID == "" || e.FamilyID == familyID) {
			return e, true
		}
	}
	return model.Event{}, false
}

func (s *MemoryStore) ListEvents(familyID, deviceID, metric string, limit int) []model.Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []model.Event{}
	for _, e := range s.state.Events {
		if familyID != "" && e.FamilyID != familyID {
			continue
		}
		if deviceID != "" && e.DeviceID != deviceID {
			continue
		}
		if metric != "" && e.Metric != metric && e.Kind != metric {
			continue
		}
		out = append(out, e)
	}
	return truncate(out, limit)
}

func (s *MemoryStore) AddMessage(m model.Message) (model.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.ID == "" {
		m.ID = model.NewID("msg")
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	s.state.Messages = append([]model.Message{m}, s.state.Messages...)
	return m, nil
}

func (s *MemoryStore) ListMessages(familyID string, limit int) []model.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []model.Message{}
	for _, m := range s.state.Messages {
		if familyID == "" || m.FamilyID == familyID {
			out = append(out, m)
		}
	}
	return truncate(out, limit)
}

func (s *MemoryStore) MarkMessageRead(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.state.Messages {
		if s.state.Messages[i].ID == id {
			s.state.Messages[i].Read = true
			return true
		}
	}
	return false
}

func alertSeverity(alertType string) string {
	switch alertType {
	case "sos", "fall":
		return "critical"
	case "geofence":
		return "high"
	default:
		return "medium"
	}
}

func (s *MemoryStore) AddAlert(a model.Alert) (model.Alert, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.ID == "" {
		a.ID = model.NewID("alt")
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	if a.Status == "" {
		a.Status = "open"
	}
	if a.Severity == "" {
		a.Severity = alertSeverity(a.Type)
	}
	s.state.Alerts = append([]model.Alert{a}, s.state.Alerts...)
	return a, nil
}

func (s *MemoryStore) ListAlerts(familyID, status string, limit int) []model.Alert {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []model.Alert{}
	for _, a := range s.state.Alerts {
		if familyID != "" && a.FamilyID != familyID {
			continue
		}
		if status != "" && a.Status != status {
			continue
		}
		out = append(out, a)
	}
	return truncate(out, limit)
}

func (s *MemoryStore) ResolveAlert(id string) (model.Alert, bool) {
	return s.ResolveAlertBy(id, "")
}

func (s *MemoryStore) ResolveAlertBy(id, resolvedBy string) (model.Alert, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for i := range s.state.Alerts {
		if s.state.Alerts[i].ID == id && s.state.Alerts[i].Status == "open" {
			s.state.Alerts[i].Status = "resolved"
			s.state.Alerts[i].ResolvedAt = &now
			s.state.Alerts[i].ResolvedBy = resolvedBy
			s.state.Alerts[i].UpdatedAt = now
			return s.state.Alerts[i], true
		}
	}
	return model.Alert{}, false
}

func (s *MemoryStore) ResolveOpenAlerts(familyID, alertType, resolvedBy string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	n := 0
	for i := range s.state.Alerts {
		a := &s.state.Alerts[i]
		if a.Status != "open" {
			continue
		}
		if familyID != "" && a.FamilyID != familyID {
			continue
		}
		if alertType != "" && a.Type != alertType {
			continue
		}
		a.Status = "resolved"
		a.ResolvedAt = &now
		a.ResolvedBy = resolvedBy
		a.UpdatedAt = now
		n++
	}
	return n
}

func (s *MemoryStore) Snapshot() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

func truncate[T any](in []T, limit int) []T {
	if limit > 0 && len(in) > limit {
		return in[:limit]
	}
	return in
}
