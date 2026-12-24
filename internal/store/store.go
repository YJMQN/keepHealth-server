package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

// State 落盘快照。使用 JSON 原子写入，便于零依赖部署与数据检查；
// 生产环境可在同一 Store 接口下替换为 SQLite / PostgreSQL。
type State struct {
	Devices  map[string]model.Device  `json:"devices"`
	Commands map[string]model.Command `json:"commands"`
	Events   []model.Event            `json:"events"`
	Messages []model.Message          `json:"messages"`
	Alerts   []model.Alert            `json:"alerts"`
}

// Store 并发安全的内存 + 磁盘存储。
type Store struct {
	mu    sync.RWMutex
	path  string
	state State
}

func Open(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	s := &Store{
		path: filepath.Join(dataDir, "state.json"),
		state: State{
			Devices:  map[string]model.Device{},
			Commands: map[string]model.Command{},
			Events:   []model.Event{},
			Messages: []model.Message{},
			Alerts:   []model.Alert{},
		},
	}
	if b, err := os.ReadFile(s.path); err == nil {
		if err := json.Unmarshal(b, &s.state); err != nil {
			return nil, fmt.Errorf("corrupt state file %s: %w", s.path, err)
		}
		if s.state.Devices == nil {
			s.state.Devices = map[string]model.Device{}
		}
		if s.state.Commands == nil {
			s.state.Commands = map[string]model.Command{}
		}
		// 重启后所有设备均视为离线，等待重新握手。
		for id, d := range s.state.Devices {
			d.Online = false
			s.state.Devices[id] = d
		}
		for id, c := range s.state.Commands {
			if c.Status == "delivered" {
				c.Status = "pending"
				s.state.Commands[id] = c
			}
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return s, nil
}

func (s *Store) flushLocked() error {
	b, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *Store) save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

// ---------------- Devices ----------------

func (s *Store) RegisterDevice(d model.Device) (model.Device, error) {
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
	err := s.flushLocked()
	return d, err
}

func (s *Store) GetDevice(id string) (model.Device, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, ok := s.state.Devices[id]
	return d, ok
}

func (s *Store) GetDeviceByToken(token string) (model.Device, bool) {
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

func (s *Store) ListDevices(familyID string) []model.Device {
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

func (s *Store) UpdateDevice(id string, patch map[string]interface{}) (model.Device, bool, error) {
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
	err := s.flushLocked()
	return d, true, err
}

func (s *Store) SetOnline(id string, online bool) {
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
	_ = s.flushLocked()
}

func (s *Store) DeleteDevice(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.state.Devices[id]; !ok {
		return false
	}
	delete(s.state.Devices, id)
	_ = s.flushLocked()
	return true
}

func (s *Store) RotateToken(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.state.Devices[id]
	if !ok {
		return "", false
	}
	d.Token = model.NewToken()
	s.state.Devices[id] = d
	_ = s.flushLocked()
	return d.Token, true
}

// ---------------- Commands ----------------

func (s *Store) AddCommand(c model.Command) (model.Command, error) {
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
	err := s.flushLocked()
	return c, err
}

func (s *Store) GetCommand(id string) (model.Command, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.state.Commands[id]
	return c, ok
}

func (s *Store) UpdateCommand(id string, mutate func(*model.Command)) (model.Command, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.state.Commands[id]
	if !ok {
		return model.Command{}, false, nil
	}
	mutate(&c)
	s.state.Commands[id] = c
	err := s.flushLocked()
	return c, true, err
}

func (s *Store) ListCommands(familyID, deviceID, status string, limit int) []model.Command {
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

func (s *Store) AddEvent(e model.Event) (model.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.ID == "" {
		e.ID = model.NewID("evt")
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	s.state.Events = append([]model.Event{e}, s.state.Events...)
	if len(s.state.Events) > 2000 {
		s.state.Events = s.state.Events[:2000]
	}
	err := s.flushLocked()
	return e, err
}

func (s *Store) ListEvents(familyID, deviceID, metric string, limit int) []model.Event {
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

func (s *Store) AddMessage(m model.Message) (model.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.ID == "" {
		m.ID = model.NewID("msg")
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	s.state.Messages = append([]model.Message{m}, s.state.Messages...)
	if len(s.state.Messages) > 1000 {
		s.state.Messages = s.state.Messages[:1000]
	}
	err := s.flushLocked()
	return m, err
}

func (s *Store) ListMessages(familyID string, limit int) []model.Message {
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

func (s *Store) MarkMessageRead(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.state.Messages {
		if s.state.Messages[i].ID == id {
			s.state.Messages[i].Read = true
			_ = s.flushLocked()
			return true
		}
	}
	return false
}

func (s *Store) AddAlert(a model.Alert) (model.Alert, error) {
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
	s.state.Alerts = append([]model.Alert{a}, s.state.Alerts...)
	if len(s.state.Alerts) > 1000 {
		s.state.Alerts = s.state.Alerts[:1000]
	}
	err := s.flushLocked()
	return a, err
}

func (s *Store) ListAlerts(familyID, status string, limit int) []model.Alert {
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

func (s *Store) ResolveAlert(id string) (model.Alert, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for i := range s.state.Alerts {
		if s.state.Alerts[i].ID == id {
			s.state.Alerts[i].Status = "resolved"
			s.state.Alerts[i].ResolvedAt = &now
			_ = s.flushLocked()
			return s.state.Alerts[i], true
		}
	}
	return model.Alert{}, false
}

func (s *Store) Snapshot() State {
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
