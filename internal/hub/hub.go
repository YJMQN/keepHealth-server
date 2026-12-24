package hub

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
	"github.com/gorilla/websocket"
)

// Client 一条 WebSocket 长连接，代表一台物联网终端或一位家庭成员/医生的 App 视角。
type Client struct {
	ID       string
	FamilyID string
	DeviceID string
	Role     string // device | elder | child | doctor | iot
	Conn     *websocket.Conn
	Send     chan []byte
	LastPong time.Time
}

// Hub 按家庭维度广播；同一家庭内的设备与手机端可实时互通。
type Hub struct {
	mu      sync.RWMutex
	clients map[string]*Client
	byFam   map[string]map[string]*Client
}

func New() *Hub {
	return &Hub{
		clients: map[string]*Client{},
		byFam:   map[string]map[string]*Client{},
	}
}

func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c.ID] = c
	if h.byFam[c.FamilyID] == nil {
		h.byFam[c.FamilyID] = map[string]*Client{}
	}
	h.byFam[c.FamilyID][c.ID] = c
}

func (h *Hub) Unregister(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c, ok := h.clients[id]; ok {
		delete(h.byFam[c.FamilyID], id)
		if len(h.byFam[c.FamilyID]) == 0 {
			delete(h.byFam, c.FamilyID)
		}
		delete(h.clients, id)
		close(c.Send)
	}
}

// SendTo 定向投递给某条连接。
func (h *Hub) SendTo(id string, env model.Envelope) bool {
	h.mu.RLock()
	c, ok := h.clients[id]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	b, err := json.Marshal(env)
	if err != nil {
		return false
	}
	select {
	case c.Send <- b:
		return true
	default:
		return false
	}
}

// BroadcastFamily 向同一家庭的所有在线连接广播（可选排除发送者自身）。
func (h *Hub) BroadcastFamily(familyID, excludeID string, env model.Envelope) int {
	env.TS = time.Now().UTC()
	b, err := json.Marshal(env)
	if err != nil {
		return 0
	}
	h.mu.RLock()
	targets := make([]*Client, 0, len(h.byFam[familyID]))
	for id, c := range h.byFam[familyID] {
		if id != excludeID {
			targets = append(targets, c)
		}
	}
	h.mu.RUnlock()
	n := 0
	for _, c := range targets {
		select {
		case c.Send <- b:
			n++
		default:
			// 慢连接背压：丢弃该消息，读循环超时后会清理连接
		}
	}
	return n
}

// IsDeviceOnline 判断某设备是否至少有一条在线 device 连接。
func (h *Hub) IsDeviceOnline(deviceID string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, c := range h.clients {
		if c.Role == "device" && c.DeviceID == deviceID {
			return true
		}
	}
	return false
}

func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}
