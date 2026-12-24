package api

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/auth"
	"github.com/YJMQN/keepHealth-server/internal/config"
	"github.com/YJMQN/keepHealth-server/internal/hub"
	"github.com/YJMQN/keepHealth-server/internal/model"
	"github.com/YJMQN/keepHealth-server/internal/notify"
	"github.com/YJMQN/keepHealth-server/internal/store"
	"github.com/gorilla/websocket"
)

type Server struct {
	cfg      config.Config
	store    store.Repository
	hub      *hub.Hub
	notifier notify.Notifier
	upgrader websocket.Upgrader
}

func New(cfg config.Config, st store.Repository, h *hub.Hub, n notify.Notifier) *Server {
	return &Server{
		cfg:      cfg,
		store:    st,
		hub:      h,
		notifier: n,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			CheckOrigin: func(r *http.Request) bool {
				return cfg.CORSOrigin == "*" || r.Header.Get("Origin") == cfg.CORSOrigin
			},
		},
	}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/api/v1/protocol", s.handleProtocol)
	mux.HandleFunc("/api/v1/ws", s.handleWS)
	mux.HandleFunc("/api/v1/auth/device", s.withAPI(s.handleRegisterDevice))
	mux.HandleFunc("/api/v1/devices", s.withAPI(s.handleDevices))
	mux.HandleFunc("/api/v1/devices/rotate-token", s.withAPI(s.handleRotateToken))
	mux.HandleFunc("/api/v1/devices/", s.withAPI(s.handleDeviceByID))
	mux.HandleFunc("/api/v1/commands", s.withDeviceOrAPI(s.handleCommands))
	mux.HandleFunc("/api/v1/commands/", s.withDeviceOrAPI(s.handleCommandByID))
	mux.HandleFunc("/api/v1/telemetry", s.withDeviceOrAPI(s.handleTelemetry))
	mux.HandleFunc("/api/v1/health", s.withAPI(s.handleHealth))
	mux.HandleFunc("/api/v1/messages", s.withAPI(s.handleMessages))
	mux.HandleFunc("/api/v1/messages/", s.withAPI(s.handleMessageByID))
	mux.HandleFunc("/api/v1/alerts", s.withAPI(s.handleAlerts))
	mux.HandleFunc("/api/v1/alerts/", s.withAPI(s.handleAlertByID))
	return s.cors(mux)
}

func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.cfg.CORSHeaders(w)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withAPI(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !auth.CheckAPIToken(r, s.cfg.APIToken) {
			auth.WriteUnauthorized(w, "invalid or missing X-API-Token")
			return
		}
		fn(w, r)
	}
}

func (s *Server) withDeviceOrAPI(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if auth.CheckAPIToken(r, s.cfg.APIToken) {
			fn(w, r)
			return
		}
		if _, ok := s.store.GetDeviceByToken(r.Header.Get(auth.DeviceTokenHeader)); ok {
			fn(w, r)
			return
		}
		auth.WriteUnauthorized(w, "invalid X-API-Token or X-Device-Token")
	}
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func decode(r *http.Request, dst interface{}) error {
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	if len(body) == 0 {
		return nil
	}
	return json.Unmarshal(body, dst)
}

func queryInt(r *http.Request, key string, def int) int {
	if v := r.URL.Query().Get(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	dbState := "ok"
	status := http.StatusOK
	overall := "ok"
	if err := s.store.Ping(ctx); err != nil {
		dbState = err.Error()
		status = http.StatusServiceUnavailable
		overall = "degraded"
	}
	writeJSON(w, status, map[string]interface{}{
		"status":      overall,
		"service":     "keepHealth-server",
		"database":    dbState,
		"time":        time.Now().UTC(),
		"connections": s.hub.Count(),
	})
}

func (s *Server) handleProtocol(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"version": "1.0",
		"intents": []string{
			model.IntentSOS, model.IntentCancelSOS, model.IntentCheckIn,
			model.IntentMedSummary, model.IntentMedTaken, model.IntentMeasureBp,
			model.IntentMeasureSugar, model.IntentMeasureWeight, model.IntentCallChild,
			model.IntentHealthQuery, model.IntentDoctorAdvice, model.IntentFallOn,
			model.IntentFallOff, model.IntentAIQuestion, model.IntentTTS, model.IntentSync,
		},
		"wsAuth":        "GET /api/v1/ws?token=<deviceToken> 或 ?apiToken=<X-API-Token>&role=child&familyId=...",
		"envelopeTypes": []string{"hello", "command", "ack", "telemetry", "message", "alert", "ping", "pong", "error"},
	})
}

// ---------------- Devices ----------------

func (s *Server) handleRegisterDevice(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		ID       string `json:"id"`
		FamilyID string `json:"familyId"`
		Name     string `json:"name"`
		Model    string `json:"model"`
		Platform string `json:"platform"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	d, err := s.store.RegisterDevice(model.Device{
		ID:       req.ID,
		FamilyID: req.FamilyID,
		Name:     req.Name,
		Model:    req.Model,
		Platform: req.Platform,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]interface{}{"device": d, "token": d.Token})
}

func (s *Server) handleDevices(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"devices": s.store.ListDevices(r.URL.Query().Get("familyId")),
	})
}

func (s *Server) handleDeviceByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/v1/devices/")
	if id == "" {
		writeErr(w, http.StatusBadRequest, "missing device id")
		return
	}
	switch r.Method {
	case http.MethodPatch:
		var patch map[string]interface{}
		if err := decode(r, &patch); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid json")
			return
		}
		d, ok, err := s.store.UpdateDevice(id, patch)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !ok {
			writeErr(w, http.StatusNotFound, "device not found")
			return
		}
		s.hub.BroadcastFamily(d.FamilyID, "", model.Envelope{
			Type: "device", Payload: sanitizeDevice(d), TS: time.Now().UTC(),
		})
		writeJSON(w, http.StatusOK, map[string]interface{}{"device": sanitizeDevice(d)})
	case http.MethodDelete:
		if !s.store.DeleteDevice(id) {
			writeErr(w, http.StatusNotFound, "device not found")
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleRotateToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		DeviceID string `json:"deviceId"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	tok, ok := s.store.RotateToken(req.DeviceID)
	if !ok {
		writeErr(w, http.StatusNotFound, "device not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deviceId": req.DeviceID, "token": tok})
}

func sanitizeDevice(d model.Device) model.Device {
	d.Token = ""
	return d
}

// ---------------- Commands ----------------

func (s *Server) handleCommands(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"commands": s.store.ListCommands(q.Get("familyId"), q.Get("deviceId"), q.Get("status"), queryInt(r, "limit", 100)),
		})
	case http.MethodPost:
		var req struct {
			FamilyID string            `json:"familyId"`
			DeviceID string            `json:"deviceId"`
			Intent   string            `json:"intent"`
			Source   string            `json:"source"`
			Text     string            `json:"text"`
			Payload  map[string]string `json:"payload"`
		}
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
			return
		}
		if !model.IsValidIntent(req.Intent) {
			writeErr(w, http.StatusBadRequest, "unknown intent: "+req.Intent)
			return
		}
		if req.FamilyID == "" {
			req.FamilyID = "family-default"
		}
		if req.Source == "" {
			req.Source = "system"
		}
		c, err := s.store.AddCommand(model.Command{
			FamilyID: req.FamilyID,
			DeviceID: req.DeviceID,
			Intent:   req.Intent,
			Source:   req.Source,
			Text:     req.Text,
			Payload:  req.Payload,
			Status:   "pending",
		})
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		// 若指定了设备则只投递该设备；否则广播整个家庭所有在线终端。
		delivered := s.dispatchCommand(c)
		writeJSON(w, http.StatusCreated, map[string]interface{}{"command": c, "delivered": delivered})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) dispatchCommand(c model.Command) int {
	now := time.Now().UTC()
	c.Status = "delivered"
	c.DeliveredAt = &now
	_, _, _ = s.store.UpdateCommand(c.ID, func(p *model.Command) {
		p.Status = "delivered"
		p.DeliveredAt = &now
	})
	// 通知同一家庭所有在线连接；终端按 deviceId 过滤执行，App 端用于实时展示。
	return s.hub.BroadcastFamily(c.FamilyID, "", model.Envelope{
		Type: "command", Payload: c, TS: now,
	})
}

func (s *Server) handleCommandByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	id := strings.TrimPrefix(strings.TrimSuffix(r.URL.Path, "/ack"), "/api/v1/commands/")
	c, ok := s.store.GetCommand(id)
	if !ok {
		writeErr(w, http.StatusNotFound, "command not found")
		return
	}
	var req struct {
		Status    string            `json:"status"`
		ReplyText string            `json:"replyText"`
		Payload   map[string]string `json:"payload"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if req.Status == "" {
		req.Status = "acked"
	}
	updated, _, err := s.store.UpdateCommand(id, func(p *model.Command) {
		p.Status = req.Status
		p.ReplyText = req.ReplyText
		t := time.Now().UTC()
		p.AckedAt = &t
		if len(req.Payload) > 0 {
			if p.Payload == nil {
				p.Payload = map[string]string{}
			}
			for k, v := range req.Payload {
				p.Payload[k] = v
			}
		}
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.hub.BroadcastFamily(c.FamilyID, "", model.Envelope{
		Type: "ack", Payload: updated, TS: time.Now().UTC(),
	})
	if req.ReplyText != "" {
		_, _ = s.store.AddEvent(model.Event{
			FamilyID: c.FamilyID, DeviceID: c.DeviceID,
			Kind: "command_result", Note: req.ReplyText, Source: c.Intent,
		})
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"command": updated})
}

// ---------------- Telemetry & Health ----------------

func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var e model.Event
	if err := decode(r, &e); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if e.Kind == "" {
		writeErr(w, http.StatusBadRequest, "missing kind")
		return
	}
	if e.FamilyID == "" {
		if d, ok := s.store.GetDevice(e.DeviceID); ok {
			e.FamilyID = d.FamilyID
		}
	}
	if e.FamilyID == "" {
		e.FamilyID = "family-default"
	}
	saved, err := s.store.AddEvent(e)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.hub.BroadcastFamily(saved.FamilyID, "", model.Envelope{
		Type: "telemetry", Payload: saved, TS: time.Now().UTC(),
	})

	// SOS / 跌倒自动升级为告警并触发远端推送。
	if saved.Kind == "sos" || saved.Kind == "fall" {
		alertType := saved.Kind
		msg := "家庭物联网终端触发紧急呼救，请立即关注！"
		if alertType == "fall" {
			msg = "终端检测到疑似跌倒，请尽快确认长辈安全！"
		}
		if saved.Note != "" {
			msg += "（" + saved.Note + "）"
		}
		s.raiseAlert(saved.FamilyID, saved.DeviceID, alertType, msg)
	}
	writeJSON(w, http.StatusCreated, map[string]interface{}{"event": saved})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"events": s.store.ListEvents(q.Get("familyId"), q.Get("deviceId"), q.Get("metric"), queryInt(r, "limit", 200)),
	})
}

func (s *Server) raiseAlert(familyID, deviceID, alertType, msg string) {
	a, err := s.store.AddAlert(model.Alert{
		FamilyID: familyID, DeviceID: deviceID, Type: alertType, Message: msg,
	})
	if err != nil {
		log.Printf("add alert: %v", err)
		return
	}
	s.hub.BroadcastFamily(familyID, "", model.Envelope{
		Type: "alert", Payload: a, TS: time.Now().UTC(),
	})
	d, _ := s.store.GetDevice(deviceID)
	if n := s.notifier; n != nil {
		ctx, cancel := contextWithTimeout(5 * time.Second)
		defer cancel()
		if err := n.Notify(ctx, a, d); err != nil {
			log.Printf("notify alert %s: %v", a.ID, err)
		}
	}
}

// ---------------- Messages ----------------

func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"messages": s.store.ListMessages(r.URL.Query().Get("familyId"), queryInt(r, "limit", 100)),
		})
	case http.MethodPost:
		var req struct {
			FamilyID string `json:"familyId"`
			FromRole string `json:"fromRole"`
			Title    string `json:"title"`
			Body     string `json:"body"`
			TTS      bool   `json:"tts"`
			DeviceID string `json:"deviceId"`
		}
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid json")
			return
		}
		if req.Body == "" {
			writeErr(w, http.StatusBadRequest, "missing body")
			return
		}
		if req.FamilyID == "" {
			req.FamilyID = "family-default"
		}
		if req.FromRole == "" {
			req.FromRole = "child"
		}
		m, err := s.store.AddMessage(model.Message{
			FamilyID: req.FamilyID, FromRole: req.FromRole,
			Title: req.Title, Body: req.Body, TTS: req.TTS,
		})
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.hub.BroadcastFamily(req.FamilyID, "", model.Envelope{
			Type: "message", Payload: m, TS: time.Now().UTC(),
		})
		// 子女远程喊话 / 医生留言同时转成终端 TTS 指令，离线终端重连后可拉取执行。
		if req.TTS {
			ttsCmd, err := s.store.AddCommand(model.Command{
				FamilyID: req.FamilyID, DeviceID: req.DeviceID,
				Intent: model.IntentTTS, Source: req.FromRole,
				Text:    req.Body,
				Payload: map[string]string{"title": req.Title, "text": req.Body},
			})
			if err == nil {
				s.dispatchCommand(ttsCmd)
			}
		}
		writeJSON(w, http.StatusCreated, map[string]interface{}{"message": m})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleMessageByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/messages/")
	if r.Method == http.MethodPatch && strings.HasSuffix(path, "/read") {
		id := strings.TrimSuffix(path, "/read")
		if !s.store.MarkMessageRead(id) {
			writeErr(w, http.StatusNotFound, "message not found")
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"read": true})
		return
	}
	writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
}

// ---------------- Alerts ----------------

func (s *Server) handleAlerts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"alerts": s.store.ListAlerts(q.Get("familyId"), q.Get("status"), queryInt(r, "limit", 100)),
	})
}

func (s *Server) handleAlertByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/alerts/")
	if r.Method == http.MethodPost && strings.HasSuffix(path, "/resolve") {
		id := strings.TrimSuffix(path, "/resolve")
		a, ok := s.store.ResolveAlert(id)
		if !ok {
			writeErr(w, http.StatusNotFound, "alert not found")
			return
		}
		s.hub.BroadcastFamily(a.FamilyID, "", model.Envelope{
			Type: "alert", Payload: a, TS: time.Now().UTC(),
		})
		writeJSON(w, http.StatusOK, map[string]interface{}{"alert": a})
		return
	}
	writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
}

// ---------------- WebSocket ----------------

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var c *hub.Client
	deviceToken := q.Get("token")
	if d, ok := s.store.GetDeviceByToken(deviceToken); ok {
		c = &hub.Client{
			ID: model.NewID("ws"), FamilyID: d.FamilyID, DeviceID: d.ID,
			Role: "device", Send: make(chan []byte, 64),
		}
		s.store.SetOnline(d.ID, true)
		defer s.store.SetOnline(d.ID, false)
	} else if auth.CheckAPIToken(r, q.Get("apiToken")) {
		role := q.Get("role")
		if role == "" {
			role = "child"
		}
		c = &hub.Client{
			ID: model.NewID("ws"), FamilyID: q.Get("familyId"),
			Role: role, Send: make(chan []byte, 64),
		}
	} else {
		writeErr(w, http.StatusUnauthorized, "invalid ws token")
		return
	}

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws upgrade: %v", err)
		return
	}
	c.Conn = conn
	c.LastPong = time.Now()
	s.hub.Register(c)
	defer s.hub.Unregister(c.ID)

	// 握手成功回执 + 离线期间未确认指令补发
	_ = s.hub.SendTo(c.ID, model.Envelope{
		Type: "hello",
		Payload: map[string]interface{}{
			"clientId": c.ID, "familyId": c.FamilyID, "deviceId": c.DeviceID,
			"role": c.Role, "serverTime": time.Now().UTC(),
		},
		TS: time.Now().UTC(),
	})
	if c.Role == "device" {
		for _, pending := range s.store.ListCommands(c.FamilyID, c.DeviceID, "pending", 50) {
			_ = s.hub.SendTo(c.ID, model.Envelope{Type: "command", Payload: pending, TS: time.Now().UTC()})
			_, _, _ = s.store.UpdateCommand(pending.ID, func(p *model.Command) {
				t := time.Now().UTC()
				p.Status = "delivered"
				p.DeliveredAt = &t
			})
		}
	}

	go s.writeLoop(c)
	s.readLoop(c)
}

func (s *Server) readLoop(c *hub.Client) {
	defer func() { _ = c.Conn.Close() }()
	_ = c.Conn.SetReadDeadline(time.Now().Add(s.cfg.PingInterval * 3))
	c.Conn.SetPongHandler(func(string) error {
		c.LastPong = time.Now()
		return c.Conn.SetReadDeadline(time.Now().Add(s.cfg.PingInterval * 3))
	})
	for {
		_, data, err := c.Conn.ReadMessage()
		if err != nil {
			return
		}
		var env model.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			_ = s.hub.SendTo(c.ID, model.Envelope{Type: "error", Message: "invalid json envelope", TS: time.Now().UTC()})
			continue
		}
		switch env.Type {
		case "ping":
			_ = s.hub.SendTo(c.ID, model.Envelope{Type: "pong", TS: time.Now().UTC()})
		case "hello":
			_ = s.hub.SendTo(c.ID, model.Envelope{
				Type:    "hello",
				Payload: map[string]interface{}{"clientId": c.ID, "familyId": c.FamilyID, "serverTime": time.Now().UTC()},
				TS:      time.Now().UTC(),
			})
		case "ack":
			s.handleWSAck(c, env.Payload)
		case "telemetry":
			s.handleWSTelemetry(c, env.Payload)
		default:
			_ = s.hub.SendTo(c.ID, model.Envelope{Type: "error", Message: "unsupported type: " + env.Type, TS: time.Now().UTC()})
		}
	}
}

func (s *Server) writeLoop(c *hub.Client) {
	ticker := time.NewTicker(s.cfg.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case msg, ok := <-c.Send:
			if !ok {
				return
			}
			_ = c.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.Conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (s *Server) handleWSAck(c *hub.Client, raw interface{}) {
	b, err := json.Marshal(raw)
	if err != nil {
		return
	}
	var req struct {
		CommandID string `json:"commandId"`
		Status    string `json:"status"`
		ReplyText string `json:"replyText"`
	}
	if err := json.Unmarshal(b, &req); err != nil || req.CommandID == "" {
		return
	}
	cached, ok := s.store.GetCommand(req.CommandID)
	if !ok {
		return
	}
	if req.Status == "" {
		req.Status = "acked"
	}
	updated, _, _ := s.store.UpdateCommand(req.CommandID, func(p *model.Command) {
		p.Status = req.Status
		p.ReplyText = req.ReplyText
		t := time.Now().UTC()
		p.AckedAt = &t
	})
	s.hub.BroadcastFamily(c.FamilyID, "", model.Envelope{Type: "ack", Payload: updated, TS: time.Now().UTC()})
	if cached.Intent == model.IntentSOS && req.Status == "acked" && strings.Contains(req.ReplyText, "取消") {
		_, _ = s.store.AddEvent(model.Event{
			FamilyID: cached.FamilyID, DeviceID: cached.DeviceID,
			Kind: "command_result", Note: req.ReplyText, Source: cached.Intent,
		})
	}
}

func (s *Server) handleWSTelemetry(c *hub.Client, raw interface{}) {
	b, err := json.Marshal(raw)
	if err != nil {
		return
	}
	var e model.Event
	if err := json.Unmarshal(b, &e); err != nil || e.Kind == "" {
		return
	}
	if e.FamilyID == "" {
		e.FamilyID = c.FamilyID
	}
	if e.DeviceID == "" {
		e.DeviceID = c.DeviceID
	}
	saved, err := s.store.AddEvent(e)
	if err != nil {
		return
	}
	s.hub.BroadcastFamily(saved.FamilyID, "", model.Envelope{Type: "telemetry", Payload: saved, TS: time.Now().UTC()})
	if saved.Kind == "sos" || saved.Kind == "fall" {
		msg := "家庭物联网终端触发紧急呼救，请立即关注！"
		if saved.Kind == "fall" {
			msg = "终端检测到疑似跌倒，请尽快确认长辈安全！"
		}
		s.raiseAlert(saved.FamilyID, saved.DeviceID, saved.Kind, msg)
	}
}

func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}
