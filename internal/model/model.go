package model

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"time"
)

// 意图枚举与 keepHealth-lot（Dart / ArkTS）中的 IotIntent 保持一致。
const (
	IntentSOS           = "sos"
	IntentCancelSOS     = "cancelSos"
	IntentCheckIn       = "checkIn"
	IntentMedSummary    = "medSummary"
	IntentMedTaken      = "medTaken"
	IntentMeasureBp     = "measureBp"
	IntentMeasureSugar  = "measureSugar"
	IntentMeasureWeight = "measureWeight"
	IntentCallChild     = "callChild"
	IntentHealthQuery   = "healthQuery"
	IntentDoctorAdvice  = "doctorAdvice"
	IntentFallOn        = "fallOn"
	IntentFallOff       = "fallOff"
	IntentAIQuestion    = "aiQuestion"
	IntentTTS           = "tts"
	IntentSync          = "sync"
	IntentUnknown       = "unknown"
)

var validIntents = map[string]bool{
	IntentSOS: true, IntentCancelSOS: true, IntentCheckIn: true,
	IntentMedSummary: true, IntentMedTaken: true, IntentMeasureBp: true,
	IntentMeasureSugar: true, IntentMeasureWeight: true, IntentCallChild: true,
	IntentHealthQuery: true, IntentDoctorAdvice: true, IntentFallOn: true,
	IntentFallOff: true, IntentAIQuestion: true, IntentTTS: true,
	IntentSync: true, IntentUnknown: true,
}

func IsValidIntent(s string) bool { return validIntents[strings.TrimSpace(s)] }

func IsUrgentIntent(s string) bool {
	return s == IntentSOS || s == IntentCancelSOS
}

// Device 表示接入的家庭物联网终端（手环、手表、智能音箱、养老屏或手机端模拟终端）。
type Device struct {
	ID           string    `json:"id"`
	FamilyID     string    `json:"familyId"`
	Name         string    `json:"name"`
	Model        string    `json:"model"`    // watch | band | speaker | screen | phone
	Platform     string    `json:"platform"` // harmonyos | flutter | android | ios
	Token        string    `json:"token,omitempty"`
	Online       bool      `json:"online"`
	LastSeen     time.Time `json:"lastSeen"`
	Battery      int       `json:"battery"`
	DND          bool      `json:"dnd"`
	VoiceReplies bool      `json:"voiceReplies"`
	CreatedAt    time.Time `json:"createdAt"`
}

// Command 由手机端/医生端/后端下发给终端执行；SOS 类紧急指令绕过免打扰。
type Command struct {
	ID             string            `json:"id"`
	FamilyID       string            `json:"familyId"`
	DeviceID       string            `json:"deviceId"`
	Intent         string            `json:"intent"`
	Source         string            `json:"source"` // voice | button | hardware | child | doctor | system
	Text           string            `json:"text"`
	Payload        map[string]string `json:"payload,omitempty"`
	Status         string            `json:"status"` // pending | delivered | acked | expired
	ReplyText      string            `json:"replyText,omitempty"`
	CreatedAt      time.Time         `json:"createdAt"`
	UpdatedAt      time.Time         `json:"updatedAt,omitempty"`
	DeliveredAt    *time.Time        `json:"deliveredAt,omitempty"`
	AckedAt        *time.Time        `json:"ackedAt,omitempty"`
	IdempotencyKey string            `json:"idempotencyKey,omitempty"`
}

// Event 终端上报的遥测数据：健康指标、跌倒、SOS、报平安、电量等。
type Event struct {
	ID             string    `json:"id"`
	FamilyID       string    `json:"familyId"`
	DeviceID       string    `json:"deviceId"`
	Kind           string    `json:"kind"`             // health | fall | sos | checkin | battery | step | command_result
	Metric         string    `json:"metric,omitempty"` // bp | sugar | heartRate | weight | steps | spo2
	Value          float64   `json:"value,omitempty"`
	Value2         float64   `json:"value2,omitempty"`
	Unit           string    `json:"unit,omitempty"`
	Note           string    `json:"note,omitempty"`
	Source         string    `json:"source,omitempty"`
	Time           time.Time `json:"time"`
	IdempotencyKey string    `json:"idempotencyKey,omitempty"`
}

// Message 家庭成员/医生与终端之间的消息；tts=true 时终端自动朗读。
type Message struct {
	ID        string    `json:"id"`
	FamilyID  string    `json:"familyId"`
	FromRole  string    `json:"fromRole"` // child | doctor | elder | system
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	TTS       bool      `json:"tts"`
	Read      bool      `json:"read"`
	CreatedAt time.Time `json:"createdAt"`
}

// Alert 需要多端感知的告警（SOS、跌倒、指标异常、超出安全圈）。
type Alert struct {
	ID         string     `json:"id"`
	FamilyID   string     `json:"familyId"`
	DeviceID   string     `json:"deviceId"`
	Type       string     `json:"type"`     // sos | fall | abnormal | geofence
	Status     string     `json:"status"`   // open | resolved
	Severity   string     `json:"severity"` // low | medium | high | critical
	Message    string     `json:"message"`
	CreatedAt  time.Time  `json:"createdAt"`
	UpdatedAt  time.Time  `json:"updatedAt,omitempty"`
	ResolvedAt *time.Time `json:"resolvedAt,omitempty"`
	ResolvedBy string     `json:"resolvedBy,omitempty"`
}

// Envelope WebSocket 消息信封，设备端与手机端共用。
type Envelope struct {
	Type    string      `json:"type"` // hello | command | ack | telemetry | message | alert | ping | pong | error
	Payload interface{} `json:"payload,omitempty"`
	Message string      `json:"message,omitempty"`
	TS      time.Time   `json:"ts"`
}

// NewID 生成带前缀的随机 ID，避免依赖外部 UUID 库。
func NewID(prefix string) string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// NewToken 生成 32 字节随机十六进制设备令牌。
func NewToken() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
