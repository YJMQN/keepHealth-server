package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
)

// Notifier 将 SOS / 跌倒等告警转发到远端推送通道（华为 Push Kit / FCM / APNs 网桥）。
type Notifier interface {
	Notify(ctx context.Context, alert model.Alert, device model.Device) error
}

type LogNotifier struct{}

func (LogNotifier) Notify(_ context.Context, alert model.Alert, device model.Device) error {
	log.Printf("[ALERT] type=%s family=%s device=%s(%s) msg=%s",
		alert.Type, alert.FamilyID, device.ID, device.Name, alert.Message)
	return nil
}

// WebhookNotifier 把告警 POST 给推送网桥，由网桥调用华为 Push Kit / FCM / APNs。
type WebhookNotifier struct {
	URL        string
	Token      string
	HTTPClient *http.Client
}

func NewWebhookNotifier(url, token string) *WebhookNotifier {
	return &WebhookNotifier{
		URL:        url,
		Token:      token,
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	}
}

type webhookPayload struct {
	Event    string       `json:"event"`
	Alert    model.Alert  `json:"alert"`
	Device   model.Device `json:"device"`
	Priority string       `json:"priority"`
}

func (w *WebhookNotifier) Notify(ctx context.Context, alert model.Alert, device model.Device) error {
	if w.URL == "" {
		return nil
	}
	device.Token = "" // 绝不外泄设备令牌
	body, err := json.Marshal(webhookPayload{
		Event:    "kangban.alert",
		Alert:    alert,
		Device:   device,
		Priority: "urgent",
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.Token != "" {
		req.Header.Set("Authorization", "Bearer "+w.Token)
	}
	resp, err := w.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("push webhook: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("push webhook status %d", resp.StatusCode)
	}
	return nil
}

// MultiNotifier 同时写日志并投递远端推送网桥。
type MultiNotifier struct{ Items []Notifier }

func (m MultiNotifier) Notify(ctx context.Context, alert model.Alert, device model.Device) error {
	for _, n := range m.Items {
		if err := n.Notify(ctx, alert, device); err != nil {
			return err
		}
	}
	return nil
}
