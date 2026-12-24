package store

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/YJMQN/keepHealth-server/internal/model"
	_ "github.com/lib/pq"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// PostgresStore 基于 PostgreSQL 的生产持久化实现。
// 所有写操作均使用参数化 SQL；Unix 时间戳字段统一以 UTC 保存。
type PostgresStore struct {
	db *sql.DB
}

var _ Repository = (*PostgresStore)(nil)

// OpenPostgres 连接 PostgreSQL、执行幂等迁移并恢复服务重启前的运行状态。
func OpenPostgres(dsn string, maxOpen, maxIdle int, connLifetime, connectTimeout time.Duration) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(connLifetime)

	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s := &PostgresStore{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate postgres: %w", err)
	}
	if err := s.recover(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("recover postgres state: %w", err)
	}
	return s, nil
}

func (s *PostgresStore) migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version   TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`); err != nil {
		return err
	}
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		var exists bool
		if err := s.db.QueryRowContext(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&exists); err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if exists {
			continue
		}
		content, err := migrationFS.ReadFile("migrations/" + name)
		if err != nil {
			return err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, string(content)); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING`, name); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		log.Printf("postgres migration applied: %s", name)
	}
	return nil
}

// recover 与旧版行为一致：重启后设备视为离线，已投递未回执指令重新排队。
func (s *PostgresStore) recover(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `UPDATE devices SET online = FALSE`); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE commands SET status = 'pending', delivered_at = NULL WHERE status = 'delivered'`)
	return err
}

func (s *PostgresStore) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *PostgresStore) Close() error { return s.db.Close() }

func logStoreErr(op string, err error) {
	if err != nil {
		log.Printf("postgres %s failed: %v", op, err)
	}
}

// ---------------- Devices ----------------

func (s *PostgresStore) RegisterDevice(d model.Device) (model.Device, error) {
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
	d.Online = false
	d.VoiceReplies = true
	d.CreatedAt = now
	d.LastSeen = now
	_, err := s.db.Exec(`
		INSERT INTO devices (id, family_id, name, model, platform, token, online, last_seen, battery, dnd, voice_replies, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		d.ID, d.FamilyID, d.Name, d.Model, d.Platform, d.Token, d.Online,
		d.LastSeen, d.Battery, d.DND, d.VoiceReplies, d.CreatedAt)
	return d, err
}

const deviceColumns = `id, family_id, name, model, platform, token, online, last_seen, battery, dnd, voice_replies, created_at`

func scanDevice(row interface{ Scan(...interface{}) error }) (model.Device, error) {
	var d model.Device
	err := row.Scan(&d.ID, &d.FamilyID, &d.Name, &d.Model, &d.Platform, &d.Token,
		&d.Online, &d.LastSeen, &d.Battery, &d.DND, &d.VoiceReplies, &d.CreatedAt)
	return d, err
}

func (s *PostgresStore) GetDevice(id string) (model.Device, bool) {
	d, err := scanDevice(s.db.QueryRow(`SELECT `+deviceColumns+` FROM devices WHERE id = $1`, id))
	if err != nil {
		if err != sql.ErrNoRows {
			logStoreErr("get device", err)
		}
		return model.Device{}, false
	}
	return d, true
}

func (s *PostgresStore) GetDeviceByToken(token string) (model.Device, bool) {
	if token == "" {
		return model.Device{}, false
	}
	d, err := scanDevice(s.db.QueryRow(`SELECT `+deviceColumns+` FROM devices WHERE token = $1`, token))
	if err != nil {
		if err != sql.ErrNoRows {
			logStoreErr("get device by token", err)
		}
		return model.Device{}, false
	}
	return d, true
}

func (s *PostgresStore) ListDevices(familyID string) []model.Device {
	q := `SELECT ` + deviceColumns + ` FROM devices`
	args := []interface{}{}
	if familyID != "" {
		q += ` WHERE family_id = $1`
		args = append(args, familyID)
	}
	q += ` ORDER BY created_at ASC`
	rows, err := s.db.Query(q, args...)
	if err != nil {
		logStoreErr("list devices", err)
		return []model.Device{}
	}
	defer rows.Close()
	out := []model.Device{}
	for rows.Next() {
		d, err := scanDevice(rows)
		if err != nil {
			logStoreErr("scan device", err)
			continue
		}
		d.Token = ""
		out = append(out, d)
	}
	return out
}

func (s *PostgresStore) UpdateDevice(id string, patch map[string]interface{}) (model.Device, bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return model.Device{}, false, err
	}
	defer tx.Rollback()
	d, err := scanDevice(tx.QueryRow(`SELECT `+deviceColumns+` FROM devices WHERE id = $1 FOR UPDATE`, id))
	if err == sql.ErrNoRows {
		return model.Device{}, false, nil
	}
	if err != nil {
		return model.Device{}, false, err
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
	_, err = tx.Exec(`UPDATE devices SET name=$2, dnd=$3, voice_replies=$4, battery=$5, online=$6 WHERE id=$1`,
		d.ID, d.Name, d.DND, d.VoiceReplies, d.Battery, d.Online)
	if err != nil {
		return model.Device{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return model.Device{}, false, err
	}
	return d, true, nil
}

func (s *PostgresStore) SetOnline(id string, online bool) {
	var err error
	if online {
		_, err = s.db.Exec(`UPDATE devices SET online = TRUE, last_seen = NOW() WHERE id = $1`, id)
	} else {
		_, err = s.db.Exec(`UPDATE devices SET online = FALSE WHERE id = $1`, id)
	}
	logStoreErr("set online", err)
}

func (s *PostgresStore) DeleteDevice(id string) bool {
	res, err := s.db.Exec(`DELETE FROM devices WHERE id = $1`, id)
	if err != nil {
		logStoreErr("delete device", err)
		return false
	}
	n, _ := res.RowsAffected()
	return n > 0
}

func (s *PostgresStore) RotateToken(id string) (string, bool) {
	tok := model.NewToken()
	res, err := s.db.Exec(`UPDATE devices SET token = $2 WHERE id = $1`, id, tok)
	if err != nil {
		logStoreErr("rotate token", err)
		return "", false
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return "", false
	}
	return tok, true
}

// ---------------- Commands ----------------

const commandColumns = `id, family_id, device_id, intent, source, text, payload, status, reply_text, created_at, delivered_at, acked_at`

func scanCommand(row interface{ Scan(...interface{}) error }) (model.Command, error) {
	var c model.Command
	var payload []byte
	err := row.Scan(&c.ID, &c.FamilyID, &c.DeviceID, &c.Intent, &c.Source, &c.Text,
		&payload, &c.Status, &c.ReplyText, &c.CreatedAt, &c.DeliveredAt, &c.AckedAt)
	if err != nil {
		return c, err
	}
	if len(payload) > 0 && string(payload) != "null" {
		_ = json.Unmarshal(payload, &c.Payload)
	}
	return c, nil
}

func (s *PostgresStore) AddCommand(c model.Command) (model.Command, error) {
	if c.ID == "" {
		c.ID = model.NewID("cmd")
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = time.Now().UTC()
	}
	if c.Status == "" {
		c.Status = "pending"
	}
	payload, err := json.Marshal(c.Payload)
	if err != nil {
		return c, err
	}
	if string(payload) == "null" {
		payload = []byte("{}")
	}
	_, err = s.db.Exec(`
		INSERT INTO commands (id, family_id, device_id, intent, source, text, payload, status, reply_text, created_at, delivered_at, acked_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		c.ID, c.FamilyID, c.DeviceID, c.Intent, c.Source, c.Text, payload,
		c.Status, c.ReplyText, c.CreatedAt, c.DeliveredAt, c.AckedAt)
	return c, err
}

func (s *PostgresStore) GetCommand(id string) (model.Command, bool) {
	c, err := scanCommand(s.db.QueryRow(`SELECT `+commandColumns+` FROM commands WHERE id = $1`, id))
	if err != nil {
		if err != sql.ErrNoRows {
			logStoreErr("get command", err)
		}
		return model.Command{}, false
	}
	return c, true
}

func (s *PostgresStore) UpdateCommand(id string, mutate func(*model.Command)) (model.Command, bool, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return model.Command{}, false, err
	}
	defer tx.Rollback()
	c, err := scanCommand(tx.QueryRow(`SELECT `+commandColumns+` FROM commands WHERE id = $1 FOR UPDATE`, id))
	if err == sql.ErrNoRows {
		return model.Command{}, false, nil
	}
	if err != nil {
		return model.Command{}, false, err
	}
	mutate(&c)
	payload, err := json.Marshal(c.Payload)
	if err != nil {
		return model.Command{}, false, err
	}
	if string(payload) == "null" {
		payload = []byte("{}")
	}
	_, err = tx.Exec(`UPDATE commands SET status=$2, reply_text=$3, payload=$4, delivered_at=$5, acked_at=$6 WHERE id=$1`,
		c.ID, c.Status, c.ReplyText, payload, c.DeliveredAt, c.AckedAt)
	if err != nil {
		return model.Command{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return model.Command{}, false, err
	}
	return c, true, nil
}

func (s *PostgresStore) ListCommands(familyID, deviceID, status string, limit int) []model.Command {
	q := `SELECT ` + commandColumns + ` FROM commands WHERE 1=1`
	args := []interface{}{}
	if familyID != "" {
		args = append(args, familyID)
		q += fmt.Sprintf(` AND family_id = $%d`, len(args))
	}
	if deviceID != "" {
		args = append(args, deviceID)
		q += fmt.Sprintf(` AND device_id = $%d`, len(args))
	}
	if status != "" {
		args = append(args, status)
		q += fmt.Sprintf(` AND status = $%d`, len(args))
	}
	q += ` ORDER BY created_at DESC`
	if limit > 0 {
		args = append(args, limit)
		q += fmt.Sprintf(` LIMIT $%d`, len(args))
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		logStoreErr("list commands", err)
		return []model.Command{}
	}
	defer rows.Close()
	out := []model.Command{}
	for rows.Next() {
		c, err := scanCommand(rows)
		if err != nil {
			logStoreErr("scan command", err)
			continue
		}
		out = append(out, c)
	}
	return out
}

// ---------------- Events ----------------

const eventColumns = `id, family_id, device_id, kind, metric, value, value2, unit, note, source, recorded_at`

func scanEvent(row interface{ Scan(...interface{}) error }) (model.Event, error) {
	var e model.Event
	err := row.Scan(&e.ID, &e.FamilyID, &e.DeviceID, &e.Kind, &e.Metric,
		&e.Value, &e.Value2, &e.Unit, &e.Note, &e.Source, &e.Time)
	return e, err
}

func (s *PostgresStore) AddEvent(e model.Event) (model.Event, error) {
	if e.ID == "" {
		e.ID = model.NewID("evt")
	}
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	_, err := s.db.Exec(`
		INSERT INTO events (id, family_id, device_id, kind, metric, value, value2, unit, note, source, recorded_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		e.ID, e.FamilyID, e.DeviceID, e.Kind, e.Metric, e.Value, e.Value2,
		e.Unit, e.Note, e.Source, e.Time)
	return e, err
}

func (s *PostgresStore) ListEvents(familyID, deviceID, metric string, limit int) []model.Event {
	q := `SELECT ` + eventColumns + ` FROM events WHERE 1=1`
	args := []interface{}{}
	if familyID != "" {
		args = append(args, familyID)
		q += fmt.Sprintf(` AND family_id = $%d`, len(args))
	}
	if deviceID != "" {
		args = append(args, deviceID)
		q += fmt.Sprintf(` AND device_id = $%d`, len(args))
	}
	if metric != "" {
		args = append(args, metric, metric)
		q += fmt.Sprintf(` AND (metric = $%d OR kind = $%d)`, len(args)-1, len(args))
	}
	q += ` ORDER BY recorded_at DESC`
	if limit > 0 {
		args = append(args, limit)
		q += fmt.Sprintf(` LIMIT $%d`, len(args))
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		logStoreErr("list events", err)
		return []model.Event{}
	}
	defer rows.Close()
	out := []model.Event{}
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			logStoreErr("scan event", err)
			continue
		}
		out = append(out, e)
	}
	return out
}

// ---------------- Messages ----------------

const messageColumns = `id, family_id, from_role, title, body, tts, read, created_at`

func scanMessage(row interface{ Scan(...interface{}) error }) (model.Message, error) {
	var m model.Message
	err := row.Scan(&m.ID, &m.FamilyID, &m.FromRole, &m.Title, &m.Body, &m.TTS, &m.Read, &m.CreatedAt)
	return m, err
}

func (s *PostgresStore) AddMessage(m model.Message) (model.Message, error) {
	if m.ID == "" {
		m.ID = model.NewID("msg")
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	_, err := s.db.Exec(`
		INSERT INTO messages (id, family_id, from_role, title, body, tts, read, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		m.ID, m.FamilyID, m.FromRole, m.Title, m.Body, m.TTS, m.Read, m.CreatedAt)
	return m, err
}

func (s *PostgresStore) ListMessages(familyID string, limit int) []model.Message {
	q := `SELECT ` + messageColumns + ` FROM messages`
	args := []interface{}{}
	if familyID != "" {
		args = append(args, familyID)
		q += ` WHERE family_id = $1`
	}
	q += ` ORDER BY created_at DESC`
	if limit > 0 {
		args = append(args, limit)
		q += fmt.Sprintf(` LIMIT $%d`, len(args))
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		logStoreErr("list messages", err)
		return []model.Message{}
	}
	defer rows.Close()
	out := []model.Message{}
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			logStoreErr("scan message", err)
			continue
		}
		out = append(out, m)
	}
	return out
}

func (s *PostgresStore) MarkMessageRead(id string) bool {
	res, err := s.db.Exec(`UPDATE messages SET read = TRUE WHERE id = $1`, id)
	if err != nil {
		logStoreErr("mark message read", err)
		return false
	}
	n, _ := res.RowsAffected()
	return n > 0
}

// ---------------- Alerts ----------------

const alertColumns = `id, family_id, device_id, type, status, message, created_at, resolved_at`

func scanAlert(row interface{ Scan(...interface{}) error }) (model.Alert, error) {
	var a model.Alert
	err := row.Scan(&a.ID, &a.FamilyID, &a.DeviceID, &a.Type, &a.Status, &a.Message, &a.CreatedAt, &a.ResolvedAt)
	return a, err
}

func (s *PostgresStore) AddAlert(a model.Alert) (model.Alert, error) {
	if a.ID == "" {
		a.ID = model.NewID("alt")
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	if a.Status == "" {
		a.Status = "open"
	}
	_, err := s.db.Exec(`
		INSERT INTO alerts (id, family_id, device_id, type, status, message, created_at, resolved_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		a.ID, a.FamilyID, a.DeviceID, a.Type, a.Status, a.Message, a.CreatedAt, a.ResolvedAt)
	return a, err
}

func (s *PostgresStore) ListAlerts(familyID, status string, limit int) []model.Alert {
	q := `SELECT ` + alertColumns + ` FROM alerts WHERE 1=1`
	args := []interface{}{}
	if familyID != "" {
		args = append(args, familyID)
		q += fmt.Sprintf(` AND family_id = $%d`, len(args))
	}
	if status != "" {
		args = append(args, status)
		q += fmt.Sprintf(` AND status = $%d`, len(args))
	}
	q += ` ORDER BY created_at DESC`
	if limit > 0 {
		args = append(args, limit)
		q += fmt.Sprintf(` LIMIT $%d`, len(args))
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		logStoreErr("list alerts", err)
		return []model.Alert{}
	}
	defer rows.Close()
	out := []model.Alert{}
	for rows.Next() {
		a, err := scanAlert(rows)
		if err != nil {
			logStoreErr("scan alert", err)
			continue
		}
		out = append(out, a)
	}
	return out
}

func (s *PostgresStore) ResolveAlert(id string) (model.Alert, bool) {
	now := time.Now().UTC()
	a, err := scanAlert(s.db.QueryRow(`
		UPDATE alerts SET status = 'resolved', resolved_at = $2
		WHERE id = $1 AND status = 'open'
		RETURNING `+alertColumns, id, now))
	if err != nil {
		if err != sql.ErrNoRows {
			logStoreErr("resolve alert", err)
		}
		return model.Alert{}, false
	}
	return a, true
}
