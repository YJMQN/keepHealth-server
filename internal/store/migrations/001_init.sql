-- keepHealth-server PostgreSQL 初始化 schema（幂等，启动时自动执行）
CREATE TABLE IF NOT EXISTS devices (
    id            TEXT PRIMARY KEY,
    family_id     TEXT NOT NULL,
    name          TEXT NOT NULL DEFAULT '',
    model         TEXT NOT NULL DEFAULT 'watch',
    platform      TEXT NOT NULL DEFAULT 'harmonyos',
    token         TEXT NOT NULL UNIQUE,
    online        BOOLEAN NOT NULL DEFAULT FALSE,
    last_seen     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    battery       INTEGER NOT NULL DEFAULT 0,
    dnd           BOOLEAN NOT NULL DEFAULT FALSE,
    voice_replies BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_devices_family ON devices (family_id, created_at);

CREATE TABLE IF NOT EXISTS commands (
    id          TEXT PRIMARY KEY,
    family_id   TEXT NOT NULL,
    device_id   TEXT NOT NULL DEFAULT '',
    intent      TEXT NOT NULL,
    source      TEXT NOT NULL DEFAULT '',
    text        TEXT NOT NULL DEFAULT '',
    payload     JSONB NOT NULL DEFAULT '{}'::jsonb,
    status      TEXT NOT NULL DEFAULT 'pending',
    reply_text  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at TIMESTAMPTZ,
    acked_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_commands_query ON commands (family_id, device_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_commands_created ON commands (created_at DESC);

CREATE TABLE IF NOT EXISTS events (
    id          TEXT PRIMARY KEY,
    family_id   TEXT NOT NULL,
    device_id   TEXT NOT NULL DEFAULT '',
    kind        TEXT NOT NULL,
    metric      TEXT NOT NULL DEFAULT '',
    value       DOUBLE PRECISION NOT NULL DEFAULT 0,
    value2      DOUBLE PRECISION NOT NULL DEFAULT 0,
    unit        TEXT NOT NULL DEFAULT '',
    note        TEXT NOT NULL DEFAULT '',
    source      TEXT NOT NULL DEFAULT '',
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_events_query ON events (family_id, device_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_events_metric ON events (metric, kind, recorded_at DESC);

CREATE TABLE IF NOT EXISTS messages (
    id         TEXT PRIMARY KEY,
    family_id  TEXT NOT NULL,
    from_role  TEXT NOT NULL,
    title      TEXT NOT NULL DEFAULT '',
    body       TEXT NOT NULL DEFAULT '',
    tts        BOOLEAN NOT NULL DEFAULT FALSE,
    read       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_messages_family ON messages (family_id, created_at DESC);

CREATE TABLE IF NOT EXISTS alerts (
    id          TEXT PRIMARY KEY,
    family_id   TEXT NOT NULL,
    device_id   TEXT NOT NULL DEFAULT '',
    type        TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'open',
    message     TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_alerts_query ON alerts (family_id, status, created_at DESC);
