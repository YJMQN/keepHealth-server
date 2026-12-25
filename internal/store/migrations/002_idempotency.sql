-- 幂等键、告警分级与数据完整性约束（幂等执行）
ALTER TABLE commands ADD COLUMN IF NOT EXISTS idempotency_key TEXT;
ALTER TABLE events ADD COLUMN IF NOT EXISTS idempotency_key TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS idx_commands_idem
    ON commands (family_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idem
    ON events (family_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

ALTER TABLE devices ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE commands ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS severity TEXT NOT NULL DEFAULT 'high';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS resolved_by TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_alerts_family_type_status
    ON alerts (family_id, type, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_commands_expiry
    ON commands (status, created_at) WHERE status = 'pending';

DO $$ BEGIN
    ALTER TABLE commands ADD CONSTRAINT chk_commands_status
        CHECK (status IN ('pending', 'delivered', 'acked', 'expired'));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE alerts ADD CONSTRAINT chk_alerts_status
        CHECK (status IN ('open', 'resolved'));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE alerts ADD CONSTRAINT chk_alerts_severity
        CHECK (severity IN ('low', 'medium', 'high', 'critical'));
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE events ADD CONSTRAINT chk_events_kind_nonempty
        CHECK (length(trim(kind)) > 0);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
