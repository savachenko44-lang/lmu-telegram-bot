-- Stage 3 persistent state for LMU Schedule Bot.
-- Apply manually by the owner after review and backup. Never applied by the bot.
-- This migration is idempotent and does not change existing user rows.

BEGIN;

-- Legacy application tables. They are created by the migration owner so the
-- application role does not need DDL privileges at startup.
CREATE TABLE IF NOT EXISTS subscribers (
    chat_id BIGINT PRIMARY KEY,
    notify_24h INTEGER DEFAULT 1,
    notify_1h INTEGER DEFAULT 1,
    notify_start INTEGER DEFAULT 1,
    daily INTEGER DEFAULT 1,
    tz TEXT DEFAULT 'UTC',
    offset_minutes INTEGER DEFAULT 0,
    lang TEXT DEFAULT 'ru',
    feedback_mode INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sent (
    event_id TEXT,
    chat_id BIGINT,
    kind TEXT,
    PRIMARY KEY (event_id, chat_id, kind)
);

CREATE TABLE IF NOT EXISTS users (
    chat_id BIGINT PRIMARY KEY,
    first_seen TIMESTAMPTZ DEFAULT NOW(),
    last_seen TIMESTAMPTZ DEFAULT NOW()
);

ALTER TABLE subscribers ADD COLUMN IF NOT EXISTS lang TEXT DEFAULT 'ru';
ALTER TABLE subscribers ADD COLUMN IF NOT EXISTS feedback_mode INTEGER DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS last_seen TIMESTAMPTZ DEFAULT NOW();

CREATE TABLE IF NOT EXISTS lmu_schema_meta (
    version    INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS lmu_schedule_state (
    id                    INTEGER PRIMARY KEY CHECK (id = 1),
    snapshot_id           UUID NOT NULL,
    events                JSONB NOT NULL,
    composition_signature TEXT NOT NULL,
    times_signature       TEXT NOT NULL,
    load_started_at       TIMESTAMPTZ NOT NULL,
    load_finished_at      TIMESTAMPTZ NOT NULL,
    stored_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    source                TEXT NOT NULL DEFAULT 'racecontrol'
);

CREATE TABLE IF NOT EXISTS lmu_week_state (
    week_key               TEXT PRIMARY KEY,
    control_signature      TEXT,
    control_captured_at    TIMESTAMPTZ,
    control_state          TEXT NOT NULL DEFAULT 'missing'
        CHECK (control_state IN ('missing','valid','error')),
    control_error_at       TIMESTAMPTZ,
    snapshot_id            UUID,
    confirmed_snapshot     JSONB,
    snapshot_hash          TEXT,
    composition_signature  TEXT,
    times_signature        TEXT,
    load_started_at        TIMESTAMPTZ,
    load_finished_at       TIMESTAMPTZ,
    schedule_stored_at     TIMESTAMPTZ,
    confirmed_at           TIMESTAMPTZ,
    send_started_at        TIMESTAMPTZ,
    send_completed_at      TIMESTAMPTZ,
    recipients_frozen_at   TIMESTAMPTZ,
    final_alert_sent_at    TIMESTAMPTZ,
    manual_hold            BOOLEAN NOT NULL DEFAULT FALSE,
    service_version        TEXT,
    attempt_count          INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_retry_at          TIMESTAMPTZ,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS lmu_week_recipient (
    week_key      TEXT NOT NULL REFERENCES lmu_week_state(week_key) ON DELETE CASCADE,
    chat_id       BIGINT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN
        ('pending','sending','sent','deferred','failed','uncertain','skipped')),
    attempt_id    UUID,
    owner_id      TEXT,
    lease_until   TIMESTAMPTZ,
    attempts      INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_retry_at TIMESTAMPTZ,
    claimed_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    message_hash  TEXT,
    error_code    TEXT,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (week_key, chat_id)
);

CREATE TABLE IF NOT EXISTS lmu_job (
    job_id      TEXT PRIMARY KEY,
    week_key    TEXT REFERENCES lmu_week_state(week_key) ON DELETE CASCADE,
    kind        TEXT NOT NULL CHECK (kind IN
        ('daily_update','weekly_cycle','weekly_digest','weekly_retry','digest_resume','reconcile')),
    run_at      TIMESTAMPTZ NOT NULL,
    state       TEXT NOT NULL DEFAULT 'planned'
        CHECK (state IN ('planned','running','completed','expired','abandoned')),
    attempt_id  UUID,
    owner_id    TEXT,
    lease_until TIMESTAMPTZ,
    payload     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS lmu_control_capture (
    week_key     TEXT PRIMARY KEY,
    started_at   TIMESTAMPTZ NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('in_progress','committed','failed')),
    completed_at TIMESTAMPTZ,
    attempt_id   UUID,
    owner_id     TEXT
);

CREATE TABLE IF NOT EXISTS lmu_admin_notification (
    week_key    TEXT NOT NULL REFERENCES lmu_week_state(week_key) ON DELETE CASCADE,
    kind        TEXT NOT NULL CHECK (kind IN
        ('cycle_start_failed','partial_digest','final_alert')),
    state       TEXT NOT NULL CHECK (state IN ('pending','reserved','delivered','uncertain')),
    attempt_id  UUID,
    owner_id    TEXT,
    lease_until TIMESTAMPTZ,
    next_retry_at TIMESTAMPTZ,
    error_code  TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (week_key, kind)
);

CREATE INDEX IF NOT EXISTS idx_lmu_job_due
    ON lmu_job (state, run_at) WHERE state IN ('planned','expired');
CREATE INDEX IF NOT EXISTS idx_lmu_recipient_pending
    ON lmu_week_recipient (week_key, status)
    WHERE status IN ('pending','sending','deferred');
CREATE INDEX IF NOT EXISTS idx_lmu_week_retry
    ON lmu_week_state (next_retry_at) WHERE send_completed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_lmu_notify_due
    ON lmu_admin_notification (state, next_retry_at)
    WHERE state IN ('pending','expired');

ALTER TABLE lmu_schedule_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE lmu_week_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE lmu_week_recipient ENABLE ROW LEVEL SECURITY;
ALTER TABLE lmu_job ENABLE ROW LEVEL SECURITY;
ALTER TABLE lmu_control_capture ENABLE ROW LEVEL SECURITY;
ALTER TABLE lmu_admin_notification ENABLE ROW LEVEL SECURITY;
ALTER TABLE lmu_schema_meta ENABLE ROW LEVEL SECURITY;

REVOKE ALL ON lmu_schedule_state, lmu_week_state, lmu_week_recipient,
    lmu_job, lmu_control_capture, lmu_admin_notification, lmu_schema_meta
    FROM PUBLIC;

DO $$
DECLARE role_name TEXT;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['anon', 'authenticated'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('REVOKE ALL ON lmu_schedule_state, lmu_week_state, '
                           'lmu_week_recipient, lmu_job, lmu_control_capture, '
                           'lmu_admin_notification, lmu_schema_meta FROM %I', role_name);
        END IF;
    END LOOP;
END $$;

-- No broad GRANT is provided here. The owner grants least-privilege permissions
-- to the confirmed application role manually after RLS policy review.

ALTER TABLE subscribers ENABLE ROW LEVEL SECURITY;
ALTER TABLE sent ENABLE ROW LEVEL SECURITY;
ALTER TABLE users ENABLE ROW LEVEL SECURITY;

REVOKE ALL ON subscribers, sent, users FROM PUBLIC;

DO $$
DECLARE role_name TEXT;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['anon', 'authenticated'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('REVOKE ALL ON subscribers, sent, users FROM %I', role_name);
        END IF;
    END LOOP;
END $$;

INSERT INTO lmu_schema_meta(version) VALUES (1) ON CONFLICT DO NOTHING;

COMMIT;
