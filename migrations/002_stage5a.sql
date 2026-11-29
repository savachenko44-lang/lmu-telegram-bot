-- Run as the schema/table owner after 001_stage3.sql. A role administrator may
-- pre-create lmu_bot_app (NOLOGIN) if the migration owner lacks CREATEROLE.
BEGIN;
SET LOCAL search_path = pg_catalog, public;

-- Existing consent and settings stay in place; ordering starts at the first
-- Telegram consent action seen by this release.
ALTER TABLE public.subscribers
    ADD COLUMN IF NOT EXISTS subscription_update_id BIGINT,
    ADD COLUMN IF NOT EXISTS subscription_updated_at TIMESTAMPTZ;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid = 'public.subscribers'::regclass
           AND conname = 'subscribers_subscription_order_check'
    ) THEN
        ALTER TABLE public.subscribers ADD CONSTRAINT subscribers_subscription_order_check
            CHECK ((subscription_update_id IS NULL) = (subscription_updated_at IS NULL));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lmu_bot_app') THEN
        CREATE ROLE lmu_bot_app NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB
            NOCREATEROLE NOREPLICATION NOBYPASSRLS;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS public.lmu_admin_action (
    request_key TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('refresh','broadcast','manual_start','manual_resume')),
    chat_id BIGINT NOT NULL,
    message_id BIGINT,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('offered','pending','running','completed','uncertain')),
    expires_at TIMESTAMPTZ,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_lmu_admin_action_pending
    ON public.lmu_admin_action (accepted_at, request_key) WHERE state = 'pending';

GRANT USAGE ON SCHEMA public TO lmu_bot_app;
REVOKE CREATE ON SCHEMA public FROM lmu_bot_app;

DO $$
DECLARE
    target RECORD;
    role_name TEXT;
    grantee TEXT;
    columns TEXT;
BEGIN
    FOR target IN SELECT * FROM (VALUES
        ('subscribers', 'SELECT, INSERT, UPDATE'),
        ('users', 'SELECT, INSERT, UPDATE, DELETE'),
        ('sent', 'SELECT, INSERT'),
        ('lmu_schema_meta', 'SELECT'),
        ('lmu_schedule_state', 'SELECT, INSERT, UPDATE'),
        ('lmu_week_state', 'SELECT, INSERT, UPDATE, DELETE'),
        ('lmu_week_recipient', 'SELECT, INSERT, UPDATE'),
        ('lmu_job', 'SELECT, INSERT, UPDATE'),
        ('lmu_control_capture', 'SELECT, INSERT, UPDATE'),
        ('lmu_admin_notification', 'SELECT, INSERT, UPDATE'),
        ('lmu_admin_action', 'SELECT, INSERT, UPDATE, DELETE')
    ) AS tables(name, privileges)
    LOOP
        EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY', target.name);
        SELECT string_agg(quote_ident(attname), ', ') INTO columns
          FROM pg_attribute
         WHERE attrelid = format('public.%I', target.name)::regclass
           AND attnum > 0 AND NOT attisdropped;

        FOREACH role_name IN ARRAY ARRAY[
            'PUBLIC', 'anon', 'authenticated', 'service_role', 'authenticator', 'lmu_bot_app'
        ] LOOP
            IF role_name = 'PUBLIC' OR EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name)
            THEN
                grantee := CASE WHEN role_name = 'PUBLIC' THEN 'PUBLIC' ELSE quote_ident(role_name) END;
                EXECUTE format('REVOKE ALL ON TABLE public.%I FROM %s', target.name, grantee);
                EXECUTE format('REVOKE ALL (%s) ON TABLE public.%I FROM %s', columns, target.name, grantee);
            END IF;
        END LOOP;

        EXECUTE format('GRANT %s ON TABLE public.%I TO lmu_bot_app', target.privileges, target.name);
        EXECUTE format('DROP POLICY IF EXISTS lmu_bot_access ON public.%I', target.name);
        EXECUTE format(
            'CREATE POLICY lmu_bot_access ON public.%I '
            'FOR ALL TO lmu_bot_app USING (true) WITH CHECK (true)', target.name);
    END LOOP;
END $$;

INSERT INTO public.lmu_schema_meta(version) VALUES (2) ON CONFLICT DO NOTHING;
COMMIT;
