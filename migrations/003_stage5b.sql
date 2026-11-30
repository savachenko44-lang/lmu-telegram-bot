-- Apply as schema owner after 001 and 002. No user or consent data changes.
BEGIN;

ALTER TABLE public.lmu_control_capture
    ADD COLUMN IF NOT EXISTS composition_signature TEXT;
ALTER TABLE public.lmu_week_state
    ADD COLUMN IF NOT EXISTS snapshot_history JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS system_failures INTEGER NOT NULL DEFAULT 0;
ALTER TABLE public.lmu_week_state DROP CONSTRAINT IF EXISTS lmu_week_state_system_failures_check;
ALTER TABLE public.lmu_week_state ADD CHECK (system_failures >= 0);
ALTER TABLE public.lmu_week_recipient
    ADD COLUMN IF NOT EXISTS snapshot_ids UUID[] NOT NULL DEFAULT '{}'::uuid[];

ALTER TABLE public.lmu_admin_notification DROP CONSTRAINT IF EXISTS lmu_admin_notification_state_check;
ALTER TABLE public.lmu_admin_notification
    ADD CHECK (state IN ('pending','reserved','delivered','uncertain','suppressed'));

UPDATE public.lmu_job
   SET kind='weekly_cycle'
 WHERE kind='weekly_retry' AND job_id='weekly_cycle:' || week_key;

GRANT DELETE ON public.lmu_control_capture TO lmu_bot_app;
INSERT INTO public.lmu_schema_meta(version) VALUES (3) ON CONFLICT DO NOTHING;
COMMIT;
