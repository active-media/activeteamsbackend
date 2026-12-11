ALTER TABLE public.report_schedules
    ADD COLUMN IF NOT EXISTS report_link text;

INSERT INTO storage.buckets (id, name, public)
VALUES ('scheduled_reports', 'scheduled_reports', true)
ON CONFLICT (id) DO UPDATE
SET public = EXCLUDED.public;
