ALTER TABLE IF EXISTS public.report_runs
    ADD COLUMN IF NOT EXISTS scope_owner_person_id text;

CREATE INDEX IF NOT EXISTS report_runs_org_owner_created_at_idx
    ON public.report_runs (org, scope_owner_person_id, created_at DESC);

ALTER TABLE IF EXISTS public.report_schedules
    ADD COLUMN IF NOT EXISTS scope_owner_person_id text;

ALTER TABLE public."People"
    ADD COLUMN IF NOT EXISTS "LeaderPath" text[];

UPDATE public."People"
SET "LeaderPath" = array_remove(ARRAY[
    NULLIF(btrim("LeaderPath[0]"), ''),
    NULLIF(btrim("LeaderPath[1]"), ''),
    NULLIF(btrim("LeaderPath[2]"), ''),
    NULLIF(btrim("LeaderPath[3]"), '')
], NULL)
WHERE "LeaderPath" IS NULL;

CREATE INDEX IF NOT EXISTS people_leaderpath_gin_idx
    ON public."People" USING gin ("LeaderPath");

UPDATE storage.buckets
SET public = false
WHERE id = 'scheduled_reports';

-- Count text-only Leader @12 records that still need a canonical hierarchy path.
SELECT count(*) AS legacy_leader_at_12_without_leader_path
FROM public."People"
WHERE NULLIF(btrim("Leader @12"), '') IS NOT NULL
  AND COALESCE(cardinality("LeaderPath"), 0) = 0;
