--
-- Migration: allow one service target per SERVICE (friday + sunday) per week
--
-- The Staff & Intern screen has a Friday and a Sunday block per person, but
-- service_targets carried two constraints that ignored the service column:
--
--   service_targets_leader_week_org_key   UNIQUE (leader_name, week_identifier, organization)
--   service_targets_person_week_org_key   UNIQUE (person_id, week_identifier, organization)
--
-- so saving the second service failed with:
--     duplicate key value violates unique constraint
--     "service_targets_leader_week_org_key" / "service_targets_person_week_org_key"
--
-- Both are replaced by service-aware equivalents. Existing rows are untouched:
-- the legacy school-cell rows (empty person_id, service NULL) are excluded from
-- the person-based key with a partial index.
--
-- Run this in the Supabase SQL editor of the project the app uses:
-- https://eblmffiirmckawriqgbh.supabase.co  (SQL Editor -> New query -> Run)
--
-- If the editor reports an error the whole transaction is rolled back and the
-- old constraints stay in place — check the error banner before continuing.
--

-- 1. Remove the constraints that allow only ONE target per person per week.
ALTER TABLE public.service_targets
    DROP CONSTRAINT IF EXISTS service_targets_leader_week_org_key;

ALTER TABLE public.service_targets
    DROP CONSTRAINT IF EXISTS service_targets_person_week_org_key;

-- Some projects hold the same key as a standalone unique index instead of a
-- constraint — drop that too (a "does not exist" notice is harmless).
DROP INDEX IF EXISTS public.service_targets_leader_week_org_key;
DROP INDEX IF EXISTS public.service_targets_person_week_org_key;

ALTER TABLE public.service_targets
    DROP CONSTRAINT IF EXISTS service_targets_leader_week_org_service_key;

ALTER TABLE public.service_targets
    DROP CONSTRAINT IF EXISTS service_targets_person_week_org_service_key;

-- 2. One target per person per week per service (friday / sunday).
--    Partial index: the legacy rows with an empty person_id are not affected.
CREATE UNIQUE INDEX IF NOT EXISTS service_targets_person_week_org_service_key
    ON public.service_targets (person_id, week_identifier, organization, service)
    WHERE person_id IS NOT NULL AND person_id <> '';

-- 3. Same rule for rows keyed by leader_name (the API stores the person's name
--    in leader_name).
CREATE UNIQUE INDEX IF NOT EXISTS service_targets_leader_week_org_service_idx
    ON public.service_targets (leader_name, week_identifier, organization, service)
    WHERE leader_name IS NOT NULL AND leader_name <> '';

-- 4. Fast lookups by person + week + service.
CREATE INDEX IF NOT EXISTS idx_service_targets_person_service_week
    ON public.service_targets (person_id, week_identifier, service);

-- 5. Verification — the output must NOT contain
--    service_targets_leader_week_org_key or service_targets_person_week_org_key.
SELECT conname,
       pg_get_constraintdef(oid) AS definition
FROM pg_constraint
WHERE conrelid = 'public.service_targets'::regclass
ORDER BY conname;

SELECT indexname,
       indexdef
FROM pg_indexes
WHERE tablename = 'service_targets'
ORDER BY indexname;
