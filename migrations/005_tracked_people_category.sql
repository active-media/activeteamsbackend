-- Foundation for Staff / Interns / Youth reports.
-- The staff_interns_youth report reuses the Twelve Tasks roster
-- (twelve_tasks_tracked_people) and groups tracked people by a category
-- ("staff" / "intern" / "youth"). Add the column so those reports can be
-- filtered by category. Idempotent.

ALTER TABLE twelve_tasks_tracked_people
    ADD COLUMN IF NOT EXISTS category TEXT;

CREATE INDEX IF NOT EXISTS idx_tracked_people_category
    ON twelve_tasks_tracked_people (category);

-- Optional: normalize any legacy org values that were stored as an org_id
-- instead of the organization name, so reports that filter by name match.
-- (Active Church org_id 69c63afc4c3e2fdfc5a4840d -> "Active Church")
UPDATE twelve_tasks_tracked_people
    SET org = 'Active Church'
    WHERE org = '69c63afc4c3e2fdfc5a4840d';
