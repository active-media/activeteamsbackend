-- Reporting performance indexes
-- Safe to run multiple times (IF NOT EXISTS / catalog guards).
-- Apply in Supabase SQL Editor (or psql against the project DB) during low traffic.
-- These support leader/downline reporting dashboard + report queries.

-- ---------------------------------------------------------------------------
-- event_sessions: dashboard/reporting reads by scoped event IDs + date range.
-- Query shape:
--   WHERE status='complete' AND session_date BETWEEN ... AND ... AND event_id IN (...)
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS event_sessions_event_date_status_idx
    ON public.event_sessions (event_id, session_date, status);

CREATE INDEX IF NOT EXISTS event_sessions_complete_event_date_idx
    ON public.event_sessions (event_id, session_date)
    WHERE status = 'complete';

CREATE INDEX IF NOT EXISTS event_sessions_date_status_idx
    ON public.event_sessions (session_date, status);

-- ---------------------------------------------------------------------------
-- events: org-scoped event loading and drilldown lookups.
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS events_event_id_idx
    ON public.events (event_id);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'events' AND column_name = 'Organization'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_event_id_idx ON public.events ("Organization", event_id)';
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'events' AND column_name = 'organization'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_lower_event_id_idx ON public.events (organization, event_id)';
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'events' AND column_name = 'org_id'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_id_event_id_idx ON public.events (org_id, event_id)';
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'events' AND column_name = 'event_type_name'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_type_idx ON public.events ("Organization", event_type_name)';
    END IF;
END $$;

-- ---------------------------------------------------------------------------
-- Tasks: twelve-tasks / reporting task counts.
-- Query shape:
--   WHERE "Organization" = ... AND followup_date BETWEEN ... AND ...
--   optional assigned_to_email IN (...)
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name = 'Tasks'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS tasks_org_followup_idx ON public."Tasks" ("Organization", followup_date)';
        EXECUTE 'CREATE INDEX IF NOT EXISTS tasks_org_assigned_followup_idx ON public."Tasks" ("Organization", assigned_to_email, followup_date)';
    END IF;
END $$;

-- ---------------------------------------------------------------------------
-- People: org-scoped hierarchy/person lookups.
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name = 'People'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS people_org_id_idx ON public."People" ("Organization", "_id")';
        EXECUTE 'CREATE INDEX IF NOT EXISTS people_org_email_idx ON public."People" ("Organization", "Email")';
    END IF;
END $$;

-- ---------------------------------------------------------------------------
-- Training/staff report support tables.
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS event_attendees_event_person_idx
    ON public.event_attendees (event_id, mongo_person_id);

CREATE INDEX IF NOT EXISTS event_session_attendees_session_checked_idx
    ON public.event_session_attendees (session_id, is_checked_in);

CREATE INDEX IF NOT EXISTS event_training_attendance_session_present_idx
    ON public.event_training_attendance (session_id, is_present);

CREATE INDEX IF NOT EXISTS twelve_tasks_tracked_people_org_active_idx
    ON public.twelve_tasks_tracked_people (org, active, leader12_id);
