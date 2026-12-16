-- Reporting performance indexes (Supabase SQL Editor safe/guarded)
-- Safe to run multiple times. Skips missing tables/columns.
-- These support leader/downline reporting dashboard + report queries.

DO $$
BEGIN
  -- event_sessions
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='event_sessions' AND column_name='event_id')
     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='event_sessions' AND column_name='session_date') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS event_sessions_event_date_status_idx ON public.event_sessions (event_id, session_date, status)';
    EXECUTE 'CREATE INDEX IF NOT EXISTS event_sessions_complete_event_date_idx ON public.event_sessions (event_id, session_date) WHERE status = ''complete''';
    EXECUTE 'CREATE INDEX IF NOT EXISTS event_sessions_date_status_idx ON public.event_sessions (session_date, status)';
  END IF;

  -- events
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='event_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS events_event_id_idx ON public.events (event_id)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='Organization')
     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='event_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_event_id_idx ON public.events ("Organization", event_id)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='organization')
     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='event_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_lower_event_id_idx ON public.events (organization, event_id)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='org_id')
     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='event_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_id_event_id_idx ON public.events (org_id, event_id)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='Organization')
     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='events' AND column_name='event_type_name') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS events_org_type_idx ON public.events ("Organization", event_type_name)';
  END IF;

  -- Tasks
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name='Tasks') THEN
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='Tasks' AND column_name='Organization')
       AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='Tasks' AND column_name='followup_date') THEN
      EXECUTE 'CREATE INDEX IF NOT EXISTS tasks_org_followup_idx ON public."Tasks" ("Organization", followup_date)';
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='Tasks' AND column_name='Organization')
       AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='Tasks' AND column_name='assigned_to_email')
       AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='Tasks' AND column_name='followup_date') THEN
      EXECUTE 'CREATE INDEX IF NOT EXISTS tasks_org_assigned_followup_idx ON public."Tasks" ("Organization", assigned_to_email, followup_date)';
    END IF;
  END IF;

  -- People
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name='People') THEN
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='People' AND column_name='Organization')
       AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='People' AND column_name='_id') THEN
      EXECUTE 'CREATE INDEX IF NOT EXISTS people_org_id_idx ON public."People" ("Organization", "_id")';
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='People' AND column_name='Organization')
       AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='People' AND column_name='Email') THEN
      EXECUTE 'CREATE INDEX IF NOT EXISTS people_org_email_idx ON public."People" ("Organization", "Email")';
    END IF;
  END IF;

  -- Supporting tables
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='event_attendees' AND column_name='event_id')
     AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='event_attendees' AND column_name='mongo_person_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS event_attendees_event_person_idx ON public.event_attendees (event_id, mongo_person_id)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='event_session_attendees' AND column_name='session_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS event_session_attendees_session_checked_idx ON public.event_session_attendees (session_id, is_checked_in)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='event_training_attendance' AND column_name='session_id') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS event_training_attendance_session_present_idx ON public.event_training_attendance (session_id, is_present)';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='twelve_tasks_tracked_people' AND column_name='org') THEN
    EXECUTE 'CREATE INDEX IF NOT EXISTS twelve_tasks_tracked_people_org_active_idx ON public.twelve_tasks_tracked_people (org, active, leader12_id)';
  END IF;
END $$;
