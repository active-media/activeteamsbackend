"""
supabase_helpers/report_schedule_runner.py

Synchronous entry point for an external daily cron. It processes active
report schedules whose next_run_at falls on today's date in Johannesburg,
then generates and emails each report before recording the outcome.
"""

import asyncio
import calendar as _calendar
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException,BackgroundTasks,Header,Body
import secrets

from supabase_helpers import report_schedules as report_schedules_helpers
from supabase_helpers.supabase_connection import supabase_admin as supabase
logger = logging.getLogger("report_schedule_runner")

router = APIRouter()

SAST = ZoneInfo("Africa/Johannesburg")
UTC = ZoneInfo("UTC")

WEEKDAY_INDEX = {
    "monday": 0, "tuesday": 1, "wednesday": 2, "thursday": 3,
    "friday": 4, "saturday": 5, "sunday": 6,
}

VALID_REPORT_TYPES = {
    "overall_church_performance",
    "cells_report",
    "life_class_report",
    "school_of_leaders_report",
    "plan_40_report",
    "school_cell_report",
    "service_target_report",
    "twelve_tasks_report",
    "staff_interns_youth_report",
}
VALID_FREQUENCIES = {"daily", "weekly", "monthly"}
VALID_FORMATS = {"pdf", "csv", "xlsx"}


def compute_next_run(schedule: dict, after_utc: datetime) -> str:
    """
    Compute the next run_at timestamp in UTC ISO format based on schedule
    frequency and time_of_day. after_utc is the just-completed run time in UTC.
    """
    freq = schedule.get("frequency", "daily")
    time_str = schedule.get("time_of_day", "00:00")  # 'HH:MM' or 'HH:MM:SS'

    # Parse time_of_day: support both 'HH:MM' and 'HH:MM:SS'
    parts = time_str.split(":")
    try:
        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
    except (ValueError, AttributeError):
        hour, minute = 0, 0

    # Convert after_utc to SAST for day-of-week/day-of-month math
    after_saft = after_utc.astimezone(SAST)

    if freq == "daily":
        next_saft = after_saft.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=1)
        return next_saft.astimezone(UTC).isoformat()

    if freq == "weekly":
        dow_map = {
            "monday": 0, "tuesday": 1, "wednesday": 2,
            "thursday": 3, "friday": 4, "saturday": 5, "sunday": 6,
        }
        target_dow = dow_map.get(schedule.get("weekday", "monday"))
        if target_dow is None:
            next_saft = after_saft.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=1)
        else:
            current_dow = after_saft.weekday()
            ahead = (target_dow - current_dow) % 7
            if ahead == 0:
                ahead = 7  # next week if same day
            next_saft = after_saft + timedelta(days=ahead)
            next_saft = next_saft.replace(hour=hour, minute=minute, second=0, microsecond=0)
        return next_saft.astimezone(UTC).isoformat()

    if freq == "monthly":
        day_of_month = schedule.get("day_of_month", 1)
        capped_dom = min(day_of_month, 28)
        year = after_saft.year
        month = after_saft.month + 1
        if month > 12:
            month = 1
            year += 1
        max_day = _calendar.monthrange(year, month)[1]
        real_dom = min(capped_dom, max_day)
        try:
            next_date = after_saft.replace(year=year, month=month, day=real_dom, hour=hour, minute=minute, second=0, microsecond=0)
        except ValueError:
            next_date = datetime(year, month, 1, hour, minute, 0, tzinfo=SAST)
        return next_date.astimezone(UTC).isoformat()

    # Default fallback to daily
    next_saft = after_saft.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=1)
    return next_saft.astimezone(UTC).isoformat()


def _is_due(schedule: dict, now_utc: datetime) -> bool:
    """
    Check if a schedule is due by comparing next_run_at <= now.
    Falls back to time-of-day check if next_run_at is null.
    """
    active = schedule.get("active", False)
    next_run = schedule.get("next_run_at")
    if not active:
        return False
    if not next_run:
        return _is_due_timeofday(schedule, now_utc)
    try:
        run_at = datetime.fromisoformat(next_run.replace("Z", "+00:00"))
        if run_at.tzinfo is None:
            run_at = run_at.replace(tzinfo=timezone.utc)
        return now_utc >= run_at
    except (AttributeError, ValueError, TypeError):
        return False


def _is_due_timeofday(schedule: dict, now: datetime) -> bool:
    """
    Fallback: check if current UTC time matches the schedule's time_of_day.
    Handles both 'HH:MM' and 'HH:MM:SS'. All schedule times are stored and
    compared in UTC.
    """
    time_of_day = schedule.get("time_of_day", "")  # 'HH:MM:SS' from Postgres TIME
    try:
        parts = time_of_day.split(":")
        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
    except (ValueError, AttributeError):
        logger.warning("Schedule %s has unparseable time_of_day: %r", schedule.get("id"), time_of_day)
        return False

    if now.hour != hour or now.minute != minute:
        return False

    frequency = schedule.get("frequency")
    if frequency == "daily":
        return True
    if frequency == "weekly":
        return now.weekday() == WEEKDAY_INDEX.get(schedule.get("weekday"), -1)
    if frequency == "monthly":
        return now.day == schedule.get("day_of_month")
    return False


def _generate_report(schedule: dict) -> bytes:
    """
    Generate the report for schedule["report_type"] in schedule["format"].
    Reuses existing generators in reporting_core.

    Returns bytes of the report file.
    Raises ValueError on unsupported report_type or format.
    Unsupported report_type or format = error status with a clear message,
    not an exception (caller should catch ValueError and record as error).
    """
    from reporting_core.router import (
        CATALOG_BY_TYPE,
        LEGACY_SCHEDULE_TYPES,
        _csv_content,
        _report_envelope,
        _xlsx_for_report,
    )
    from reporting_core.periods import resolve_period
    from reporting_core.scope import ReportScope, load_people_for_organization, visible_person_ids

    report_type = schedule.get("report_type", "")
    fmt = schedule.get("format", "pdf")

    # Map legacy schedule type to canonical report type
    canonical = LEGACY_SCHEDULE_TYPES.get(report_type, report_type)

    if canonical not in CATALOG_BY_TYPE:
        raise ValueError(f"Unsupported report_type: '{report_type}'")

    if fmt not in {"pdf", "csv", "xlsx"}:
        raise ValueError(f"Unsupported format: '{fmt}'")

    if not CATALOG_BY_TYPE[canonical].implemented:
        raise ValueError(f"Report '{canonical}' is not implemented.")

    org = str(schedule.get("Organization") or "").strip()
    owner_id = str(schedule.get("scope_owner_person_id") or "").strip()
    if not org:
        raise ValueError("Scheduled reports require an organization")

    # Determine period token based on frequency (the period that just ended)
    if schedule.get("frequency") == "daily":
        period_token = "previous7"
    elif schedule.get("frequency") == "weekly":
        period_token = "previousWeek"
    elif schedule.get("frequency") == "monthly":
        period_token = "previousMonth"
    else:
        period_token = "thisMonth"

    # Resolve period (this gives us start/end dates for the period that just ended)
    resolved = resolve_period(period_token, None, None)

    start, end = resolved.start.isoformat(), resolved.end.isoformat()
    org_filter = {"Organization": org}
    if owner_id:
        people = load_people_for_organization(org_filter)
        visible_ids = visible_person_ids(owner_id, people)
        if not visible_ids:
            raise ValueError(
                f"Schedule scope owner {owner_id!r} is not a person in organization {org!r}"
            )
        scope = ReportScope(org_filter, False, "leader", owner_id, visible_ids, owner_id)
    else:
        # No owner: run the report for the whole organization.
        visible_ids = None
        scope = ReportScope(org_filter, True, "admin", "", None, None)

    async def generate() -> bytes:
        envelope = await _report_envelope(canonical, scope, resolved, None)
        if fmt == "csv":
            return _csv_content(envelope).encode("utf-8")
        if fmt == "xlsx":
            if canonical in {"life_class", "school_of_leaders", "plan_40"}:
                from report_exports.training_exports import build_training_xlsx

                return await asyncio.to_thread(
                    build_training_xlsx, canonical, org_filter, start, end, visible_ids
                )
            if canonical == "staff_interns_youth":
                from report_exports import build_report
                from report_exports.staff_data import fetch_staff_report

                data = await asyncio.to_thread(
                    fetch_staff_report, org_filter, start, end, visible_ids
                )
                return await asyncio.to_thread(build_report, canonical, data)
            return await _xlsx_for_report(canonical, scope, resolved, None, envelope)
        if fmt == "pdf":
            from reporting_core.pdf_export import build_report_pdf

            return await asyncio.to_thread(build_report_pdf, envelope)
        raise ValueError(f"Unsupported format: '{fmt}'")

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(generate())
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(asyncio.run, generate()).result()


def _schedule_run_date(schedule: dict):
    """Return the scheduled date in Johannesburg, or None if it is invalid."""
    next_run = schedule.get("next_run_at")
    if not next_run:
        logger.warning("Schedule %s has no next_run_at; skipping", schedule.get("id"))
        return None

    try:
        run_at = datetime.fromisoformat(next_run.replace("Z", "+00:00"))
    except (AttributeError, TypeError, ValueError):
        logger.warning(
            "Schedule %s has invalid next_run_at: %r",
            schedule.get("id"),
            next_run,
        )
        return None

    if run_at.tzinfo is None:
        run_at = run_at.replace(tzinfo=timezone.utc)
    return run_at.astimezone(SAST).date(), run_at

@router.get("/run_due_schedules")
def trigger_job(background_tasks: BackgroundTasks, body: dict = Body(...)):
    expected = os.environ["CRON_SECRET"]
    x_cron_secret = body.get("cron_secret")
    if not x_cron_secret or not secrets.compare_digest(x_cron_secret, expected):
        raise HTTPException(status_code=401, detail="Unauthorized")
    background_tasks.add_task(run_due_schedules)
    return {"status": "started"}


def run_due_schedules() -> dict:
    """Run active schedules due today in Johannesburg; intended for daily cron."""
    now_utc = datetime.now(timezone.utc)
    today = now_utc.astimezone(SAST).date()
    try:
        schedules = report_schedules_helpers.list_all_active_schedules()
        print(f"Fetched {len(schedules)} active report schedules")
    except Exception:
        logger.exception("Failed to fetch active report schedules")
        raise

    summary = {"date": today.isoformat(), "processed": 0, "succeeded": 0, "failed": 0, "skipped": 0}
    for schedule in schedules:
        scheduled = _schedule_run_date(schedule)
        if scheduled is None:
            summary["skipped"] += 1
            continue
       
        scheduled_date, scheduled_at = scheduled
        if scheduled_date > today:
            summary["skipped"] += 1
            logger.info(
                "Schedule %s is not due until %s; skipping",
                schedule.get("id"),
                scheduled_date,
            )
            continue

        new_next = report_schedules_helpers.compute_next_run(schedule, scheduled_at)
        updated = (
            supabase.table("report_schedules")
            .update({"next_run_at": new_next})
            .eq("id", schedule["id"])
            .eq("active", True)
            .eq("next_run_at", schedule["next_run_at"])
            .execute()
        )

        if not updated.data:
            summary["skipped"] += 1
            logger.info("Schedule %s was claimed elsewhere; skipping", schedule.get("id"))
            continue
        print("4")
        summary["processed"] += 1
        status, error = "success", None
        try:
            from supabase_helpers.scheduled_report_delivery import deliver_scheduled_report

            deliver_scheduled_report({**schedule, "next_run_at": new_next})
        except Exception as e:
            logger.exception("Failed to process report schedule %s", schedule.get("id"))
            status, error = "error", str(e)

        try:
            report_schedules_helpers.mark_schedule_run(
                schedule["id"], status=status, error=error, next_run_at=new_next,
            )
        except Exception:
            summary["failed"] += 1
            logger.exception("Failed to record outcome for report schedule %s", schedule.get("id"))
            continue

        summary["succeeded" if status == "success" else "failed"] += 1

    logger.info("Daily report schedule run complete: %s", summary)
    return summary


if __name__ == "__main__":
    result = run_due_schedules()
    if result["failed"]:
        raise SystemExit(1)