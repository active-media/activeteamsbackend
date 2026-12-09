"""
supabase_helpers/report_schedules.py

CRUD helpers for the report_schedules table (Scheduled Reports feature).

Follows the project convention: plain synchronous functions here, called
from FastAPI routes via asyncio.to_thread(). No SDK filtering on joined
tables is used (there are none for this table), so this module doesn't
need the post-fetch-filter workaround described in technical-notes.
"""

from datetime import datetime, timezone, timedelta
from typing import Optional

from zoneinfo import ZoneInfo

from supabase_helpers.supabase_connection import supabase_admin as supabase

TABLE = "report_schedules"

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
VALID_WEEKDAYS = {"monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"}
VALID_FORMATS = {"pdf", "csv", "xlsx"}

SAST = ZoneInfo("Africa/Johannesburg")
UTC = ZoneInfo("UTC")


class ReportScheduleValidationError(ValueError):
    """Raised when incoming schedule data fails validation."""
    pass


def _validate_schedule_payload(payload: dict, partial: bool = False) -> None:
    """
    Validate a create/update payload. When partial=True (used for PATCH-style
    updates like toggling `active`), only validate the fields present.
    """
    def field_present(key):
        return key in payload and payload[key] is not None

    if (not partial or field_present("report_type")) and payload.get("report_type") not in VALID_REPORT_TYPES:
        raise ReportScheduleValidationError(f"Invalid report_type: {payload.get('report_type')}")

    if not partial or field_present("frequency"):
        frequency = payload.get("frequency")
        if frequency not in VALID_FREQUENCIES:
            raise ReportScheduleValidationError(f"Invalid frequency: {frequency}")

        if frequency == "weekly" and payload.get("weekday") not in VALID_WEEKDAYS:
            raise ReportScheduleValidationError("weekday is required and must be valid when frequency is 'weekly'")

        if frequency == "monthly":
            day = payload.get("day_of_month")
            if not isinstance(day, int) or not (1 <= day <= 28):
                raise ReportScheduleValidationError("day_of_month must be an integer between 1 and 28 when frequency is 'monthly'")

    if (not partial or field_present("format")) and payload.get("format") not in VALID_FORMATS:
        raise ReportScheduleValidationError(f"Invalid format: {payload.get('format')}")

    if not partial or field_present("recipients"):
        recipients = payload.get("recipients")
        if not recipients or not isinstance(recipients, list):
            raise ReportScheduleValidationError("recipients must be a non-empty list of email addresses")

    if not partial or field_present("scope_owner_person_id"):
        owner_id = payload.get("scope_owner_person_id")
        if not isinstance(owner_id, str) or not owner_id.strip():
            raise ReportScheduleValidationError("scope_owner_person_id is required")


def compute_next_run(schedule: dict, after_utc: datetime) -> str:
    """
    Compute the next run_at timestamp in UTC ISO format based on schedule
    frequency and time_of_day. after_utc is the just-completed run time in UTC.
    """
    freq = schedule.get("frequency", "daily")
    time_str = schedule.get("time_of_day", "00:00")  # 'HH:MM' or 'HH:MM:SS'
    org = schedule.get("Organization", "")

    # Parse time_of_day: support both 'HH:MM' and 'HH:MM:SS'
    parts = time_str.split(":")
    try:
        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
    except (ValueError, AttributeError):
        hour, minute = 0, 0

    # Convert after_utc to SAST for day-of-week/day-of-month math
    after_sast = after_utc.astimezone(SAST)

    if freq == "daily":
        # Next run: same time tomorrow in SAST, convert back to UTC
        next_sast = after_sast.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=1)
        return next_sast.astimezone(UTC).isoformat()

    if freq == "weekly":
        # Find next matching weekday after today
        dow_map = {
            "monday": 0, "tuesday": 1, "wednesday": 2,
            "thursday": 3, "friday": 4, "saturday": 5, "sunday": 6,
        }
        target_dow = dow_map.get(schedule.get("weekday", "monday"))
        if target_dow is None:
            next_sast = after_sast.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=1)
        else:
            current_dow = after_sast.weekday()
            # Days ahead to reach target, at least 1
            ahead = (target_dow - current_dow) % 7
            if ahead == 0:
                ahead = 7  # next week if same day
            next_sast = after_sast + timedelta(days=ahead)
            next_sast = next_sast.replace(hour=hour, minute=minute, second=0, microsecond=0)
        return next_sast.astimezone(UTC).isoformat()

    if freq == "monthly":
        day_of_month = schedule.get("day_of_month", 1)
        # Cap at 28 to avoid month-end issues
        capped_dom = min(day_of_month, 28)
        # Move to next month, set day
        year = after_sast.year
        month = after_sast.month + 1
        if month > 12:
            month = 1
            year += 1
        # Clamp day if the next month is shorter
        import calendar
        max_day = calendar.monthrange(year, month)[1]
        real_dom = min(capped_dom, max_day)
        try:
            next_date = after_sast.replace(year=year, month=month, day=real_dom, hour=hour, minute=minute, second=0, microsecond=0)
        except ValueError:
            # Fallback: first day of next month
            next_date = datetime(year, month, 1, hour, minute, 0, tzinfo=SAST)
        return next_date.astimezone(UTC).isoformat()

    # Default daily
    next_sast = after_sast.replace(hour=hour, minute=minute, second=0, microsecond=0) + timedelta(days=1)
    return next_sast.astimezone(UTC).isoformat()


def list_report_schedules(organization: str) -> list[dict]:
    """Return all schedules for an organization, newest first."""
    res = (
        supabase.table(TABLE)
        .select("*")
        .eq("Organization", organization)
        .order("created_at", desc=True)
        .execute()
    )
    return res.data or []


def get_report_schedule(schedule_id: str, organization: str) -> Optional[dict]:
    res = (
        supabase.table(TABLE)
        .select("*")
        .eq("id", schedule_id)
        .eq("Organization", organization)
        .limit(1)
        .execute()
    )
    rows = res.data or []
    return rows[0] if rows else None


def create_report_schedule(payload: dict, organization: str, created_by: str) -> dict:
    _validate_schedule_payload(payload, partial=False)

    row = {
        "Organization": organization,
        "report_type": payload["report_type"],
        "frequency": payload["frequency"],
        "weekday": payload.get("weekday") if payload["frequency"] == "weekly" else None,
        "day_of_month": payload.get("day_of_month") if payload["frequency"] == "monthly" else None,
        "time_of_day": payload["time"],  # 'HH:MM'
        "format": payload["format"],
        "recipients": payload["recipients"],
        "scope_owner_person_id": payload["scope_owner_person_id"].strip(),
        "active": True,
        "created_by": created_by,
        "last_run_at": None,
        "next_run_at": compute_next_run(payload, datetime.now(timezone.utc)),
        
    }

    res = supabase.table(TABLE).insert(row).execute()
    return res.data[0]


def update_report_schedule(schedule_id: str, payload: dict, organization: str) -> Optional[dict]:
    """
    Partial update — used both for full edits from the modal and for the
    active/pause toggle (which only sends {"active": bool}).
    """
    existing = get_report_schedule(schedule_id, organization)
    if not existing:
        return None

    _validate_schedule_payload(payload, partial=True)

    update_fields = {}
    for key in (
        "report_type", "frequency", "weekday", "day_of_month", "format",
        "recipients", "scope_owner_person_id", "active",
    ):
        if key in payload and payload[key] is not None:
            update_fields[key] = payload[key]
    if "scope_owner_person_id" in update_fields:
        update_fields["scope_owner_person_id"] = update_fields["scope_owner_person_id"].strip()
    if "time" in payload and payload["time"] is not None:
        update_fields["time_of_day"] = payload["time"]

    # Clear the field that no longer applies when frequency changes.
    frequency = update_fields.get("frequency", existing["frequency"])
    if frequency == "weekly":
        update_fields["day_of_month"] = None
    elif frequency == "monthly":
        update_fields["weekday"] = None

    if not update_fields:
        return existing

    res = (
        supabase.table(TABLE)
        .update(update_fields)
        .eq("id", schedule_id)
        .eq("Organization", organization)
        .execute()
    )
    rows = res.data or []
    return rows[0] if rows else None


def delete_report_schedule(schedule_id: str, organization: str) -> bool:
    res = (
        supabase.table(TABLE)
        .delete()
        .eq("id", schedule_id)
        .eq("Organization", organization)
        .execute()
    )
    return bool(res.data)


def mark_schedule_run(schedule_id: str, status: str, error: Optional[str] = None, next_run_at: Optional[str] = None) -> None:
    """Called by the runner after each attempted send."""
    update_fields = {
        "last_run_at": datetime.now(timezone.utc).isoformat(),
        "last_run_status": status,
        "last_run_error": error,
    }
    if next_run_at is not None:
        update_fields["next_run_at"] = next_run_at
    supabase.table(TABLE).update(update_fields).eq("id", schedule_id).execute()


def list_all_active_schedules() -> list[dict]:
    """Used by the runner — not org-scoped, pulls every active schedule across orgs."""
    res = supabase.table(TABLE).select("*").eq("active", True).execute()
    return res.data or []