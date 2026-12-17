from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Optional

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

from reporting_core.scope import filter_rows_to_visible_people, load_people_for_organization
from supabase_helpers.supabase_connection import supabase_admin as supabase
from supabase_helpers.weekly_buckets import build_week_buckets

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Task member IDs match the person IDs used by Admin target rows.
# ---------------------------------------------------------------------------
def _parse_task_timestamp(value) -> Optional[datetime]:
    if not value:
        return None
    try:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Indicator colors — must match the legend in the exported report.
# These fills are applied to the "Last week" and "Actual this week"
# columns when comparing each row's completed count against that row's target.
# ---------------------------------------------------------------------------
FILL_ON_TARGET = PatternFill("solid", fgColor="FFC000")     # orange — count meets target exactly
FILL_LESS_THAN_TARGET = PatternFill("solid", fgColor="FF0000")  # red — count below target
FILL_MORE_THAN_TARGET = PatternFill("solid", fgColor="00B050")  # green — count above target

HEADER_FONT = Font(bold=True)


def _period_range(period: str) -> tuple[datetime, datetime]:
    """Return (start, end) UTC-aware datetimes for the requested period.

    Supported periods:
      - today/daily:       midnight today → 23:59:59.999999 today
      - thisWeek/weekly:   Monday 00:00 → Sunday 23:59:59.999999 (current week)
      - thisMonth/monthly: 1st of current month → last day of current month
      - previousWeek:      Monday 00:0 → Sunday 23:59:59.999999 (prior week)
      - previousMonth:     1st of prior month → last day of prior month
    Raises ValueError for unknown period strings.
    """
    now = datetime.now(timezone.utc)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)

    if period in ("today", "daily"):
        return today, today.replace(hour=23, minute=59, second=59, microsecond=999_999)

    if period in ("thisWeek", "weekly"):
        start = today - timedelta(days=today.weekday())  # Monday
        return start, start + timedelta(days=6, hours=23, minutes=59, seconds=59)

    if period in ("thisMonth", "monthly"):
        start = today.replace(day=1)
        if today.month == 12:
            end = datetime(today.year + 1, 1, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
        else:
            end = datetime(today.year, today.month + 1, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
        return start, end

    if period == "previousWeek":
        last = today - timedelta(weeks=1)
        start = last - timedelta(days=last.weekday())
        return start, start + timedelta(days=6, hours=23, minutes=59, seconds=59)

    if period == "previousMonth":
        year, month = today.year, today.month - 1
        if month == 0:
            year, month = year - 1, 12
        start = datetime(year, month, 1, tzinfo=timezone.utc)
        if month == 12:
            end = datetime(year + 1, 1, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
        else:
            end = datetime(year, month + 1, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
        return start, end

    raise ValueError(f"Unknown period: {period!r}")


def _iso(dt: datetime) -> str:
    """Return an ISO-8601 string with timezone offset (Supabase-compatible).

    Supabase expects ISO-8601 formatted timestamps with UTC offset
    for filtering queries (gte/lte on completedAt).
    """
    return dt.isoformat()


# ---------------------------------------------------------------------------
# Roster (Column A) — persisted, admin-managed list of tracked people.
# Independent of live LeaderPath/hierarchy so it only changes when an admin
# explicitly adds/removes someone. Removing someone stops future tracking
# but never deletes their historical rows (soft delete via `active`).
# ---------------------------------------------------------------------------

def _resolve_org_ids(org_value: str) -> set[str]:
    """Return every org_id that maps to the given organization name.

    Tracked people have historically been stored using either the org name
    ("Active Church") or the org_id ("69c63afc..."). Reports filter by name,
    so we resolve the id(s) too and match both — otherwise the roster looks
    empty. Uses the Users table as the name<->id mapping source.
    """
    if not org_value:
        return set()
    ids = {str(org_value)}
    try:
        users = (
            supabase.table("Users")
            .select("org_id")
            .ilike("Organization", org_value)
            .limit(50)
            .execute()
            .data
            or []
        )
        for u in users:
            oid = str(u.get("org_id") or "").strip()
            if oid:
                ids.add(oid)
    except Exception:
        logger.debug("Could not resolve org_id for %s", org_value, exc_info=True)
    return ids


def sb_get_tracked_people(
    leader12_id: Optional[str] = None,
    org_filter: Optional[dict] = None,
    visible_leader_ids: Optional[set[str]] = None,
) -> list[dict]:
    """Return the persisted, admin-curated roster for the Twelve Tasks report.

    Only rows with active=True are returned — this is what should populate
    Column A. Historical report rows for removed people are preserved
    elsewhere (task history), just not re-included in future roster pulls.
    """
    query = (
        supabase.table("twelve_tasks_tracked_people")
        .select("person_id, leader12_id, org, display_name, added_at")
        .eq("active", True)
    )
    if leader12_id:
        query = query.eq("leader12_id", leader12_id)

    rows = query.execute().data or []

    # Supabase SDK rule: never filter on joined-table columns with .eq()/.ilike();
    # fetch and filter Organization in Python instead.
    # Join with People table to get gender
    if org_filter:
        org_value = org_filter.get("Organization") or org_filter.get("organization")
        if org_value:
            accepted = _resolve_org_ids(org_value)
            rows = [r for r in rows if str(r.get("org") or "") in accepted]
    if visible_leader_ids is not None:
        people = load_people_for_organization(org_filter)
    else:
        person_ids = list(dict.fromkeys(str(row.get("person_id") or "") for row in rows if row.get("person_id")))
        people = (
            supabase.table("People")
            .select("_id, person_id, Gender, Organization")
            .in_("_id", person_ids)
            .execute()
            .data or []
        ) if person_ids else []
        missing_ids = [
            person_id for person_id in person_ids
            if not any(
                str(person.get("_id") or "") == person_id
                or str(person.get("person_id") or "") == person_id
                for person in people
            )
        ]
        if missing_ids:
            people.extend(
                supabase.table("People")
                .select("_id, person_id, Gender, Organization")
                .in_("person_id", missing_ids)
                .execute()
                .data or []
            )
    people_by_id = {}
    for person in people:
        gender = person.get("Gender") or ""
        if person.get("_id"):
            people_by_id[str(person["_id"])] = gender
        if person.get("person_id"):
            people_by_id[str(person["person_id"])] = gender
    for row in rows:
        row["gender"] = people_by_id.get(str(row.get("person_id") or ""), "")
    if visible_leader_ids is not None:
        rows = filter_rows_to_visible_people(
            rows,
            {str(person_id) for person_id in visible_leader_ids},
            people,
            person_id_keys=("person_id",),
            identity_keys=(),
        )

    return rows


def sb_add_tracked_person(
    person_id: str,
    leader12_id: str,
    display_name: str,
    org: str,
    category: Optional[str] = None,
) -> dict:
    """Admin action: add a person to the tracked roster.

    Starts at 0/0 — caller does not need to seed history rows.
    If the person was previously removed (active=False), this re-activates
    them (sets active=True) rather than inserting a duplicate row.

    ``category`` is optional and is used by the Staff / Interns / Youth
    report to group tracked people (e.g. "staff", "intern", "youth"). It is
    only written when the twelve_tasks_tracked_people.category column exists,
    so this stays safe before/after that migration is applied.
    """
    category = (category or "").strip().lower() or None

    existing = (
        supabase.table("twelve_tasks_tracked_people")
        .select("person_id")
        .eq("person_id", person_id)
        .eq("leader12_id", leader12_id)
        .execute()
        .data
    )

    def _payload(with_category: bool) -> dict:
        data = {
            "person_id": person_id,
            "leader12_id": leader12_id,
            "display_name": display_name,
            "org": org,
            "active": True,
        }
        if with_category and category:
            data["category"] = category
        return data

    if existing:
        # Re-activating someone previously removed — never insert a duplicate row.
        try:
            return (
                supabase.table("twelve_tasks_tracked_people")
                .update({**_payload(True), "added_at": _iso(datetime.now(timezone.utc))})
                .eq("person_id", person_id)
                .eq("leader12_id", leader12_id)
                .execute()
                .data
            )
        except Exception:
            return (
                supabase.table("twelve_tasks_tracked_people")
                .update({k: v for k, v in _payload(False).items()})
                .eq("person_id", person_id)
                .eq("leader12_id", leader12_id)
                .execute()
                .data
            )

    try:
        return (
            supabase.table("twelve_tasks_tracked_people")
            .insert({**_payload(True), "added_at": _iso(datetime.now(timezone.utc))})
            .execute()
            .data
        )
    except Exception:
        # category column not present yet — insert without it.
        return (
            supabase.table("twelve_tasks_tracked_people")
            .insert({**_payload(False), "added_at": _iso(datetime.now(timezone.utc))})
            .execute()
            .data
        )


def sb_remove_tracked_person(person_id: str, leader12_id: str) -> dict:
    """Admin action: soft-remove a person from the tracked roster.

    Only stops future tracking — their completed/task history remains
    intact in past report snapshots/exports. The row stays in the
    table with active=False, so historical data is never deleted.
    """
    return (
        supabase.table("twelve_tasks_tracked_people")
        .update({"active": False})
        .eq("person_id", person_id)
        .eq("leader12_id", leader12_id)
        .execute()
        .data
    )


# ---------------------------------------------------------------------------
# Targets (Column C) — per-person, admin/leader-editable, persists until
# explicitly changed. Independent of any other report's target field.
# ---------------------------------------------------------------------------

def sb_get_admin_task_targets(
    org_filter: Optional[dict],
    week_identifiers: list[str],
) -> list[dict]:
    """Return the Admin-defined Twelve Tasks targets for the selected org/weeks."""
    org = (org_filter or {}).get("Organization") or (org_filter or {}).get("organization")
    if not org or not week_identifiers:
        return []
    result = (
        supabase.table("twelve_tasks_targets")
        .select("person_id, target, week_identifier, organization, is_default")
        .eq("organization", org)
        .in_("week_identifier", week_identifiers)
        .execute()
    )
    return [
        row for row in (result.data or [])
        if row.get("person_id") or row.get("is_default")
    ]


def _fetch_target_people(person_ids: list[str]) -> dict[str, dict]:
    if not person_ids:
        return {}
    user_rows = (
        supabase.table("Users")
        .select("_id, name, surname, gender, email")
        .in_("_id", person_ids)
        .execute()
        .data
        or []
    )
    people = {
        str(row["_id"]): {
            "Name": row.get("name"),
            "Surname": row.get("surname"),
            "Gender": row.get("gender"),
            "Email": row.get("email"),
        }
        for row in user_rows
        if row.get("_id") is not None
    }

    missing_ids = [person_id for person_id in person_ids if person_id not in people]
    if missing_ids:
        legacy_rows = (
            supabase.table("People")
            .select("_id, Name, Surname, Gender, Email")
            .in_("_id", missing_ids)
            .execute()
            .data
            or []
        )
        people.update(
            {
                str(row["_id"]): row
                for row in legacy_rows
                if row.get("_id") is not None
            }
        )
    still_missing = [person_id for person_id in person_ids if person_id not in people]
    if still_missing:
        alias_rows = (
            supabase.table("People")
            .select("_id, person_id, Name, Surname, Gender, Email")
            .in_("person_id", still_missing)
            .execute()
            .data
            or []
        )
        people.update(
            {
                str(row["person_id"]): row
                for row in alias_rows
                if row.get("person_id") is not None
            }
        )
    return people


def sb_set_target(person_id: str, target: int, updated_by: Optional[str] = None) -> dict:
    """Admin/leader action: set or change a person's target. Persists as-is
    until this is called again — never reset automatically."""
    payload = {
        "person_id": person_id,
        "target": target,
        "updated_at": _iso(datetime.now(timezone.utc)),
    }
    if updated_by:
        payload["updated_by"] = updated_by

    existing = (
        supabase.table("twelve_tasks_targets").select("person_id").eq("person_id", person_id).execute().data
    )
    if existing:
        return (
            supabase.table("twelve_tasks_targets")
            .update(payload)
            .eq("person_id", person_id)
            .execute()
            .data
        )
    return supabase.table("twelve_tasks_targets").insert(payload).execute().data


# ---------------------------------------------------------------------------
# Task counting follows GET /tasks: assigned_to_email identifies the owner
# and followup_date determines the reporting period, regardless of status.
# ---------------------------------------------------------------------------

def _count_tasks_by_person(
    tasks: list[dict],
    start: datetime,
    end: datetime,
    email_to_person_id: Optional[dict[str, str]] = None,
) -> dict[str, int]:
    """Count tasks using the same assigned_to_email ownership as GET /tasks."""
    counts: dict[str, int] = defaultdict(int)
    email_to_person_id = email_to_person_id or {}

    for task in tasks:
        followup_date = _parse_task_timestamp(task.get("followup_date"))
        if followup_date is None:
            continue
        if not (start <= followup_date <= end):
            continue

        assigned_email = str(task.get("assigned_to_email") or "").strip().lower()
        person_id = email_to_person_id.get(assigned_email)
        if person_id:
            counts[person_id] += 1

    return dict(counts)


def sb_get_twelve_tasks_actuals_for_week(
    week_identifier: str,
    org_filter: Optional[dict] = None,
    person_ids: Optional[list[str]] = None,
) -> dict[str, int]:
    """Return weekly task counts keyed by target person ID."""
    year_text, week_text = week_identifier.split("-W", 1)
    week_start_date = datetime.fromisocalendar(int(year_text), int(week_text), 1).date()
    start = datetime.combine(week_start_date, datetime.min.time(), tzinfo=timezone.utc)
    end = start + timedelta(days=7) - timedelta(microseconds=1)
    people = _fetch_target_people(person_ids or [])
    email_to_person_id = {
        str(person.get("Email") or "").strip().lower(): person_id
        for person_id, person in people.items()
        if person.get("Email")
    }
    tasks = _fetch_report_tasks(
        start,
        end,
        org_filter=org_filter,
        assigned_to_emails=list(email_to_person_id),
    )
    return _count_tasks_by_person(tasks, start, end, email_to_person_id)


def _fetch_report_tasks(
    start: datetime,
    end: datetime,
    org_filter: Optional[dict] = None,
    assigned_to_emails: Optional[list[str]] = None,
) -> list[dict]:
    """Fetch target owners' Tasks using the same ownership field as GET /tasks."""
    if assigned_to_emails is not None and not assigned_to_emails:
        return []
    task_q = (
        supabase.table("Tasks")
        .select("_id, assigned_to_email, followup_date")
        .gte("followup_date", _iso(start))
        .lte("followup_date", _iso(end))
    )

    if org_filter:
        org_value = org_filter.get("Organization") or org_filter.get("organization")
        if org_value:
            task_q = task_q.eq("Organization", org_value)
    if assigned_to_emails is not None:
        task_q = task_q.in_("assigned_to_email", assigned_to_emails)

    rows = []
    offset = 0
    page_size = 1000
    while True:
        page = task_q.range(offset, offset + page_size - 1).execute().data or []
        rows.extend(page)
        if len(page) < page_size:
            break
        offset += page_size
    return rows


# ---------------------------------------------------------------------------
# Report assembly — Admin weekly target rows are the source of truth.
# ---------------------------------------------------------------------------

def sb_get_twelve_tasks_report(
    period: str = "thisWeek",
    org_filter: Optional[dict] = None,
    leader12_id: Optional[str] = None,
    start_date=None,
    end_date=None,
    visible_leader_ids: Optional[set[str]] = None,
    nullable_targets: bool = False,
) -> dict:
    """Build the Twelve Tasks report dictionary.

    Rows are driven only by the per-person target rows created on the Admin
    page for the requested organization and ISO week(s) in the selected period.
    Target rows from all overlapping ISO weeks are aggregated into one row
    per person. An organization default remains one Admin-defined row; it is
    not expanded into fabricated person rows.

    Parameters:
      leader12_id:  if set, only return people assigned to this leader
      org_filter:   if set, only include tasks/people from this organization

    Returns period, previous_period, rows and a period-aware empty_state
    message when no Admin targets are defined for the selected organization
    and any overlapping week.
    """
    if start_date and end_date:
        period_start = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
        period_end = datetime.combine(end_date, datetime.max.time(), tzinfo=timezone.utc)
    else:
        period_start, period_end = _period_range(period)

    _, canonical_by_week, _ = build_week_buckets(
        period_start.date(),
        period_end.date(),
    )
    source_week_starts = list(canonical_by_week)
    week_ranges = []
    for cursor in source_week_starts:
        iso_year, iso_week, _ = cursor.isocalendar()
        week_identifier = f"{iso_year}-W{iso_week:02d}"
        previous_start = datetime.combine(cursor - timedelta(days=7), datetime.min.time(), tzinfo=timezone.utc)
        previous_end = datetime.combine(cursor - timedelta(days=1), datetime.max.time(), tzinfo=timezone.utc)
        canonical_start = canonical_by_week[cursor]
        canonical_year, canonical_week, _ = canonical_start.isocalendar()
        canonical_identifier = f"{canonical_year}-W{canonical_week:02d}"
        week_ranges.append((
            week_identifier,
            canonical_identifier,
            previous_start,
            previous_end,
        ))

    try:
        targets = sb_get_admin_task_targets(
            org_filter,
            [week_identifier for week_identifier, *_ in week_ranges],
        )
        if leader12_id:
            leader_roster = sb_get_tracked_people(
                leader12_id=leader12_id,
                org_filter=org_filter,
                visible_leader_ids=visible_leader_ids,
            )
            leader_person_ids = {str(person["person_id"]) for person in leader_roster}
            if visible_leader_ids is None:
                targets = [
                    row for row in targets
                    if row.get("is_default") or str(row.get("person_id") or "") in leader_person_ids
                ]
            else:
                targets = [
                    row for row in targets
                    if row.get("person_id") and str(row["person_id"]) in leader_person_ids
                ]
        if visible_leader_ids is not None:
            people_rows = load_people_for_organization(org_filter)
            targets = filter_rows_to_visible_people(
                targets,
                {str(person_id) for person_id in visible_leader_ids},
                people_rows,
                person_id_keys=("person_id",),
                identity_keys=(),
            )
        person_ids = list(
            dict.fromkeys(str(row["person_id"]) for row in targets if row.get("person_id"))
        )
        people = _fetch_target_people(person_ids)
        email_to_person_id = {
            str(person.get("Email") or "").strip().lower(): person_id
            for person_id, person in people.items()
            if person.get("Email")
        }
        if week_ranges:
            fetch_start = min(period_start, week_ranges[0][2])
            fetch_end = period_end
            tasks = _fetch_report_tasks(
                fetch_start,
                fetch_end,
                org_filter=org_filter,
                assigned_to_emails=list(email_to_person_id),
            )
        else:
            tasks = []
    except Exception:
        logger.exception("Unable to build twelve_tasks report data")
        raise

    counts_by_week = {
        week_identifier: _count_tasks_by_person(
            tasks, previous_start, previous_end, email_to_person_id
        )
        for week_identifier, _canonical_identifier, previous_start, previous_end in week_ranges
    }
    actuals_for_period = _count_tasks_by_person(
        tasks, period_start, period_end, email_to_person_id
    )
    previous_period_start = period_start - (period_end - period_start + timedelta(microseconds=1))
    previous_period_end = period_start - timedelta(microseconds=1)
    canonical_by_identifier = {
        week_identifier: canonical_identifier
        for week_identifier, canonical_identifier, _, _ in week_ranges
    }
    aggregate_by_person = {}
    for target in targets:
        person_id = str(target.get("person_id") or "")
        is_default = bool(target.get("is_default"))
        key = ("default", "") if is_default and not person_id else ("person", person_id)
        week_identifier = str(target.get("week_identifier") or "")
        if not is_default and not person_id:
            continue
        if key not in aggregate_by_person:
            aggregate_by_person[key] = {
                "person_id": person_id,
                "target": 0,
                "last_week": 0,
                "weeks": set(),
                "is_default": is_default,
            }
        aggregate = aggregate_by_person[key]
        aggregate["target"] += target.get("target") or 0
        aggregate["last_week"] += counts_by_week.get(week_identifier, {}).get(person_id, 0)
        if week_identifier in canonical_by_identifier:
            aggregate["weeks"].add(canonical_by_identifier[week_identifier])

    rows = []
    for aggregate in aggregate_by_person.values():
        pid = aggregate["person_id"]
        person = people.get(pid, {})
        name = "Leader default" if aggregate["is_default"] else " ".join(
            str(person.get(field) or "").strip()
            for field in ("Name", "Surname")
            if str(person.get(field) or "").strip()
        )
        rows.append(
            {
                "person_id": pid,
                "name": name or pid,
                "gender": person.get("Gender") or "",
                "week_identifier": ", ".join(sorted(aggregate["weeks"])),
                "last_week": aggregate["last_week"],
                "target": aggregate["target"],
                "this_week": actuals_for_period.get(pid, 0),
            }
        )

    empty_message = (
        "No tasks set for this week"
        if period in {"thisWeek", "previousWeek"}
        else "No tasks set for this period"
    )
    return {
        "period": {"start": period_start.date().isoformat(), "end": period_end.date().isoformat()},
        "previous_period": {
            "start": previous_period_start.date().isoformat(),
            "end": previous_period_end.date().isoformat(),
        },
        "rows": rows,
        "empty_state": empty_message if not rows else None,
    }


# ---------------------------------------------------------------------------
# XLSX export — Weeks / Name / Prior-week actuals / Targets / Actual in period, plus
# the Key legend and orange/red/green indicator coloring on both the "Last week" and
# "Actual this week" columns (compared against that row's target).
# ---------------------------------------------------------------------------

def _indicator_fill(value: int, target: int) -> Optional[PatternFill]:
    """Return the appropriate fill color based on completed count vs target.

    - If target is 0 (not yet set): return None — leave cell uncolored.
    - If value == target: on-target fill (orange).
    - If value < target: below-target fill (red).
    - If value > target: above-target fill (green).
    """
    if target == 0:
        return None  # no target set yet — leave uncolored rather than guessing
    if value == target:
        return FILL_ON_TARGET
    if value < target:
        return FILL_LESS_THAN_TARGET
    return FILL_MORE_THAN_TARGET


def export_twelve_tasks_xlsx(report: dict, path: str) -> str:
    """Export the Twelve Tasks report to an XLSX file matching the mockup layout.

    Layout:
      - Row 1: headers — Weeks / Name / Prior-week actuals / Targets / Actual in period
        (bold font). Columns F-G contain a Key/legend block.
      - Data rows (starting row 2): each Admin-defined target row.
        - Column C (Prior-week actuals) : count + conditional fill (orange/red/green
          vs. that row's target).
        - Column D (Targets)    : persisted target value.
        - Column E (Actual in period) : count + conditional fill vs. target.
      - Columns F-G: Key legend rows with colored squares and labels.

    The function applies indicator fills via _indicator_fill so that
    each cell's color reflects its relationship to that row's target.

    Parameters:
      report:   dict from sb_get_twelve_tasks_report (period, previous_period, rows)
      path:     file path to write the .xlsx to

    Returns the saved file path.
    """
    wb = Workbook()
    ws = wb.active
    ws.title = "Sheet1"

    headers = ["Weeks", "Name", "Prior-week actuals", "Targets", "Actual in period"]
    for col, text in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=col, value=text)
        cell.font = HEADER_FONT

    for row_idx, row in enumerate(report["rows"], start=2):
        ws.cell(row=row_idx, column=1, value=row.get("week_identifier"))
        ws.cell(row=row_idx, column=2, value=row["name"])

        last_week_cell = ws.cell(row=row_idx, column=3, value=row["last_week"])
        ws.cell(row=row_idx, column=4, value=row["target"])
        this_week_cell = ws.cell(row=row_idx, column=5, value=row["this_week"])

        fill = _indicator_fill(row["last_week"], row["target"])
        if fill:
            last_week_cell.fill = fill

        fill = _indicator_fill(row["this_week"], row["target"])
        if fill:
            this_week_cell.fill = fill

    # Key / legend block, matching the mockup (columns F/G)
    ws.cell(row=1, column=6, value="Key")
    legend = [
        (FILL_ON_TARGET, "On target"),
        (FILL_LESS_THAN_TARGET, "Less than target"),
        (FILL_MORE_THAN_TARGET, "More than target"),
    ]
    for i, (fill, label) in enumerate(legend, start=2):
        ws.cell(row=i, column=6).fill = fill
        ws.cell(row=i, column=7, value=label)

    for col, width in zip("ABCDEFG", (12, 20, 12, 10, 16, 6, 20)):
        ws.column_dimensions[col].width = width

    wb.save(path)
    return path