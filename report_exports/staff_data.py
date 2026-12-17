"""Data layer for Staff / Interns / Youth: same roster + targets + completed-task counting as Twelve Tasks,
grouped by Leader@12.

Differences from Reports/twelve_tasks.py (deliberate):
  * tasks are matched to people by person_id OR by e-mail (Tasks.assignedfor holds a lowercased e-mail,
    so matching on person_id alone always yields 0);
  * "completed" = status in completed/done/closed/finished (the values PUT /tasks normalises to).
Previous period = the window of equal length immediately before the selected period.
"""
from __future__ import annotations
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from . import training_exports as T
from .common import clean
from reporting_core.scope import filter_rows_to_visible_people

DONE = {"completed", "done", "closed", "finished"}
STAFF_SERVICES = ("friday", "sunday")


def _window(start: str, end: str):
    s = datetime.combine(date.fromisoformat(start), time.min, tzinfo=timezone.utc)
    e = datetime.combine(date.fromisoformat(end), time.max, tzinfo=timezone.utc)
    days = (e.date() - s.date()).days + 1
    pe = s - timedelta(microseconds=1)
    ps = datetime.combine((s - timedelta(days=days)).date(), time.min, tzinfo=timezone.utc)
    return ps, pe, s, e


def _week_ids(start: str, end: str) -> list[str]:
    """ISO week identifiers (YYYY-Www) covered by an inclusive date range."""
    week_start = date.fromisoformat(start) - timedelta(days=date.fromisoformat(start).weekday())
    week_end = date.fromisoformat(end) - timedelta(days=date.fromisoformat(end).weekday())
    identifiers = []
    while week_start <= week_end:
        iso_year, iso_week, _ = week_start.isocalendar()
        identifiers.append(f"{iso_year}-W{iso_week:02d}")
        week_start += timedelta(days=7)
    return identifiers


def _full_name(row: dict) -> str:
    return clean(f"{row.get('Name') or row.get('name') or ''} {row.get('Surname') or row.get('surname') or ''}")


def _staff_intern_leaders(classified: list[dict], users: list[dict]) -> dict[str, str]:
    """Resolve the leader name for every classified person.

    People rows often have ``Leader @12`` empty while ``Leader @1`` (or
    ``LeaderPath[0]``) holds the leader, and the Users row may carry
    ``leader12``. Every source is checked so the report never shows a blank
    leader column.
    """
    name_by_id: dict[str, str] = {}
    for row in classified + users:
        for key in ("_id", "person_id"):
            value = str(row.get(key) or "").strip()
            name = _full_name(row)
            if value and name and value not in name_by_id:
                name_by_id[value] = name

    users_by_email = {str(row.get("email") or "").strip().lower(): row for row in users}

    leaders: dict[str, str] = {}
    for row in classified:
        pid = str(row.get("_id") or "")
        email = str(row.get("Email") or "").strip().lower()
        user = users_by_email.get(email) or {}
        candidates = [
            row.get("Leader @12"),
            user.get("leader12"),
            row.get("Leader @1"),
            user.get("leader1"),
        ]
        leader = ""
        for candidate in candidates:
            value = str(candidate or "").strip()
            if not value:
                continue
            resolved = name_by_id.get(value)
            leader = resolved or value
            break
        if not leader:
            path_id = str(row.get("LeaderPath[0]") or "").strip()
            leader = name_by_id.get(path_id, "")
        leaders[pid] = leader or "Unassigned"
    return leaders


def fetch_staff_intern_service_targets(org_filter, start, end, visible_leader_ids=None) -> dict:
    """Staff & Intern service targets (the data shown on Stats > Staff & Intern Statistics).

    Reads the Friday/Sunday ``service_targets`` rows plus the ``staffStatus``
    classification and the leader of every classified person, so the reports
    page shows the same numbers as the Stats screen.
    """
    from supabase_helpers.supabase_connection import supabase_admin

    weeks = _week_ids(start, end)
    rows = T._select(
        "service_targets",
        "id,person_id,service,week_identifier,target_count,actual,met,closed",
        in_={"service": list(STAFF_SERVICES)},
    )
    rows = [r for r in rows if str(r.get("week_identifier") or "") in weeks]

    people_columns = ('_id,person_id,Name,Surname,Email,staffStatus,"Leader @1","Leader @12","LeaderPath[0]"')
    classified = (
        supabase_admin.table("People")
        .select(people_columns)
        .neq("staffStatus", "none")
        .limit(5000)
        .execute()
    ).data or []

    # Duplicate People rows for the same person can hold the leader data.
    emails = sorted({str(person.get("Email") or "").strip().lower() for person in classified if person.get("Email")})
    duplicates: list[dict] = []
    for start_index in range(0, len(emails), 50):
        chunk = [email for email in emails[start_index:start_index + 50] if email]
        if not chunk:
            continue
        try:
            duplicates += (
                supabase_admin.table("People")
                .select(people_columns)
                .or_(",".join(f"Email.ilike.{email}" for email in chunk))
                .execute()
            ).data or []
        except Exception:
            continue

    users: list[dict] = []
    for start_index in range(0, len(emails), 100):
        chunk = [email for email in emails[start_index:start_index + 100] if email]
        if not chunk:
            continue
        try:
            users += (
                supabase_admin.table("Users")
                .select("_id,person_id,email,name,surname,leader12,leader1")
                .in_("email", chunk)
                .execute()
            ).data or []
        except Exception:
            continue

    by_id: dict[str, dict] = {}
    for person in classified + duplicates:
        pid = str(person.get("_id") or "")
        current = by_id.get(pid)
        if current is None:
            by_id[pid] = person
            continue
        # Keep whichever row carries leader information.
        if not any(current.get(key) for key in ("Leader @12", "Leader @1", "LeaderPath[0]")) and any(
            person.get(key) for key in ("Leader @12", "Leader @1", "LeaderPath[0]")
        ):
            by_id[pid] = person

    leaders = _staff_intern_leaders(list(by_id.values()), users)

    if visible_leader_ids is not None:
        allowed = {str(leader) for leader in visible_leader_ids}

    people_rows = []
    for row in rows:
        pid = str(row.get("person_id") or "")
        person = by_id.get(pid) or {}
        if not person:
            continue  # only classified (Staff / Intern) people belong in this report
        leader = leaders.get(pid) or "Unassigned"
        if visible_leader_ids is not None and leader not in allowed and pid not in allowed:
            continue
        people_rows.append({
            "person_id": pid,
            "name": _full_name(person) or pid,
            "email": clean(person.get("Email")),
            "type": "Staff" if person.get("staffStatus") == "staff" else "Intern",
            "leader": leader,
            "service": row.get("service") or "",
            "week_identifier": row.get("week_identifier") or "",
            "target": int(row.get("target_count") or 0),
            "actual": int(row.get("actual") or 0),
            "status": "Met" if row.get("closed") and row.get("met") else ("Not met" if row.get("closed") else "Open"),
        })

    totals = {"staff": {"target": 0, "actual": 0}, "intern": {"target": 0, "actual": 0}}
    services = {}
    for row in people_rows:
        key = "staff" if row["type"] == "Staff" else "intern"
        totals[key]["target"] += row["target"]
        totals[key]["actual"] += row["actual"]
        service = services.setdefault(row["service"], {"staff": {"target": 0, "actual": 0}, "intern": {"target": 0, "actual": 0}})
        service[key]["target"] += row["target"]
        service[key]["actual"] += row["actual"]

    classified_people = [
        {"name": _full_name(person) or pid,
         "type": "Staff" if person.get("staffStatus") == "staff" else "Intern",
         "leader": leaders.get(pid) or "Unassigned",
         "email": clean(person.get("Email"))}
        for pid, person in by_id.items()
    ]

    return {
        "rows": people_rows,
        "people": classified_people,
        "totals": totals,
        "services": services,
        "staff_count": sum(1 for p in classified_people if p["type"] == "Staff"),
        "intern_count": sum(1 for p in classified_people if p["type"] == "Intern"),
    }


def fetch_staff_report(org_filter, start, end, visible_leader_ids=None, category=None) -> dict:
    org = (org_filter or {}).get("Organization")
    roster = T._select("twelve_tasks_tracked_people", "*", eq={"active": True})
    if org:
        # Tracked people may be stored by org name OR org_id; match both so the
        # roster is not silently empty (lazy import avoids a circular dependency).
        from Reports.twelve_tasks import _resolve_org_ids
        accepted = _resolve_org_ids(org)
        roster = [r for r in roster if str(r.get("org") or "") in accepted]
    if category:
        roster = [r for r in roster if (r.get("category") or "").lower() == category.lower()]
    if not roster:
        return {"groups": []}

    from reporting_core.scope import load_people_for_organization

    people = load_people_for_organization({"Organization": org} if org else None)
    if visible_leader_ids is not None:
        roster = filter_rows_to_visible_people(
            roster,
            {str(person_id) for person_id in visible_leader_ids},
            people,
            person_id_keys=("person_id",),
            identity_keys=(),
        )
    if not roster:
        return {"groups": []}

    ids = sorted({str(r["person_id"]) for r in roster})
    by_id = {}
    for person in people:
        for reference in (person.get("_id"), person.get("person_id")):
            if reference:
                by_id[str(reference)] = person
    email_of = {i: clean(by_id.get(i, {}).get("Email")).lower() for i in ids}
    targets = {
        str(t["person_id"]): t["target"]
        for t in T._select("twelve_tasks_targets", "person_id,target", in_={"person_id": ids})
    }

    ps, pe, s, e = _window(start, end)
    tasks = T._select("Tasks", "status,completedAt,assignedfor,assigned_to_email,Organization",
                      eq={"Organization": org} if org else None, gte={"completedAt": ps.isoformat()}, lte={"completedAt": e.isoformat()})
    key_to_pid = {}
    for pid in ids:
        key_to_pid[pid.lower()] = pid
        if email_of[pid]:
            key_to_pid[email_of[pid]] = pid
    prev, cur = defaultdict(int), defaultdict(int)
    for t in tasks:
        if clean(t.get("status")).lower() not in DONE:
            continue
        pid = next((key_to_pid[k] for k in (clean(t.get("assignedfor")).lower(), clean(t.get("assigned_to_email")).lower())
                    if k and k in key_to_pid), None)
        if not pid:
            continue
        when = str(t.get("completedAt") or "")
        if s.isoformat() <= when <= e.isoformat():
            cur[pid] += 1
        elif ps.isoformat() <= when <= pe.isoformat():
            prev[pid] += 1

    groups = defaultdict(list)
    for r in roster:
        pid = r["person_id"]
        leader12_id = str(r.get("leader12_id") or "")
        leader = by_id.get(leader12_id) or {}
        if visible_leader_ids is not None and str(leader.get("_id") or "") not in visible_leader_ids:
            leader12_id = "__within_scope__"
        groups[leader12_id].append({"name": clean(r.get("display_name")) or pid, "previous": prev.get(pid, 0),
                                          "target": targets.get(pid, 0), "actual": cur.get(pid, 0)})
    def leader_name(lid):
        if lid == "__within_scope__":
            return "Within your scope"
        p = by_id.get(lid) or {}
        return clean(f"{p.get('Name', '')} {p.get('Surname', '')}") or "Unassigned"
    return {"groups": sorted(({"leader": leader_name(l), "rows": rows} for l, rows in groups.items()), key=lambda g: g["leader"].lower())}
