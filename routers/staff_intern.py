"""Staff & Intern Statistics — weekly Friday/Sunday service targets.

Classification (``staffStatus``) lives on the Supabase ``People`` row; the
per-person, per-service, per-week targets live in the Supabase
``service_targets`` table (see ``migrations/001_service_targets_staff_intern.sql``).

Rows created here are tagged with ``service IN ('friday','sunday')`` so they do
not collide with the legacy leader-target rows (which leave ``service`` NULL).

Access is restricted to ``admin`` and ``leader@12`` (plus supreme admin).
"""

import re
from datetime import datetime, date, time, timedelta
from typing import Optional, Dict, Any, List
from uuid import UUID

import pytz
from fastapi import APIRouter, Depends, HTTPException, Query, Body

from auth.utils import get_current_user, SUPREME_ADMIN_EMAIL
from supabase_client import get_supabase, get_supabase_admin
from supabase_errors import handle_supabase_error

router = APIRouter(prefix="/staff-intern", tags=["staff-intern"])

SAST = pytz.timezone("Africa/Johannesburg")
SERVICE_WEEKDAYS = {"friday": 4, "sunday": 6}
SERVICE_LABELS = {"friday": "Friday Service", "sunday": "Sunday Service"}
SERVICES = ("friday", "sunday")
TABLE = "service_targets"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _role_token(user: dict) -> str:
    return (user.get("role") or "").lower().strip().replace(" ", "").replace("@", "").replace("_", "").replace("-", "")


def is_supreme(user: dict) -> bool:
    email_text = (user.get("email") or "").lower().strip()
    flag = user.get("is_supreme_admin")
    if flag is True or str(flag).lower() == "true":
        return True
    role_token = _role_token(user)
    if role_token in {"superadmin", "supremeadmin"}:
        return True
    return email_text == SUPREME_ADMIN_EMAIL.lower()


def is_admin(user: dict) -> bool:
    """Only admins (and super admins) may edit a target that is already saved."""
    if not user:
        return False
    if is_supreme(user):
        return True
    role_token = _role_token(user)
    return role_token == "admin" or role_token == "administrator" or role_token.endswith("admin")


def is_authorized(user: dict) -> bool:
    """admin / leader@12 / leader@1 / supreme admin may view the staff-intern data."""
    if not user:
        return False
    if is_supreme(user) or is_admin(user):
        return True
    role_token = _role_token(user)
    # leader@12 / leader@1 (any spelling)
    if role_token in {"leaderat12", "leader12", "leaderat1", "leader1", "leader"}:
        return True
    return False



def current_week_identifier(now: Optional[datetime] = None) -> str:
    now = now or datetime.now(SAST)
    year, week, _ = now.isocalendar()
    return f"{year}-W{week:02d}"


def parse_week_identifier(week_id: str) -> date:
    """Return the Monday of an ``YYYY-Www`` week identifier."""
    match = re.match(r"^(\d{4})-W(\d{2})$", (week_id or "").strip())
    if not match:
        raise HTTPException(status_code=400, detail="week_identifier must look like YYYY-Www")
    year, week = int(match.group(1)), int(match.group(2))
    try:
        return date.fromisocalendar(year, week, 1)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid week_identifier")


def service_date(week_id: str, service: str) -> date:
    return parse_week_identifier(week_id) + timedelta(days=SERVICE_WEEKDAYS[service])


def service_has_passed(week_id: str, service: str, now: Optional[datetime] = None) -> bool:
    """A service counts as passed at the end of its calendar day (SAST)."""
    now = now or datetime.now(SAST)
    end_of_day = SAST.localize(datetime.combine(service_date(week_id, service), time(23, 59, 59)))
    return now > end_of_day


def _require_service(service: str) -> str:
    service = (service or "").strip().lower()
    if service not in SERVICES:
        raise HTTPException(status_code=400, detail="service must be one of: friday, sunday")
    return service


async def _get_available_services(week_id: str) -> Dict[str, List[dict]]:
    """Determine which services (friday/sunday) are occurring in the given week
    by checking the event_session table's session_date.
    
    Returns a dict mapping service name to list of event_sessions for that service.
    """
    now = datetime.now(SAST)
    start_of_week = parse_week_identifier(week_id)
    
    # Get Friday and Sunday dates for this week
    friday_date = service_date(week_id, "friday")
    sunday_date = service_date(week_id, "sunday")
    
    supabase = get_supabase()
    
    services: Dict[str, List[dict]] = {}
    for service, date in [("friday", friday_date), ("sunday", sunday_date)]:
        # Query event_sessions for this date, filtering by recurring_day/recurring_days
        res = (
            supabase.table("event_sessions")
            .select("session_id, event_id, session_date, status, event_name")
            .eq("session_date", date.isoformat())
            # .or_(f"recurring_day.ilike.%{service}%,recurring_days.ilike.%{service}%")
            .execute()
        )
        services[service] = res.data or []
    
    return services


async def _get_session_id(service: str, week_id: str) -> Optional[str]:
    """Get the session_id from event_session table based on service and week.
    
    Determines the session_id based on the service chosen (friday/sunday)
    and the session_date in the event_session table for that week.
    """
    date = service_date(week_id, service)
    supabase = get_supabase()
    
    res = (
        supabase.table("event_sessions")
        .select("session_id")
        .eq("session_date", date.isoformat())
        .or_(f"recurring_day.ilike.%{service}%,recurring_days.ilike.%{service}%")
        .limit(1)
        .execute()
    )
    
    data = res.data or []
    if data:
        return data[0].get("session_id")
    return None


async def _get_actuals_by_names_and_session(
    names: List[str], session_id: str
) -> Dict[str, int]:
    """Get actual attendance counts for the supplied names in a session.
    
    This function queries the service_targets table (or event_session data)
    to get the actual attendance counts for the specified people and session.
    
    Args:
        names: List of staff/intern names
        session_id: The session_id from event_session table
        
    Returns:
        Dict mapping name to actual attendance count
    """
    supabase = get_supabase()
    
    try:
        res = (
            supabase.rpc("get_service_actuals", {
                "p_names": names,
                "p_session_id": session_id,
            })
            .execute()
        )
        print("get_service_actuals result: HERE>>>>>>>>>>>>>>>>>>", res.data)
        result: Dict[str, int] = {}
        for row in res.data or []:
            name = row.get("name") or ""
            actual = row.get("total") or 0
            result[name] = actual
        
        return result
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail="Failed to retrieve service actuals",
        ) from exc


def _non_negative_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise HTTPException(status_code=400, detail=f"{field} must be a non-negative integer")
    return value


async def _person_identity(person_id: str) -> Dict[str, str]:
    """Name / email / organisation for a person, best effort from Supabase."""
    identity = {"leader_name": "", "email": "", "organization": ""}
    pid = str(person_id or "").strip()
    if not pid:
        return identity
    try:
        res = (
            get_supabase_admin()
            .table("People")
            .select("_id, Name, Surname, Email, Organization")
            .eq("_id", pid)
            .limit(1)
            .execute()
        )
        person = (res.data or [None])[0]
    except Exception:
        person = None
    if not person:
        return identity
    name = " ".join(
        part for part in [
            person.get("Name") or person.get("name") or "",
            person.get("Surname") or person.get("surname") or "",
        ] if part
    ).strip()
    identity["leader_name"] = name
    identity["email"] = person.get("Email") or person.get("email") or ""
    identity["organization"] = person.get("Organization") or person.get("organization") or ""
    return identity


async def _match_service_event(service: str, target_date: date) -> Optional[Dict[str, Any]]:
    """Best-effort match of a real Friday/Sunday service event for the date (Supabase)."""
    weekday = target_date.strftime("%A")
    try:
        res = (
            get_supabase_admin()
            .table("events")
            .select("_id,UUID,Event Name,eventName,recurring_day,recurring_days,eventTypeName,isGlobal")
            .or_(f"recurring_day.ilike.%{service}%,recurring_days.ilike.%{service}%")
            .limit(25)
            .execute()
        )
        docs = res.data or []
    except Exception:
        return None
    for event in docs:
        name = event.get("Event Name") or event.get("eventName") or ""
        if "service" not in name.lower() and weekday.lower() not in name.lower():
            continue
        return {
            "event_id": str(event.get("_id", "")),
            "event_name": name,
            "uuid": event.get("UUID") or event.get("uuid") or "",
        }
    return None


def _service_info(week_id: str, now: Optional[datetime] = None) -> Dict[str, Any]:
    now = now or datetime.now(SAST)
    info: Dict[str, Any] = {}
    for service in SERVICES:
        d = service_date(week_id, service)
        info[service] = {
            "label": SERVICE_LABELS[service],
            "date": d.isoformat(),
            "passed": service_has_passed(week_id, service, now),
            "event": None,
        }
    return info


async def _service_info_with_events(week_id: str, now: Optional[datetime] = None) -> Dict[str, Any]:
    info = _service_info(week_id, now)
    for service in SERVICES:
        event = await _match_service_event(service, service_date(week_id, service))
        if event:
            info[service]["event"] = event
    return info


def week_identifier_for_date(d: date) -> str:
    year, week, _ = d.isocalendar()
    return f"{year}-W{week:02d}"


def service_dates_in_range(
    start: date, end: date, service_filter: Optional[str] = None
) -> List[tuple]:
    """Every Friday/Sunday service date in ``[start, end]``, oldest first."""
    services = (service_filter,) if service_filter else SERVICES
    occurrences: List[tuple] = []
    for service in services:
        weekday = SERVICE_WEEKDAYS[service]
        delta = (weekday - start.weekday()) % 7
        current = start + timedelta(days=delta)
        while current <= end:
            occurrences.append((service, current))
            current += timedelta(days=7)
    occurrences.sort(key=lambda item: (item[1], item[0]))
    return occurrences


def _parse_date(value: str, field: str) -> date:
    try:
        return datetime.strptime((value or "").strip(), "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{field} must be YYYY-MM-DD")


def _safe_service_date(week_id: Optional[str], service: Optional[str]) -> Optional[str]:
    try:
        return service_date(week_id, service).isoformat()
    except Exception:
        return None


def _serialize(row: dict) -> dict:
    return {
        "id": row.get("id"),
        "person_id": row.get("person_id"),
        "service": row.get("service"),
        "week_identifier": row.get("week_identifier"),
        "date": _safe_service_date(row.get("week_identifier"), row.get("service")),
        "target": row.get("target_count") or 0,
        "actual": row.get("actual") or 0,
        "met": bool(row.get("met")),
        "closed": bool(row.get("closed")),
        "closed_at": row.get("closed_at"),
        "closed_by": row.get("closed_by"),
        "leader_name": row.get("leader_name") or "",
        "email": row.get("email") or "",
        "organization": row.get("organization") or "",
    }


def _fetch(week_id: str) -> List[dict]:
    try:
        res = (
            get_supabase()
            .table(TABLE)
            .select("*")
            .eq("week_identifier", week_id)
            .in_("service", list(SERVICES))
            .execute()
        )
        return res.data or []
    except Exception as e:
        raise handle_supabase_error(e, not_found_msg="Could not load service targets")


def _fetch_range(start_week: str, end_week: str) -> List[dict]:
    """All targets whose week falls within ``[start_week, end_week]`` (paginated)."""
    rows: List[dict] = []
    page_size = 1000
    offset = 0
    try:
        while True:
            res = (
                get_supabase()
                .table(TABLE)
                .select("*")
                .in_("service", list(SERVICES))
                .gte("week_identifier", start_week)
                .lte("week_identifier", end_week)
                .order("week_identifier", desc=True)
                .order("service")
                .range(offset, offset + page_size - 1)
                .execute()
            )
            batch = res.data or []
            rows.extend(batch)
            if len(batch) < page_size:
                break
            offset += page_size
        return rows
    except Exception as e:
        raise handle_supabase_error(e, not_found_msg="Could not load service targets")


def _auto_close(rows: List[dict]) -> None:
    """Lazily lock any open target whose service day has already passed."""
    for row in rows:
        service = row.get("service")
        week_id = row.get("week_identifier")
        if service not in SERVICES or row.get("closed"):
            continue
        try:
            passed = service_has_passed(week_id, service)
        except HTTPException:
            continue
        if not passed:
            continue
        target = row.get("target_count") or 0
        actual = row.get("actual") or 0
        patch = {
            "closed": True,
            "met": actual >= target,
            "closed_at": datetime.now(SAST).isoformat(),
            "closed_by": "system:auto",
        }
        try:
            updated = _update(row.get("id"), patch)
            row.update(updated or patch)
        except HTTPException:
            row.update(patch)  # still report the computed state to the client


def _fetch_one(person_id: str, week_id: str, service: str) -> Optional[dict]:
    try:
        res = (
            get_supabase()
            .table(TABLE)
            .select("*")
            .eq("person_id", person_id)
            .eq("week_identifier", week_id)
            .eq("service", service)
            .limit(1)
            .execute()
        )
        return (res.data or [None])[0]
    except Exception as e:
        raise handle_supabase_error(e, not_found_msg="Could not load service target")


def _update(row_id: Any, patch: dict) -> dict:
    try:
        res = get_supabase().table(TABLE).update(patch).eq("id", row_id).execute()
        return (res.data or [{}])[0]
    except Exception as e:
        raise handle_supabase_error(e, not_found_msg="Service target not found")


def _insert(payload: dict) -> dict:
    try:
        res = get_supabase().table(TABLE).insert(payload).execute()
        return (res.data or [{}])[0]
    except Exception as e:
        message = str(e).lower()
        if "duplicate" in message or "unique" in message:
            raise HTTPException(
                status_code=409,
                detail=(
                    "A target for this person already exists for "
                    f"{_require_service(payload.get('service'))} in week "
                    f"{payload.get('week_identifier')}. "
                    "If the other service still fails, apply "
                    "migrations/002_service_targets_unique_service.sql so Friday "
                    "and Sunday targets can coexist."
                ),
            )
        raise handle_supabase_error(e, bad_request_msg="Could not save service target")


def _delete(row_id: Any) -> None:
    try:
        get_supabase().table(TABLE).delete().eq("id", row_id).execute()
    except Exception as e:
        raise handle_supabase_error(e, not_found_msg="Could not reset service target")


# --------------------------------------------------------------------------- #
# Routes
# --------------------------------------------------------------------------- #
@router.get("/people")
async def list_staff_intern_people(
    current_user: dict = Depends(get_current_user),
):
    """List the people that can be classified as Staff / Intern.

    Only Supabase ``Users`` rows are loaded (app accounts), not the whole
    ``People`` table. Each user is matched with its ``People`` row so the
    client gets the People ``_id`` (used for targets) and the stored
    ``staffStatus`` classification.
    """
    if not is_authorized(current_user):
        raise HTTPException(status_code=403, detail="Not authorized to view staff/intern people")

    admin = get_supabase_admin()

    try:
        users = (
            admin.table("Users")
            .select("_id, person_id, name, surname, email, role, staffStatus, Organization, org_id")
            .limit(5000)
            .execute()
        ).data or []
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Could not load users: {e}")

    if not users:
        return {"people": [], "total": 0}

    # Match Users -> People rows (People carries the People._id + staffStatus).
    people_by_person_id: Dict[str, dict] = {}
    people_by_email: Dict[str, dict] = {}
    person_ids = [str(u.get("person_id") or "") for u in users if u.get("person_id")]
    emails = [str(u.get("email") or "").strip().lower() for u in users if u.get("email")]

    chunk_size = 100
    for start in range(0, len(person_ids), chunk_size):
        chunk = person_ids[start:start + chunk_size]
        try:
            rows = (
                admin.table("People")
                .select("_id, person_id, Name, Surname, Email, staffStatus")
                .in_("person_id", chunk)
                .execute()
            ).data or []
        except Exception:
            rows = []
        for row in rows:
            key = str(row.get("person_id") or "")
            if key and key not in people_by_person_id:
                people_by_person_id[key] = row

    for start in range(0, len(emails), chunk_size):
        chunk = [e for e in emails[start:start + chunk_size] if e]
        if not chunk:
            continue
        try:
            rows = (
                admin.table("People")
                .select("_id, person_id, Name, Surname, Email, staffStatus")
                .or_(",".join(f"Email.ilike.{e}" for e in chunk))
                .execute()
            ).data or []
        except Exception:
            rows = []
        for row in rows:
            key = str(row.get("Email") or "").strip().lower()
            if key and key not in people_by_email:
                people_by_email[key] = row

    people = []
    for user in users:
        email = str(user.get("email") or "").strip().lower()
        person = people_by_person_id.get(str(user.get("person_id") or ""))
        if not person:
            person = people_by_email.get(email)
        people.append({
            "_id": (person or {}).get("_id") or user.get("_id") or "",
            "user_id": user.get("_id") or "",
            "person_id": user.get("person_id") or "",
            "Name": (person or {}).get("Name") or user.get("name") or "",
            "Surname": (person or {}).get("Surname") or user.get("surname") or "",
            "Email": user.get("email") or (person or {}).get("Email") or "",
            "staffStatus": (
                (person or {}).get("staffStatus")
                or user.get("staffStatus")
                or "none"
            ),
            "role": user.get("role") or "",
        })

    return {"people": people, "total": len(people)}


@router.get("/targets")
async def list_targets(
    week: Optional[str] = Query(None, description="Week identifier (YYYY-Www). Defaults to current week."),
    start_date: Optional[str] = Query(None, description="Range start (YYYY-MM-DD). Requires end_date."),
    end_date: Optional[str] = Query(None, description="Range end (YYYY-MM-DD). Requires start_date."),
    service: Optional[str] = Query(None, description="Optional service filter: friday or sunday."),
    session_id: Optional[UUID] = Query(None, description="Selected event session for actual counts."),
    actuals_service: Optional[str] = Query(None, description="Service category for the selected session: friday or sunday."),
    current_user: dict = Depends(get_current_user),
):
    """List Friday/Sunday targets.

    - No params: the current week (with upcoming service dates).
    - ``start_date`` + ``end_date``: every target in the range, for history.
    - ``session_id`` + ``actuals_service``: refresh actuals for one selected session.

    Targets whose service day has passed are lazily auto-closed (locked) and
    their ``met`` flag is finalised.
    """
    if not is_authorized(current_user):
        raise HTTPException(status_code=403, detail="Not authorized to view staff/intern targets")

    service_filter = _require_service(service) if service else None
    actuals_service_filter = _require_service(actuals_service) if actuals_service else None
    if bool(session_id) != bool(actuals_service_filter):
        raise HTTPException(
            status_code=400,
            detail="session_id and actuals_service must be provided together",
        )

    # ── Date-range (history) mode ──────────────────────────────────────────
    if start_date or end_date:
        if session_id:
            raise HTTPException(
                status_code=400,
                detail="session_id is only supported when loading a single week",
            )
        if not (start_date and end_date):
            raise HTTPException(status_code=400, detail="Both start_date and end_date are required")
        start = _parse_date(start_date, "start_date")
        end = _parse_date(end_date, "end_date")
        if end < start:
            raise HTTPException(status_code=400, detail="end_date must be on or after start_date")

        rows = _fetch_range(week_identifier_for_date(start), week_identifier_for_date(end))
        # Keep only targets whose service date actually falls inside the range
        # (the week filter is intentionally coarser than day granularity).
        start_iso, end_iso = start.isoformat(), end.isoformat()
        rows = [
            row for row in rows
            if (_safe_service_date(row.get("week_identifier"), row.get("service")) or "") and
            start_iso <= (_safe_service_date(row.get("week_identifier"), row.get("service")) or "") <= end_iso
        ]
        if service_filter:
            rows = [row for row in rows if row.get("service") == service_filter]
        _auto_close(rows)
        targets = [_serialize(row) for row in rows]

        rows_by_service_week: Dict[tuple, List[dict]] = {}
        for row in rows:
            key = (row.get("service"), row.get("week_identifier"))
            rows_by_service_week.setdefault(key, []).append(row)

        services_in_range = []
        for service, service_day in service_dates_in_range(start, end, service_filter):
            week_id = week_identifier_for_date(service_day)
            matching = rows_by_service_week.get((service, week_id), [])
            services_in_range.append({
                "service": service,
                "label": SERVICE_LABELS[service],
                "date": service_day.isoformat(),
                "week_identifier": week_id,
                "passed": service_has_passed(week_id, service),
                "has_targets": bool(matching),
                "targets_recorded": len(matching),
                "target": sum((row.get("target_count") or 0) for row in matching),
                "actual": sum((row.get("actual") or 0) for row in matching),
                "met": sum(1 for row in matching if row.get("met")),
            })

        response = {
            "start_date": start_iso,
            "end_date": end_iso,
            "count": len(targets),
            "service_count": len(services_in_range),
            "services": services_in_range,
            "targets": targets,
        }
        if not targets:
            suffix = f" for {SERVICE_LABELS[service_filter]}" if service_filter else ""
            if services_in_range:
                response["message"] = (
                    f"No targets were recorded between {start_iso} and {end_iso}{suffix}; "
                    "the services are still listed."
                )
            else:
                response["message"] = (
                    f"No Friday/Sunday services fall between {start_iso} and {end_iso}{suffix}."
                )
        return response

    # ── Single-week mode ───────────────────────────────────────────────────
    week_id = (week or current_week_identifier()).strip()
    parse_week_identifier(week_id)  # validate

    # Determine available services from the event_session table for this week
    available_services = await _get_available_services(week_id)

    # Determine session_id based on the service filter (if provided)
    selected_session_id = str(session_id) if session_id else None
    selected_actuals_service = actuals_service_filter
    if not selected_session_id and service_filter:
        selected_session_id = await _get_session_id(service_filter, week_id)
        selected_actuals_service = service_filter
    elif not selected_session_id:
        # If no service filter, try the first available service.
        for service in SERVICES:
            if available_services.get(service):
                selected_session_id = await _get_session_id(service, week_id)
                selected_actuals_service = service
                break

    # Get the names of people who have targets for this week
    rows = _fetch(week_id)
    if service_filter:
        rows = [row for row in rows if row.get("service") == service_filter]
    
    # Collect unique names from the targets
    names: set = set()
    for row in rows:
        # The person_id is used to look up the person's name
        person_id = row.get("person_id") or ""
        if person_id:
            # Get the person's name from the People table
            try:
                person_res = (
                    get_supabase_admin()
                    .table("People")
                    .select("Name, Surname")
                    .eq("_id", person_id)
                    .limit(1)
                    .execute()
                )
                person = (person_res.data or [None])[0]
                if person:
                    name = " ".join(
                        part for part in [
                            person.get("Name") or "",
                            person.get("Surname") or "",
                        ] if part
                    ).strip()
                    if name:
                        names.add(name)
            except Exception:
                pass

    # Get actuals using the Supabase function
    actuals: Dict[str, int] = {}
    if names and selected_session_id:
        actuals = await _get_actuals_by_names_and_session(
            list(names), selected_session_id
        )

    _auto_close(rows)

    # Serialize targets, replacing actual with values from the RPC if available
    targets = []
    for row in rows:
        serialized = _serialize(row)
        # Override actual with the value from the RPC if available
        person_id = row.get("person_id") or ""
        # Find the name for this person
        person_name = ""
        try:
            person_res = (
                get_supabase_admin()
                .table("People")
                .select("Name, Surname")
                .eq("_id", person_id)
                .limit(1)
                .execute()
            )
            person = (person_res.data or [None])[0]
            if person:
                person_name = " ".join(
                    part for part in [
                        person.get("Name") or "",
                        person.get("Surname") or "",
                    ] if part
                ).strip()
        except Exception:
            pass
        
        # Use the actual from RPC if available, otherwise use the table value
        if (
            person_name in actuals
            and row.get("service") == selected_actuals_service
        ):
            serialized["actual"] = actuals[person_name]
        
        targets.append(serialized)

    return {
        "week_identifier": week_id,
        "services": await _service_info_with_events(week_id),
        "targets": targets,
    }


@router.put("/targets/{person_id}")
async def upsert_target(
    person_id: str,
    payload: dict = Body(...),
    current_user: dict = Depends(get_current_user),
):
    """Create or update one person's target for a service in a week.

    A target that has not been saved yet may be set by anyone with access
    (admin, super admin, leader@12, leader@1). Once it is saved only admins
    and super admins may edit it. Locked (closed) targets cannot be edited;
    reopen first.
    """
    if not is_authorized(current_user):
        raise HTTPException(status_code=403, detail="Not authorized to update staff/intern targets")

    service = _require_service(payload.get("service"))
    target = _non_negative_int(payload.get("target"), "target")
    actual = _non_negative_int(payload.get("actual", 0), "actual")
    week_id = (payload.get("week_identifier") or current_week_identifier()).strip()
    parse_week_identifier(week_id)


    existing = _fetch_one(person_id, week_id, service)
    if existing and existing.get("closed"):
        raise HTTPException(status_code=409, detail="Target is closed; reopen it before editing")
    if existing and not is_admin(current_user):
        raise HTTPException(
            status_code=403,
            detail="Only admins and super admins may edit a saved target",
        )

    met = actual >= target
    now_iso = datetime.now(SAST).isoformat()

    if existing:
        patch = {
            "target_count": target,
            "actual": actual,
            "met": met,
            "updated_at": now_iso,
        }
        row = _update(existing["id"], patch)
        row = row or {**existing, **patch}
    else:
        identity = await _person_identity(person_id)
        organization = (
            current_user.get("organization")
            or current_user.get("Organization")
            or identity.get("organization")
            or ""
        )
        insert_payload = {
            "person_id": person_id,
            "service": service,
            "week_identifier": week_id,
            "target_count": target,
            "actual": actual,
            "met": met,
            "closed": False,
            "leader_name": identity.get("leader_name") or "",
            "email": identity.get("email") or "",
            "organization": organization,
        }
        row = _insert(insert_payload)
        row = row or insert_payload

    return {"success": True, "target": _serialize(row), "week_identifier": week_id}


@router.post("/targets/{person_id}/close")
async def close_target(
    person_id: str,
    payload: dict = Body(default={}),
    current_user: dict = Depends(get_current_user),
):
    """Close (lock) a target, finalising its met/not-met state.

    The caller may send ``met: true/false`` to decide the outcome, otherwise
    it is calculated from actual vs target.
    """
    if not is_admin(current_user):
        raise HTTPException(
            status_code=403,
            detail="Only admins and super admins may close staff/intern targets",
        )

    service = _require_service(payload.get("service"))
    week_id = (payload.get("week_identifier") or current_week_identifier()).strip()
    parse_week_identifier(week_id)

    existing = _fetch_one(person_id, week_id, service)
    if not existing:
        raise HTTPException(status_code=404, detail="Target not found")

    actual = existing.get("actual") or 0
    target = existing.get("target_count") or 0
    requested_met = payload.get("met")
    met = (actual >= target) if requested_met is None else bool(requested_met)
    patch = {
        "closed": True,
        "met": met,
        "closed_at": datetime.now(SAST).isoformat(),
        "closed_by": current_user.get("email") or current_user.get("user_id") or "",
    }
    row = _update(existing["id"], patch)
    return {"success": True, "target": _serialize(row or {**existing, **patch})}


@router.post("/targets/{person_id}/reopen")
async def reopen_target(
    person_id: str,
    payload: dict = Body(default={}),
    current_user: dict = Depends(get_current_user),
):
    """Reopen a closed target so it can be edited again."""
    if not is_admin(current_user):
        raise HTTPException(
            status_code=403,
            detail="Only admins and super admins may reopen staff/intern targets",
        )

    service = _require_service(payload.get("service"))
    week_id = (payload.get("week_identifier") or current_week_identifier()).strip()
    parse_week_identifier(week_id)

    existing = _fetch_one(person_id, week_id, service)
    if not existing:
        raise HTTPException(status_code=404, detail="Target not found")

    patch = {"closed": False, "closed_at": None, "closed_by": None}
    row = _update(existing["id"], patch)
    return {"success": True, "target": _serialize(row or {**existing, **patch})}


@router.delete("/targets/{person_id}")
async def reset_target(
    person_id: str,
    service: str = Query(...),
    week_identifier: Optional[str] = Query(default=None),
    current_user: dict = Depends(get_current_user),
):
    """Reset a target: remove the saved target/actual so it can be entered again."""
    if not is_admin(current_user):
        raise HTTPException(
            status_code=403,
            detail="Only admins and super admins may reset staff/intern targets",
        )

    service = _require_service(service)
    week_id = (week_identifier or current_week_identifier()).strip()
    parse_week_identifier(week_id)

    existing = _fetch_one(person_id, week_id, service)
    if not existing:
        return {"success": True, "deleted": False, "week_identifier": week_id}

    _delete(existing["id"])
    return {"success": True, "deleted": True, "week_identifier": week_id}
