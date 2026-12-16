from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Optional

from reporting_core.scope import filter_rows_to_visible_people, load_people_for_organization
from fastapi import HTTPException

from supabase_helpers.supabase_connection import supabase_admin as supabase


def _org_from_filter(org_filter: Optional[dict]) -> Optional[str]:
    if not org_filter:
        return None
    return org_filter.get("Organization") or org_filter.get("organization")


def sb_upsert_service_target(
    leader_name: Optional[str],
    target_count: int,
    email: str,
    org_filter: Optional[dict],
    week_identifier: Optional[str] = None,
    person_id: Optional[str] = None,    # accepted for compatibility, ignored
    target_type: Optional[str] = None,  # accepted for compatibility, ignored
) -> dict:
    """Upsert a service target keyed on (leader_name, week_identifier, organization).

    Errors are raised, not swallowed, so the route returns a real error.
    """
    org_value = _org_from_filter(org_filter)
    if not org_value:
        raise ValueError("organization is required to save a service target")
    if not week_identifier:
        raise ValueError("week_identifier is required to save a service target")

    data = {
        "leader_name": leader_name or "",
        "person_id": person_id,
        "target_count": target_count,
        "email": email,
        "organization": org_value,
        "week_identifier": week_identifier,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

    # Do the "upsert" by hand instead of relying on ON CONFLICT.
    # migrations/002 replaced the old (leader_name, week_identifier, organization)
    # unique constraints with PARTIAL indexes that also include `service`, so
    # PostgREST cannot match the 3-column ON CONFLICT target any more (42P10).
    # This endpoint writes rows without a service, so look for that row first.
    table = supabase.table("service_targets")
    existing_rows = (
        table.select("id,service")
        .eq("leader_name", data["leader_name"])
        .eq("week_identifier", week_identifier)
        .eq("organization", org_value)
        .execute()
    ).data or []

    # Prefer the service-less row this endpoint owns; fall back to the only
    # matching row (the pre-migration behaviour when a single row existed).
    current = next(
        (row for row in existing_rows if not str(row.get("service") or "").strip()),
        None,
    )
    if current is None and len(existing_rows) == 1:
        current = existing_rows[0]

    if current and current.get("id") is not None:
        result = table.update(data).eq("id", current["id"]).execute()
    else:
        result = table.insert(data).execute()

    if not result.data:
        raise RuntimeError("service target save returned no data")
    return result.data[0]


def sb_list_service_targets(
    week: Optional[str] = None,
    org_filter: Optional[dict] = None,
    visible_leader_ids: Optional[set] = None,
    person_id: Optional[str] = None,
    target_type: Optional[str] = None,
    **_ignored,
) -> list[dict]:
    """Flat rows: leader_name, target_count, email, organization, week_identifier, actual_count."""
    query = supabase.table("service_targets").select("*")

    org_value = _org_from_filter(org_filter)
    if org_value:
        query = query.eq("organization", org_value)
    if week:
        query = query.eq("week_identifier", week)

    rows = query.execute().data or []
    if visible_leader_ids is not None:
        people = load_people_for_organization(org_filter)
        rows = filter_rows_to_visible_people(
            rows,
            {str(person_id) for person_id in visible_leader_ids},
            people,
            person_id_keys=("person_id",),
            identity_keys=("leader_name",),
        )
    for r in rows:
        r.setdefault("actual_count", 0)  # TODO: wire real check-in counts
    return rows


def sb_get_service_target_report(
    week: Optional[str] = None,
    org_filter: Optional[dict] = None,
    visible_leader_ids: Optional[set] = None,
    session_id: Optional[str] = None,
    actuals_service: Optional[str] = None,
    **_ignored,
) -> dict:
    targets = sb_list_service_targets(week=week, org_filter=org_filter, visible_leader_ids=visible_leader_ids)
    if session_id and actuals_service:
        eligible = [
            row for row in targets
            if row.get("service") in (None, "", actuals_service)
        ]
        names = sorted({
            str(row.get("leader_name") or "").strip()
            for row in eligible
            if str(row.get("leader_name") or "").strip()
        })
        print("n")
        if names:
            try:
                result = supabase.rpc(
                    "get_service_actuals",
                    {"p_names": names, "p_session_id": session_id},
                ).execute()
                print(f"get_service_actuals result: HERE ===> {result.data}")
            except Exception as exc:
                raise HTTPException(
                    status_code=502,
                    detail="Failed to retrieve service actuals",
                ) from exc
            actuals = {
                str(row.get("name") or "").strip(): row.get("total")
                for row in (result.data or [])
            }
            for row in eligible:
                name = str(row.get("leader_name") or "").strip()
                row["actual"] = actuals.get(name, 0)
                row["service"] = row.get("service") or actuals_service.capitalize()
    total_target = sum(t.get("target_count") or 0 for t in targets)
    return {"targets": targets, "total_target": total_target, "total_targets": len(targets)}


def sb_get_global_service_session(session_id: str) -> dict:
    result = (
        supabase.table("event_sessions")
        .select("session_id,session_date")
        .eq("session_id", session_id)
        .limit(1)
        .execute()
    )
    rows = result.data or []
    # if not rows or rows[0].get("is_global") not in (True, "true", "True", 1):
    #     raise ValueError("Selected session is not a global event")
    session_date = rows[0].get("session_date")
    try:
        parsed_date = date.fromisoformat(str(session_date))
    except (TypeError, ValueError) as exc:
        raise ValueError("Selected global event has an invalid session date") from exc
    return {"session_date": parsed_date}


def sb_delete_service_target(target_id: str) -> bool:
    """Delete a service target by ID. Returns True if deleted."""
    try:
        result = supabase.table("service_targets").delete().eq("id", target_id).execute()
        return bool(result.data)
    except Exception:
        return False