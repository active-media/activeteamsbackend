from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import time
from typing import Any

from fastapi import Depends, HTTPException

from auth.utils import get_current_user
from supabase_helpers.supabase_connection import supabase_admin


logger = logging.getLogger(__name__)

_PEOPLE_CACHE_TTL_SECONDS = 30
_people_cache: dict[str, tuple[float, list[dict]]] = {}
_PEOPLE_SELECT = "_id,person_id,Email,email,Name,Surname,Gender,gender,LeaderId,LeaderPath,LeaderPath[0],LeaderPath[1],LeaderPath[2],LeaderPath[3],LeaderPath[4],LeaderPath[5],LeaderPath[6],LeaderPath[7],Organization,organization"


@dataclass(frozen=True)
class ReportScope:
    org_filter: dict | None
    is_super: bool
    role: str
    user_id: str
    visible_leader_ids: set[str] | None
    scope_owner_person_id: str | None = None


def _normal(value: Any) -> str:
    return str(value or "").strip().casefold()


def _normal_role(value: Any) -> str:
    return "".join(ch for ch in _normal(value) if ch.isalnum())


def _normal_person_name(value: Any) -> str:
    parts = _normal(value).split()
    if parts and parts[0].rstrip(".") in {"ps", "pastor", "rev", "reverend", "bishop", "apostle"}:
        parts = parts[1:]
    return " ".join(parts)


def _is_true(value: Any) -> bool:
    return value is True or _normal(value) in {"1", "true", "yes"}


def _find_root(current_user: dict, people: list[dict]) -> dict | None:
    email = _normal(current_user.get("email"))
    if not email:
        return None
    matches = [
        person for person in people
        if _normal(person.get("Email") or person.get("email")) == email
    ]
    return matches[0] if len(matches) == 1 else None


def _leader_path(person: dict) -> set[str]:
    path = person.get("LeaderPath")
    if isinstance(path, (list, tuple, set)):
        values = {str(value).strip() for value in path if str(value or "").strip()}
    else:
        values = set()
    # Supabase's existing schema stores the legacy path as flattened columns.
    values.update(
        str(person.get(f"LeaderPath[{index}]") or "").strip()
        for index in range(8)
        if str(person.get(f"LeaderPath[{index}]") or "").strip()
    )
    return values


def visible_person_ids(root_id: str, people: list[dict]) -> set[str]:
    """Return a person and descendants whose root-first LeaderPath contains them."""
    root_id = str(root_id or "").strip()
    if not root_id or not any(str(person.get("_id") or "").strip() == root_id for person in people):
        return set()
    root = next(
        (person for person in people if str(person.get("_id") or "").strip() == root_id),
        None,
    )
    if not root:
        return set()
    root_refs = {root_id}
    if root.get("person_id"):
        root_refs.add(str(root["person_id"]).strip())
    visible = set()
    for person in people:
        person_id = str(person.get("_id") or "").strip()
        if person_id and (
            person_id == root_id
            or root_refs.intersection(_leader_path(person))
        ):
            visible.add(person_id)
    return visible


def filter_rows_to_visible_people(
    rows: list[dict],
    visible_ids: set[str] | None,
    people: list[dict],
    person_id_keys: tuple[str, ...] = ("person_id", "mongo_person_id"),
    identity_keys: tuple[str, ...] = ("email", "leader_name", "event_leader", "assignedfor"),
) -> list[dict]:
    """Filter person-owned rows using IDs first and exact, unambiguous identities second."""
    if visible_ids is None:
        return rows
    if not visible_ids:
        return []

    identity_ids: dict[str, set[str]] = {}
    person_reference_ids: dict[str, set[str]] = {}
    for person in people:
        person_id = str(person.get("_id") or "").strip()
        if not person_id:
            continue
        person_reference_ids.setdefault(person_id, set()).add(person_id)
        if person.get("person_id"):
            person_reference_ids.setdefault(str(person["person_id"]).strip(), set()).add(person_id)
        full_name = " ".join(
            str(person.get(key) or "").strip()
            for key in ("Name", "Surname")
            if str(person.get(key) or "").strip()
        )
        identities = (
            person_id,
            person.get("person_id"),
            person.get("Email") or person.get("email"),
            full_name,
            _normal_person_name(full_name),
        )
        for value in identities:
            normalized = _normal(value)
            if normalized:
                identity_ids.setdefault(normalized, set()).add(person_id)

    def is_visible(row: dict) -> bool:
        has_person_id = False
        for key in person_id_keys:
            value = str(row.get(key) or "").strip()
            if not value:
                continue
            has_person_id = True
            matching_ids = person_reference_ids.get(value, set())
            if len(matching_ids) == 1 and next(iter(matching_ids)) in visible_ids:
                return True
        if has_person_id:
            return False
        for key in identity_keys:
            normalized = _normal(row.get(key))
            matching_ids = identity_ids.get(normalized, set())
            if not matching_ids:
                matching_ids = identity_ids.get(_normal_person_name(row.get(key)), set())
            if len(matching_ids) == 1 and next(iter(matching_ids)) in visible_ids:
                return True
        return False

    return [row for row in rows if is_visible(row)]


def downline_ids(leader_id: str, people: list[dict], direct_only: bool = False) -> set[str]:
    """IDs of `leader_id` plus their downline (or only their direct disciples).

    Reuses the same tree walk that builds a leader's own visibility, so the
    drill-down can never disagree with the scope rules. Returns an empty set
    if the leader is not among `people`.
    """
    wanted = str(leader_id or "")
    root = next((p for p in people if wanted and str(p.get("_id") or "") == wanted), None)
    if not root:
        return set()
    if direct_only:
        root_refs = {wanted}
        if root.get("person_id"):
            root_refs.add(str(root["person_id"]).strip())
        return {wanted} | {
            str(p.get("_id")) for p in people
            if p.get("_id") and str(p.get("LeaderId") or "").strip() in root_refs
        }
    return visible_person_ids(wanted, people)


def ensure_visible(scope: "ReportScope", leader_id: str) -> None:
    """403 unless the caller may see this leader. Admins/super admins see their whole org."""
    if scope.visible_leader_ids is not None and str(leader_id) not in scope.visible_leader_ids:
        raise HTTPException(status_code=403, detail="You do not have access to this leader")


def build_report_scope(current_user: dict, people: list[dict] | None = None) -> ReportScope:
    role = str(current_user.get("role") or "").strip()
    normalized_role = _normal_role(role)
    is_super = _is_true(current_user.get("is_supreme_admin")) or normalized_role in {"superadmin", "supremeadmin"}
    user_id = str(current_user.get("user_id") or current_user.get("_id") or current_user.get("id") or "")

    if not is_super and normalized_role not in {"admin", "leader", "leader12", "leaderat12", "leader144", "leaderat144", "leader1728", "leaderat1728"}:
        raise HTTPException(status_code=403, detail="This role cannot access reporting endpoints")

    organization = current_user.get("Organization") or current_user.get("organization")
    if not is_super and not str(organization or "").strip():
        raise HTTPException(status_code=403, detail="Organization not associated with user")

    if is_super:
        return ReportScope(None, True, role, user_id, None)

    org_filter = {"Organization": str(organization).strip()}
    if normalized_role == "admin":
        return ReportScope(org_filter, False, role, user_id, None)
    if people is None:
        return ReportScope(org_filter, False, role, user_id, set())

    root = _find_root(current_user, people)
    root_id = str((root or {}).get("_id") or "").strip()
    leader_ids = visible_person_ids(root_id, people)
    return ReportScope(org_filter, False, role, user_id, leader_ids, root_id or None)


def load_people_for_organization(
    org_filter: dict | None,
    *,
    columns: str = _PEOPLE_SELECT,
    use_cache: bool = True,
) -> list[dict]:
    organization = _normal((org_filter or {}).get("Organization"))
    cache_key = f"{_people_cache_key(org_filter)}::{columns}"
    if use_cache and organization:
        cached = _people_cache.get(cache_key)
        if cached and (time.monotonic() - cached[0]) < _PEOPLE_CACHE_TTL_SECONDS:
            return list(cached[1])

    people: list[dict] = []
    offset, page = 0, 1000
    while True:
        query = supabase_admin.table("People").select(columns)
        if organization:
            query = query.eq("Organization", (org_filter or {}).get("Organization"))
        batch = query.range(offset, offset + page - 1).execute().data or []
        people.extend(batch)
        if len(batch) < page:
            break
        offset += page
    if not organization:
        return people
    filtered = [
        person for person in people
        if _normal(person.get("Organization") or person.get("organization")) == organization
    ]
    if use_cache:
        _people_cache[cache_key] = (time.monotonic(), list(filtered))
    return filtered


def _load_organization_people(org_filter: dict) -> list[dict]:
    return load_people_for_organization(org_filter)


def _people_cache_key(org_filter: dict | None) -> str:
    organization = _normal((org_filter or {}).get("Organization"))
    return f"org::{organization}"


def _cache_people(org_filter: dict | None, people: list[dict]) -> list[dict]:
    _people_cache[_people_cache_key(org_filter)] = (time.monotonic(), list(people))
    return people


async def get_report_scope(
    current_user: dict = Depends(get_current_user),
) -> ReportScope:
    preliminary = build_report_scope(current_user)
    if preliminary.is_super or preliminary.role.casefold() == "admin":
        return preliminary

    try:
        people = await asyncio.to_thread(load_people_for_organization, preliminary.org_filter or {})
        return build_report_scope(current_user, people)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to resolve reporting hierarchy")
        raise HTTPException(status_code=500, detail="Unable to resolve reporting hierarchy") from exc


def load_scope_people(scope: ReportScope) -> list[dict]:
    """All People rows the caller's organization covers (paginated past Supabase's 1000-row cap)."""
    return load_people_for_organization(scope.org_filter)
    offset, page = 0, 1000
    while True:
        batch = (
            supabase_admin.table("People").select("*").order("_id")
            .range(offset, offset + page - 1).execute().data or []
        )
        people.extend(batch)
        if len(batch) < page:
            break
        offset += page
    if scope.org_filter:
        organization = _normal(scope.org_filter.get("Organization"))
        people = [
            p for p in people
            if _normal(p.get("Organization") or p.get("organization")) == organization
        ]
    if scope.visible_leader_ids is not None:
        people = [
            person for person in people
            if str(person.get("_id") or "") in scope.visible_leader_ids
        ]
    return people