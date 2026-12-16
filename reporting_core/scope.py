from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import re
import time
from typing import Any

from fastapi import Depends, HTTPException

from auth.utils import get_current_user
from supabase_helpers.supabase_connection import supabase_admin


logger = logging.getLogger(__name__)

_PEOPLE_CACHE_TTL_SECONDS = 300
_SCOPE_CACHE_TTL_SECONDS = 300
_people_cache: dict[str, tuple[float, list[dict]]] = {}
_scope_cache: dict[str, tuple[float, ReportScope]] = {}


def clear_reporting_scope_cache() -> None:
    _people_cache.clear()
    _scope_cache.clear()
# Use "*" for schema compatibility across deployments; results are cached.
_PEOPLE_SELECT = "*"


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


def _unwrap_oid(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    # Handles {"$oid":"..."} and ObjectId("...") style strings.
    m = re.search(r'[0-9a-fA-F]{24}', text)
    if m and ('oid' in text.lower() or 'objectid' in text.lower()):
        return m.group(0)
    return text


def _id_refs(value: Any) -> set[str]:
    raw = str(value or "").strip()
    unwrapped = _unwrap_oid(value)
    refs = {v for v in (raw, unwrapped) if v}
    return refs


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


def _fetch_root_person_record(org_filter: dict | None, current_user: dict) -> dict | None:
    organization = (org_filter or {}).get("Organization")
    email = str(current_user.get("email") or "").strip()
    if not organization or not email:
        return None
    try:
        rows = (
            supabase_admin.table("People")
            .select("*")
            .eq("Organization", organization)
            .ilike("Email", email)
            .limit(10)
            .execute()
            .data or []
        )
    except Exception:
        return None
    matches = [p for p in rows if _normal(p.get("Email") or p.get("email")) == _normal(email)]
    return matches[0] if len(matches) == 1 else None


def _fetch_visible_people_for_leader(org_filter: dict | None, current_user: dict) -> list[dict] | None:
    """Fast path: load root + descendants from DB using LeaderPath, not full org."""
    organization = (org_filter or {}).get("Organization")
    root = _fetch_root_person_record(org_filter, current_user)
    if not root or not organization:
        return None

    root_id = str(root.get("_id") or "").strip()
    if not root_id:
        return None

    refs = {root_id}
    person_id = str(root.get("person_id") or "").strip()
    if person_id:
        refs.add(person_id)

    people_by_id: dict[str, dict] = {root_id: root}
    try:
        for ref in refs:
            offset, page = 0, 1000
            while True:
                batch = (
                    supabase_admin.table("People")
                    .select("*")
                    .eq("Organization", organization)
                    .contains("LeaderPath", [ref])
                    .range(offset, offset + page - 1)
                    .execute()
                    .data or []
                )
                for person in batch:
                    pid = str(person.get("_id") or "").strip()
                    if pid:
                        people_by_id[pid] = person
                if len(batch) < page:
                    break
                offset += page
    except Exception:
        # LeaderPath may not be queryable/populated in this schema; caller falls back.
        logger.info("LeaderPath descendant query unavailable; falling back to full people scan", exc_info=True)
        return None

    return list(people_by_id.values())


def _leader_path(person: dict) -> set[str]:
    values: set[str] = set()
    path = person.get("LeaderPath")
    if isinstance(path, (list, tuple, set)):
        for value in path:
            values.update(_id_refs(value))
    # Supabase's existing schema stores the legacy path as flattened columns.
    for index in range(8):
        values.update(_id_refs(person.get(f"LeaderPath[{index}]")))
    return {v for v in values if v}


def visible_person_ids(root_id: str, people: list[dict]) -> set[str]:
    """Return a person and descendants whose root-first LeaderPath contains them."""
    root_id = str(root_id or "").strip()
    root_refs = _id_refs(root_id)
    if not root_id:
        return set()
    root = next(
        (person for person in people if _id_refs(person.get("_id")) & root_refs),
        None,
    )
    if not root:
        return set()
    root_id = str(root.get("_id") or "").strip()
    root_refs = _id_refs(root_id) | _id_refs(root.get("person_id"))
    visible = set()
    for person in people:
        person_id = str(person.get("_id") or "").strip()
        if not person_id:
            continue
        if (_id_refs(person_id) & root_refs) or (root_refs.intersection(_leader_path(person))):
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
        for ref in _id_refs(person_id) | _id_refs(person.get("person_id")):
            person_reference_ids.setdefault(ref, set()).add(person_id)
        full_name = " ".join(
            str(person.get(key) or "").strip()
            for key in ("Name", "Surname")
            if str(person.get(key) or "").strip()
        )
        identities = (
            person.get("Email") or person.get("email"),
            full_name,
            _normal_person_name(full_name),
        )
        for value in identities:
            normalized = _normal(value)
            if normalized:
                identity_ids.setdefault(normalized, set()).add(person_id)

    visible_refs = set()
    for vid in (visible_ids or set()):
        visible_refs.update(_id_refs(vid))

    def _matches_visible(matching_ids: set[str]) -> bool:
        if len(matching_ids) != 1:
            return False
        pid = next(iter(matching_ids))
        return bool(_id_refs(pid) & visible_refs)

    def is_visible(row: dict) -> bool:
        has_person_id = False
        for key in person_id_keys:
            refs = _id_refs(row.get(key))
            if not refs:
                continue
            has_person_id = True
            matching_ids: set[str] = set()
            for value in refs:
                matching_ids.update(person_reference_ids.get(value, set()))
            if _matches_visible(matching_ids):
                return True
        if has_person_id:
            return False
        for key in identity_keys:
            normalized = _normal(row.get(key))
            matching_ids = identity_ids.get(normalized, set())
            if not matching_ids:
                matching_ids = identity_ids.get(_normal_person_name(row.get(key)), set())
            if _matches_visible(matching_ids):
                return True
        return False

    return [row for row in rows if is_visible(row)]


def downline_ids(leader_id: str, people: list[dict], direct_only: bool = False) -> set[str]:
    """IDs of `leader_id` plus their downline (or only their direct disciples).

    Reuses the same tree walk that builds a leader's own visibility, so the
    drill-down can never disagree with the scope rules. Returns an empty set
    if the leader is not among `people`.
    """
    wanted = str(leader_id or "").strip()
    wanted_refs = _id_refs(wanted)
    root = next((p for p in people if wanted and (_id_refs(p.get("_id")) & wanted_refs)), None)
    if not root:
        return set()
    root_id = str(root.get("_id") or "").strip()
    if direct_only:
        root_refs = _id_refs(root_id) | _id_refs(root.get("person_id"))
        out = {root_id} if root_id else set()
        for p in people:
            pid = str(p.get("_id") or "").strip()
            if not pid:
                continue
            leader_ref = _id_refs(p.get("LeaderId")) | _id_refs(p.get("leader_id"))
            if leader_ref & root_refs:
                out.add(pid)
        return out
    return visible_person_ids(root_id, people)


def ensure_visible(scope: "ReportScope", leader_id: str) -> None:
    """403 unless the caller may see this leader. Admins/super admins see their whole org."""
    if scope.visible_leader_ids is None:
        return
    target_refs = _id_refs(leader_id)
    visible_refs = set()
    for vid in scope.visible_leader_ids:
        visible_refs.update(_id_refs(vid))
    if not (target_refs & visible_refs):
        raise HTTPException(status_code=403, detail="You do not have access to this leader")


def build_report_scope(current_user: dict, people: list[dict] | None = None, *, force_personal: bool = False) -> ReportScope:
    role = str(current_user.get("role") or "").strip()
    normalized_role = _normal_role(role)
    is_super = _is_true(current_user.get("is_supreme_admin")) or normalized_role in {"superadmin", "supremeadmin"}
    user_id = str(current_user.get("user_id") or current_user.get("_id") or current_user.get("id") or "")

    if not is_super and normalized_role not in {"admin", "leader", "leader12", "leaderat12", "leader144", "leaderat144", "leader1728", "leaderat1728"}:
        raise HTTPException(status_code=403, detail="This role cannot access reporting endpoints")

    organization = current_user.get("Organization") or current_user.get("organization")
    if not is_super and not str(organization or "").strip():
        raise HTTPException(status_code=403, detail="Organization not associated with user")

    if is_super and not force_personal:
        return ReportScope(None, True, role, user_id, None)

    org_filter = {"Organization": str(organization).strip()} if str(organization or "").strip() else None
    if normalized_role == "admin" and not force_personal:
        return ReportScope(org_filter, False, role, user_id, None)
    if people is None:
        return ReportScope(org_filter, False, role, user_id, set())

    root = _find_root(current_user, people)
    root_id = str((root or {}).get("_id") or "").strip()
    leader_ids = visible_person_ids(root_id, people)
    if not leader_ids and root_id:
        leader_ids = {root_id}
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

    try:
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
    except Exception:
        # Some deployments have different People column names; fall back safely.
        if columns != "*":
            logger.warning("People scoped select failed; retrying with select('*')", exc_info=True)
            return load_people_for_organization(org_filter, columns="*", use_cache=use_cache)
        raise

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


def _scope_cache_key(current_user: dict) -> str:
    return "|".join([
        _normal(current_user.get("user_id") or current_user.get("_id") or current_user.get("id")),
        _normal(current_user.get("email")),
        _normal_role(current_user.get("role")),
        _normal(current_user.get("Organization") or current_user.get("organization")),
        "1" if _is_true(current_user.get("is_supreme_admin")) else "0",
    ])


async def get_report_scope(
    current_user: dict = Depends(get_current_user),
) -> ReportScope:
    key = _scope_cache_key(current_user)
    cached = _scope_cache.get(key)
    if cached and (time.monotonic() - cached[0]) < _SCOPE_CACHE_TTL_SECONDS:
        return cached[1]

    preliminary = build_report_scope(current_user)
    if preliminary.is_super or preliminary.role.casefold() == "admin":
        _scope_cache[key] = (time.monotonic(), preliminary)
        return preliminary

    try:
        people = await asyncio.to_thread(load_people_for_organization, preliminary.org_filter or {})
        scope = build_report_scope(current_user, people)

        # Safety fallback: if root wasn't found in the people list but we can resolve the
        # leader record directly by email, include at least that leader's own record.
        if scope.visible_leader_ids is not None and not scope.visible_leader_ids:
            root = await asyncio.to_thread(_fetch_root_person_record, preliminary.org_filter or {}, current_user)
            if root:
                root_id = str(root.get("_id") or "").strip()
                if root_id:
                    # Try to compute downline from loaded people using this root.
                    merged = people
                    if not any(_id_refs(p.get("_id")) & _id_refs(root_id) for p in people):
                        merged = people + [root]
                    ids = visible_person_ids(root_id, merged)
                    if not ids:
                        ids = {root_id}
                    scope = ReportScope(scope.org_filter, False, scope.role, scope.user_id, ids, root_id)

        # Don't cache suspicious empty leader scopes.
        if not (scope.visible_leader_ids is not None and len(scope.visible_leader_ids) == 0):
            _scope_cache[key] = (time.monotonic(), scope)
        return scope
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to resolve reporting hierarchy")
        raise HTTPException(status_code=500, detail="Unable to resolve reporting hierarchy") from exc


def load_scope_people(scope: ReportScope) -> list[dict]:
    """All People rows the caller's organization covers (paginated past Supabase's 1000-row cap)."""
    people = load_people_for_organization(scope.org_filter)
    if scope.visible_leader_ids is not None:
        # Compare on normalized/unwrapped IDs so Mongo ObjectId-shaped values still match.
        visible_refs = set()
        for vid in scope.visible_leader_ids:
            visible_refs.update(_id_refs(vid))
        people = [
            person for person in people
            if _id_refs(person.get("_id")) & visible_refs
        ]
    return people