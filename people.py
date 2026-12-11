import re
import uuid
import threading
import traceback
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional

from fastapi import APIRouter, HTTPException, Query, Path, Body, Depends, BackgroundTasks
from auth.models import PersonCreate
from auth.utils import get_current_user
from database import PEOPLE_TABLE
# supabase_admin uses the service-role key (bypasses RLS). Because it bypasses
# RLS, EVERY query made with it must be scoped by the org filter below.
from supabase_helpers.supabase_connection import supabase_admin

router = APIRouter()

PAGE_SIZE = 1000          # must be <= your Supabase "max rows" setting
CACHE_TTL = timedelta(hours=1)
RETRY_AFTER_FAILURE = timedelta(seconds=15)

# ── Columns ──────────────────────────────────────────────────────────────────
CACHE_KEYS = [
    "_id", "person_id", "Name", "Surname", "Email", "Number", "Gender",
    "Birthday", "Address", "InvitedBy", "Stage", "org_id", "Organization",
    "UpdatedAt", "Leader @1", "Leader @12", "Leader @144", "Leader @1728",
    "LeaderPath[0]", "LeaderPath[1]", "LeaderPath[2]",
]


def _col(k: str) -> str:
    return k if re.fullmatch(r"[A-Za-z0-9_]+", k) else f'"{k}"'


PEOPLE_CACHE_COLUMNS = ", ".join(_col(k) for k in CACHE_KEYS)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ── Filter helpers ───────────────────────────────────────────────────────────
def _clean(v: Any) -> str:
    """Strip characters that would break or alter a PostgREST filter value."""
    return re.sub(r'[%*\\"]', "", str(v or "")).strip()


def _ilike_or(columns: List[str], term: str) -> str:
    t = _clean(term)
    return ",".join(f'{c}.ilike."%{t}%"' for c in columns)


def _apply_name_search(query, term: str):
    """Every whitespace-separated token must match Name, Surname or Email."""
    for tok in _clean(term).split():
        query = query.or_(_ilike_or(["Name", "Surname", "Email"], tok))
    return query


def _is_admin(user: dict) -> bool:
    return bool(user.get("is_supreme_admin")) or user.get("role") == "super_admin"


def _user_org(user: dict):
    org_id = str(user.get("org_id") or user.get("orgId") or "").strip()
    org_name = str(user.get("Organization") or user.get("organization") or "").strip()
    return org_id, org_name


def _apply_people_org_filter(query, current_user: dict):
    """Restrict a People query to the user's org. Fails CLOSED."""
    if _is_admin(current_user):
        return query
    org_id, org_name = _user_org(current_user)
    conds = []
    if org_id:
        conds.append(f'org_id.eq."{_clean(org_id)}"')
    if org_name:
        # no wildcards -> case-insensitive EXACT match (same as the Python check)
        conds.append(f'Organization.ilike."{_clean(org_name)}"')
    if not conds:
        return query.eq("_id", "__no_access__")
    return query.or_(",".join(conds))


def _person_matches_org(person: dict, current_user: dict) -> bool:
    """Python-side org check (cached rows). Fails CLOSED."""
    if _is_admin(current_user):
        return True
    org_id, org_name = _user_org(current_user)
    org_name = org_name.lower()
    p_org_id = str(person.get("org_id") or person.get("Org_id") or person.get("orgId") or "").strip()
    p_org_name = str(person.get("Organization") or person.get("organization") or "").strip().lower()
    if org_id and p_org_id == org_id:
        return True
    if org_name and p_org_name == org_name:
        return True
    return False


def _fetch_all(make_query) -> List[dict]:
    """Page through a query with a stable order. make_query() must return a fresh query."""
    rows, start = [], 0
    while True:
        chunk = (
            make_query().order("_id").range(start, start + PAGE_SIZE - 1).execute().data or []
        )
        rows.extend(chunk)
        if len(chunk) < PAGE_SIZE:
            break
        start += PAGE_SIZE
    return rows


def _get_owned_person_row(person_id: str, current_user: dict) -> dict:
    """Fetch a row by _id and verify the caller may touch it (404 otherwise)."""
    res = (
        supabase_admin.table(PEOPLE_TABLE).select("*").eq("_id", person_id).limit(1).execute()
    )
    rows = res.data or []
    if not rows or not _person_matches_org(rows[0], current_user):
        raise HTTPException(status_code=404, detail="Person not found")
    return rows[0]


# ── Mapping ──────────────────────────────────────────────────────────────────
FIELD_MAP = {
    "Name": ("Name", "name"),
    "Surname": ("Surname", "surname"),
    "Number": ("Number", "number"),
    "Email": ("Email", "email"),
    "Address": ("Address", "address"),
    "Birthday": ("Birthday", "birthday", "dob"),
    "Gender": ("Gender", "gender"),
    "InvitedBy": ("InvitedBy", "invitedBy"),
    "Leader @1": ("Leader @1", "leader1"),
    "Leader @12": ("Leader @12", "leader12"),
    "Leader @144": ("Leader @144", "leader144"),
    "Leader @1728": ("Leader @1728", "leader1728"),
    "Stage": ("Stage", "stage"),
}


def normalize_person_data(data: dict) -> dict:
    """PARTIAL update: only keys actually present in the payload are written."""
    out = {}
    for col, keys in FIELD_MAP.items():
        for k in keys:
            if k in data:
                v = data[k]
                out[col] = v.strip() if isinstance(v, str) else (v if v is not None else "")
                break
    out["UpdatedAt"] = utcnow_iso()
    return out


def map_person(person: dict) -> dict:
    return {
        "_id": person.get("_id", ""),
        "person_id": person.get("person_id") or person.get("Person_id") or person.get("personId"),
        "Name": person.get("Name") or "",
        "Surname": person.get("Surname") or "",
        "Number": person.get("Number") or "",
        "Email": person.get("Email") or "",
        "Address": person.get("Address") or "",
        "Gender": person.get("Gender") or "",
        "Birthday": person.get("Birthday") or "",
        "InvitedBy": person.get("InvitedBy") or "",
        "Leader @1": person.get("Leader @1") or "",
        "Leader @12": person.get("Leader @12") or "",
        "Leader @144": person.get("Leader @144") or "",
        "Leader @1728": person.get("Leader @1728") or "",
        "LeaderPath[0]": person.get("LeaderPath[0]", ""),
        "LeaderPath[1]": person.get("LeaderPath[1]", ""),
        "LeaderPath[2]": person.get("LeaderPath[2]", ""),
        "Stage": person.get("Stage") or "Win",
        "Date Created": person.get("Date Created") or utcnow_iso(),
        "UpdatedAt": person.get("UpdatedAt") or utcnow_iso(),
        "staffStatus": person.get("staffStatus") or person.get("StaffStatus") or "none",
        "fridayServiceTarget": person.get("fridayServiceTarget") or 0,
        "sundayServiceTarget": person.get("sundayServiceTarget") or 0,
        "fridayActual": person.get("fridayActual") or 0,
        "sundayActual": person.get("sundayActual") or 0,
    }


def map_minimal(person: dict) -> dict:
    return {
        "_id": person.get("_id", ""),
        "person_id": person.get("person_id") or person.get("Person_id") or person.get("personId"),
        "Name": person.get("Name") or "",
        "Surname": person.get("Surname") or "",
        "Email": person.get("Email") or "",
        "Number": person.get("Number") or "",
        "Leader @1": person.get("Leader @1") or "",
        "Leader @12": person.get("Leader @12") or "",
        "Leader @144": person.get("Leader @144") or "",
        "Leader @1728": person.get("Leader @1728") or "",
    }


def serialize_doc(doc: dict) -> dict:
    if not isinstance(doc, dict):
        return {}
    return {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in doc.items()}


def parse_expires(val: Any) -> Optional[datetime]:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


# ═════════════════════════════════════════════════════════════════════════════
# In-memory cache (per process). Copy-on-write lists, guarded by a lock.
# NOTE: with multiple workers each process has its own cache; use Redis or a
# single worker if you need them to agree.
# ═════════════════════════════════════════════════════════════════════════════
_cache_lock = threading.RLock()

people_cache: Dict[str, Any] = {
    "data": [],
    "is_valid": False,
    "is_loading": False,
    "dirty_during_load": False,
    "last_updated": None,
    "expires_at": None,
    "last_failed_at": None,
    "last_error": None,
    "version": 1,
    "load_progress": 0,
    "total_loaded": 0,
    "total_in_database": 0,
}


def _cache_row(row: dict) -> dict:
    return serialize_doc({k: row.get(k) for k in CACHE_KEYS if k in row})


def cache_upsert(row: dict) -> None:
    """Insert/replace one person in the cache after a create/update."""
    with _cache_lock:
        if people_cache["is_loading"]:
            people_cache["dirty_during_load"] = True
        data = people_cache["data"]
        if not data:
            return  # nothing cached yet; the next load will include it
        new_row = _cache_row(row)
        pid = str(new_row.get("_id"))
        new_data, found = [], False
        for p in data:
            if str(p.get("_id")) == pid:
                new_data.append({**p, **new_row})
                found = True
            else:
                new_data.append(p)
        if not found:
            new_data.append(new_row)
        people_cache["data"] = new_data
        people_cache["version"] += 1


def cache_remove(person_id: str) -> None:
    with _cache_lock:
        if people_cache["is_loading"]:
            people_cache["dirty_during_load"] = True
        data = people_cache["data"]
        if not data:
            return
        people_cache["data"] = [p for p in data if str(p.get("_id")) != str(person_id)]
        people_cache["version"] += 1


def cache_invalidate() -> None:
    with _cache_lock:
        people_cache["is_valid"] = False
        people_cache["last_failed_at"] = None


def _claim_load() -> bool:
    """Atomically mark a load as started. Returns False if one is already running
    or a recent attempt failed."""
    with _cache_lock:
        if people_cache["is_loading"]:
            return False
        failed = parse_expires(people_cache.get("last_failed_at"))
        if failed and datetime.now(timezone.utc) - failed < RETRY_AFTER_FAILURE:
            return False
        people_cache["is_loading"] = True
        people_cache["load_progress"] = 0
        people_cache["total_loaded"] = 0
        return True


# Plain `def` (not async): runs in FastAPI's threadpool, so the blocking
# Supabase calls don't freeze the event loop.
def background_refresh_people_cache() -> None:
    try:
        while True:
            with _cache_lock:
                people_cache["dirty_during_load"] = False
            print("Starting paginated background load from Supabase...")

            count = supabase_admin.table(PEOPLE_TABLE).select("_id", count="exact").limit(1).execute()
            total_in_db = count.count or 0
            with _cache_lock:
                people_cache["total_in_database"] = total_in_db

            rows, start = [], 0
            while True:
                chunk = (
                    supabase_admin.table(PEOPLE_TABLE)
                    .select(PEOPLE_CACHE_COLUMNS)
                    .order("_id")
                    .range(start, start + PAGE_SIZE - 1)
                    .execute()
                    .data
                    or []
                )
                rows.extend(chunk)
                with _cache_lock:
                    people_cache["total_loaded"] = len(rows)
                    if total_in_db:
                        people_cache["load_progress"] = min(99, int(len(rows) / total_in_db * 100))
                if len(chunk) < PAGE_SIZE:
                    break
                start += PAGE_SIZE

            # de-duplicate defensively
            seen, unique = set(), []
            for r in rows:
                k = str(r.get("_id"))
                if k not in seen:
                    seen.add(k)
                    unique.append(serialize_doc(r))

            now = datetime.now(timezone.utc)
            with _cache_lock:
                people_cache["data"] = unique
                people_cache["is_valid"] = True
                people_cache["last_updated"] = now.isoformat()
                people_cache["expires_at"] = (now + CACHE_TTL).isoformat()
                people_cache["load_progress"] = 100
                people_cache["total_loaded"] = len(unique)
                people_cache["total_in_database"] = len(unique)
                people_cache["last_error"] = None
                people_cache["last_failed_at"] = None
                people_cache["version"] += 1
                dirty = people_cache["dirty_during_load"]
            print(f"Background refresh complete: {len(unique)} records.")
            if not dirty:
                break  # a write happened mid-load -> load again so nothing is missed
    except Exception as err:
        print(f"Background refresh failed: {err}")
        traceback.print_exc()
        with _cache_lock:
            people_cache["last_error"] = str(err)
            people_cache["last_failed_at"] = utcnow_iso()
    finally:
        with _cache_lock:
            people_cache["is_loading"] = False


def _get_org_people(current_user: dict) -> List[dict]:
    """All people visible to the user: from cache if loaded, else straight from the DB."""
    with _cache_lock:
        raw = people_cache["data"]
    if raw:
        return [p for p in raw if _person_matches_org(p, current_user)]
    return _fetch_all(
        lambda: _apply_people_org_filter(
            supabase_admin.table(PEOPLE_TABLE).select(PEOPLE_CACHE_COLUMNS), current_user
        )
    )


# ═════════════════════════════════════════════════════════════════════════════
# Cache endpoints
# ═════════════════════════════════════════════════════════════════════════════
@router.get("/cache/people")
def get_cached_people(
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(get_current_user),
):
    try:
        now = datetime.now(timezone.utc)
        org_label = current_user.get("Organization") or current_user.get("org_id") or "ALL"

        with _cache_lock:
            raw = people_cache["data"]
            is_valid = people_cache["is_valid"]
            is_loading = people_cache["is_loading"]
            expires_at = parse_expires(people_cache.get("expires_at"))
            snap = dict(people_cache)
            snap.pop("data", None)

        data = [p for p in raw if _person_matches_org(p, current_user)]
        has_data = bool(raw)
        fresh = bool(is_valid and expires_at and now < expires_at)

        base = {
            "success": True,
            "cached_data": data,
            "cached_at": snap["last_updated"],
            "expires_at": snap["expires_at"],
            "total_count": len(data),
            "cache_version": snap["version"],
            "organization": org_label,
        }

        # 1. Fresh and complete (also true for an org that genuinely has 0 people)
        if fresh:
            return {**base, "source": "cache", "is_complete": True, "load_progress": 100, "is_valid": True}

        # 2. A load is running
        if is_loading:
            return {
                **base,
                "source": "loading",
                "is_complete": False,
                "load_progress": snap["load_progress"],
                "loaded_so_far": snap["total_loaded"],
                "total_in_database": snap["total_in_database"],
                "message": f"Loading... {snap['load_progress']}% complete",
                "is_valid": is_valid,
            }

        # 3/4. Stale or empty -> start a reload. Not complete, so the client keeps
        # polling and swaps in the fresh data instead of caching stale data.
        started = _claim_load()
        if started:
            background_tasks.add_task(background_refresh_people_cache)
        return {
            **base,
            "source": "stale_cache" if has_data else "triggered_load",
            "is_complete": False,
            "is_valid": False,
            "refresh_queued": started,
            "load_progress": 0,
            "message": snap["last_error"] or "Refreshing...",
        }

    except Exception as e:
        print(f"Error in /cache/people: {e}")
        traceback.print_exc()
        return {"success": False, "error": str(e), "cached_data": [], "total_count": 0}


@router.post("/cache/people/refresh")
def refresh_people_cache(
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(get_current_user),
):
    """Mark the cache stale and start a background reload."""
    cache_invalidate()
    started = _claim_load()
    if started:
        background_tasks.add_task(background_refresh_people_cache)
    return {"success": True, "refresh_queued": started}


# ═════════════════════════════════════════════════════════════════════════════
# People endpoints
# ═════════════════════════════════════════════════════════════════════════════
@router.get("/people")
def get_people(
    page: int = Query(1, ge=1),
    perPage: int = Query(100, ge=0),
    name: Optional[str] = None,
    gender: Optional[str] = None,
    dob: Optional[str] = None,
    location: Optional[str] = None,
    leader: Optional[str] = None,
    stage: Optional[str] = None,
    email: Optional[str] = None,
    current_user: dict = Depends(get_current_user),
):
    try:
        query = supabase_admin.table(PEOPLE_TABLE).select("*", count="exact")
        query = _apply_people_org_filter(query, current_user)

        if name:
            query = _apply_name_search(query, name)
        if email:
            query = query.ilike("Email", f"%{_clean(email)}%")
        if gender:
            query = query.ilike("Gender", f"%{_clean(gender)}%")
        if dob:
            query = query.eq("Birthday", dob)
        if location:
            query = query.ilike("Address", f"%{_clean(location)}%")
        if leader:
            query = query.or_(
                _ilike_or(['"Leader @1"', '"Leader @12"', '"Leader @144"', '"Leader @1728"'], leader)
            )
        if stage:
            query = query.ilike("Stage", f"%{_clean(stage)}%")

        query = query.order("_id")
        if perPage != 0:
            start = (page - 1) * perPage
            query = query.range(start, start + perPage - 1)

        response = query.execute()
        return {
            "page": page,
            "perPage": perPage,
            "total": response.count or 0,
            "results": [map_person(p) for p in (response.data or [])],
        }
    except Exception as e:
        print(f"Error fetching people: {e}")
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {str(e)}")


# ── Search / autocomplete (must come before /people/{person_id}) ─────────────
@router.get("/people/search-fast")
def search_people_fast(
    query: str = Query(..., min_length=2),
    limit: int = Query(25, le=50),
    current_user: dict = Depends(get_current_user),
):
    try:
        term = query.strip()
        if len(term) < 2:
            return {"results": []}
        q = _apply_people_org_filter(
            supabase_admin.table(PEOPLE_TABLE).select(PEOPLE_CACHE_COLUMNS), current_user
        )
        q = _apply_name_search(q, term)
        response = q.order("_id").limit(limit).execute()
        return {"results": [map_minimal(p) for p in (response.data or [])]}
    except Exception as e:
        print(f"Error in fast search: {e}")
        return {"results": []}


@router.get("/people/all-minimal")
def get_all_people_minimal(current_user: dict = Depends(get_current_user)):
    try:
        return {"people": [map_minimal(p) for p in _get_org_people(current_user)]}
    except Exception as e:
        print(f"Error fetching minimal people: {e}")
        return {"people": []}


@router.get("/people/leaders-only")
def get_leaders_only(current_user: dict = Depends(get_current_user)):
    """People who ARE leaders: their full name appears in someone's Leader column."""
    try:
        people = _get_org_people(current_user)
        leader_names = set()
        for p in people:
            for col in ("Leader @1", "Leader @12", "Leader @144", "Leader @1728"):
                v = (p.get(col) or "").strip().lower()
                if v:
                    leader_names.add(v)
        leaders = [
            map_minimal(p)
            for p in people
            if f"{p.get('Name') or ''} {p.get('Surname') or ''}".strip().lower() in leader_names
        ]
        return {"leaders": leaders}
    except Exception as e:
        print(f"Error fetching leaders: {e}")
        return {"leaders": []}


@router.get("/people/paginated")
def get_people_paginated(
    page: int = Query(1, ge=1),
    perPage: int = Query(50, ge=1, le=200),
    name: Optional[str] = None,
    current_user: dict = Depends(get_current_user),
):
    try:
        query = supabase_admin.table(PEOPLE_TABLE).select(
            '_id, person_id, Name, Surname, Email, Number, InvitedBy, Stage, '
            '"Leader @1", "Leader @12", "Leader @144", "Leader @1728"',
            count="exact",
        )
        query = _apply_people_org_filter(query, current_user)
        if name and name.strip():
            query = _apply_name_search(query, name)

        start = (page - 1) * perPage
        response = query.order("_id").range(start, start + perPage - 1).execute()

        results = []
        for p in response.data or []:
            r = map_minimal(p)
            r["InvitedBy"] = p.get("InvitedBy") or ""
            r["Stage"] = p.get("Stage") or ""
            results.append(r)

        total = response.count or 0
        return {
            "page": page,
            "perPage": perPage,
            "total": total,
            "hasMore": start + len(results) < total,
            "results": results,
        }
    except Exception as e:
        print(f"Error fetching paginated people: {e}")
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {str(e)}")


# ── Single-person routes ─────────────────────────────────────────────────────
@router.get("/people/{person_id}")
def get_person_by_id(
    person_id: str = Path(...),
    current_user: dict = Depends(get_current_user),
):
    try:
        return map_person(_get_owned_person_row(person_id, current_user))
    except HTTPException:
        raise
    except Exception as e:
        print(f"Error fetching person by ID: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/people")
def create_person(
    person_data: PersonCreate,
    current_user: dict = Depends(get_current_user),
):
    try:
        email = (person_data.email or "").lower().strip()

        if email:
            existing = (
                supabase_admin.table(PEOPLE_TABLE)
                .select("_id")
                .ilike("Email", _clean(email))
                .limit(1)
                .execute()
            )
            if existing.data:
                raise HTTPException(
                    status_code=400,
                    detail=f"A person with email '{email}' already exists",
                )

        leaders = person_data.leaders or []
        leader1 = leaders[0] if len(leaders) > 0 else ""
        leader12 = leaders[1] if len(leaders) > 1 else ""
        leader144 = leaders[2] if len(leaders) > 2 else ""
        leader1728 = leaders[3] if len(leaders) > 3 else ""

        org_id, org_name = _user_org(current_user)
        new_id = str(uuid.uuid4())
        now = utcnow_iso()

        person_doc = {
            "_id": new_id,
            "org_id": org_id or None,
            "Organization": org_name or None,
            "Name": (person_data.name or "").strip(),
            "Surname": (person_data.surname or "").strip(),
            "Email": email,
            "Number": (person_data.number or "").strip(),
            "Address": (person_data.address or "").strip(),
            "Gender": (person_data.gender or "").strip(),
            "Birthday": (person_data.dob or "").strip(),
            "InvitedBy": (person_data.invitedBy or "").strip(),
            "Leader @1": leader1,
            "Leader @12": leader12,
            "Leader @144": leader144,
            "Leader @1728": leader1728,
            "LeaderPath[0]": person_data.leader1Id,
            "LeaderPath[1]": person_data.leader12Id,
            "LeaderPath[2]": person_data.leader144Id,
            "Stage": person_data.stage or "Win",
            "Date Created": now,
            "UpdatedAt": now,
        }

        insert_response = supabase_admin.table(PEOPLE_TABLE).insert(person_doc).execute()
        if not insert_response.data:
            raise HTTPException(status_code=500, detail="Failed to create person")

        row = insert_response.data[0]
        cache_upsert(row)

        return {
            "message": "Person created successfully",
            "id": new_id,
            "_id": new_id,
            "person_id": row.get("person_id"),
            "person": map_person(row),
        }
    except HTTPException:
        raise
    except Exception as e:
        print(f"Error creating person: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.patch("/people/{person_id}")
def update_person(
    person_id: str = Path(...),
    update_data: dict = Body(...),
    current_user: dict = Depends(get_current_user),
):
    """Partial update: only the fields sent are changed."""
    try:
        _get_owned_person_row(person_id, current_user)  # 404 if missing / other org

        normalized = normalize_person_data(update_data)
        res = (
            supabase_admin.table(PEOPLE_TABLE)
            .update(normalized)
            .eq("_id", person_id)
            .execute()
        )
        if not res.data:
            raise HTTPException(status_code=404, detail="Person not found")

        row = res.data[0]
        cache_upsert(row)
        return map_person(row)
    except HTTPException:
        raise
    except Exception as e:
        print(f"Error updating person: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.delete("/people/{person_id}")
def delete_person(
    person_id: str = Path(...),
    current_user: dict = Depends(get_current_user),
):
    try:
        _get_owned_person_row(person_id, current_user)

        res = supabase_admin.table(PEOPLE_TABLE).delete().eq("_id", person_id).execute()
        if not res.data:
            raise HTTPException(status_code=404, detail="Person not found")

        cache_remove(person_id)
        return {"message": "Person deleted successfully"}
    except HTTPException:
        raise
    except Exception as e:
        print(f"Error deleting person: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ═════════════════════════════════════════════════════════════════════════════
# Leader-field helpers (used by other modules)
# ═════════════════════════════════════════════════════════════════════════════
def _extract_leader_fields(row: dict) -> Dict[str, Any]:
    raw_path = row.get("LeaderPath")
    path_list = raw_path if isinstance(raw_path, (list, tuple)) else []

    def get_path_item(idx: int):
        val = row.get(f"LeaderPath[{idx}]")
        if val is not None and val != "":
            return val
        if idx < len(path_list) and path_list[idx] is not None:
            return path_list[idx]
        return val

    def lead(key: str, alt: str):
        v = row.get(key)
        return v if v is not None else row.get(alt)

    return {
        "LeaderPath[0]": get_path_item(0),
        "LeaderPath[1]": get_path_item(1),
        "LeaderPath[2]": get_path_item(2),
        "LeaderPath[3]": get_path_item(3),
        "Leader @1": lead("Leader @1", "leader1"),
        "Leader @12": lead("Leader @12", "leader12"),
        "Leader @144": lead("Leader @144", "leader144"),
        "Leader @1728": lead("Leader @1728", "leader1728"),
    }


def _get_person_from_cache(person_id: Any) -> Optional[dict]:
    if person_id is None:
        return None
    pid = str(person_id).strip()
    if not pid:
        return None
    with _cache_lock:
        data = people_cache["data"]
        if not data:
            return None
        version = people_cache["version"]
        id_map = people_cache.get("_by_id_map")
        if id_map is None or people_cache.get("_by_id_version") != version:
            id_map = {}
            for p in data:
                if not isinstance(p, dict):
                    continue
                for key in ("_id", "person_id", "id"):
                    val = p.get(key)
                    if val is not None:
                        id_map[str(val).strip()] = p
            people_cache["_by_id_map"] = id_map
            people_cache["_by_id_version"] = version
        return id_map.get(pid)


def get_person_leader_fields(person_id: Any) -> Optional[Dict[str, Any]]:
    """Return LeaderPath[0..3] and Leader @1/@12/@144/@1728 for a person.
    Uses the cache first, then falls back to the database."""
    if person_id is None:
        return None
    if isinstance(person_id, dict):
        person_id = person_id.get("_id") or person_id.get("person_id") or person_id.get("id")
        if not person_id:
            return None
    pid = str(person_id).strip()
    if not pid:
        return None

    cached = _get_person_from_cache(pid)
    if cached:
        return _extract_leader_fields(cached)

    try:
        for col in ("_id", "person_id"):
            res = supabase_admin.table(PEOPLE_TABLE).select("*").eq(col, pid).limit(1).execute()
            if res and res.data:
                return _extract_leader_fields(res.data[0])
    except Exception as e:
        print(f"Error fetching leader fields for person_id '{pid}': {e}")
    return None


get_person_leaders = get_person_leader_fields
get_person_leader_info = get_person_leader_fields