import re
import uuid
from functools import lru_cache
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional, Tuple
from fastapi import APIRouter, HTTPException, Query, Path, Body, Depends, BackgroundTasks
from auth.models import PersonCreate
from auth.utils import get_current_user
from database import supabase, PEOPLE_TABLE
# supabase_admin uses the service-role key (bypasses RLS). Server-side caches
# and aggregates must use it: RLS only permits authenticated user JWTs, so the
# anon client returns 0 rows with a 200 OK for People reads.
from supabase_helpers.supabase_connection import supabase_admin
import traceback

router = APIRouter()

# Columns needed by the client-side people cache (People page + Daily Tasks).
# Deliberately NOT "select(*)" — the People table is wide, and fetching every
# column for 17k+ rows is what made the cache load take forever.
# NOTE: "staffStatus" is intentionally excluded — the Staff / Intern
# classification is only exposed through the role-gated /staff-intern endpoints.
PEOPLE_CACHE_COLUMNS = (
    '_id, person_id, Name, Surname, Email, Number, Gender, Birthday, Address, '
    'InvitedBy, Stage, org_id, Organization, UpdatedAt, '
    '"Leader @1", "Leader @12", "Leader @144", "Leader @1728"'
)

def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _apply_people_org_filter(query, current_user: dict):
    """Restrict a People-table query to the current user's organization."""
    if current_user.get("is_supreme_admin") or current_user.get("role") == "super_admin":
        return query
    org_id = (current_user.get("org_id") or current_user.get("orgId") or "").strip()
    organization = (current_user.get("Organization") or current_user.get("organization") or "").strip()
    conds = []
    if org_id:
        conds.append(f'org_id.eq.{org_id}')
    if organization:
        safe = organization.replace(",", "").replace('"', "")
        conds.append(f'Organization.ilike.%{safe}%')
    if conds:
        query = query.or_(",".join(conds))
    return query


def _person_matches_org(person: dict, current_user: dict) -> bool:
    """Python-side org check used for cached people lists."""
    if current_user.get("is_supreme_admin") or current_user.get("role") == "super_admin":
        return True
    org_id = (current_user.get("org_id") or current_user.get("orgId") or "").strip()
    organization = (current_user.get("Organization") or current_user.get("organization") or "").strip().lower()
    p_org_id = (person.get("org_id") or person.get("Org_id") or person.get("orgId") or "").strip()
    p_org_name = (person.get("Organization") or person.get("organization") or "").strip().lower()
    if org_id and p_org_id == org_id:
        return True
    if organization and p_org_name == organization:
        return True
    if not org_id and not organization:
        return True
    return False

def normalize_person_data(data: dict) -> dict:
    """Normalize person data for database operations.

    NOTE: mirrors the original Mongo behavior - any field not present
    (under either its capitalized or lowercase key) is written as an
    empty string, so this remains a full-field overwrite rather than a
    partial patch.
    """
    return {
        "person_id": data.get("person_id") or data.get("personId") or data.get("Person_id") or "",
        "Name": data.get("Name") or data.get("name", ""),
        "Surname": data.get("Surname") or data.get("surname", ""),
        "Number": data.get("Number") or data.get("number", ""),
        "Email": data.get("Email") or data.get("email", ""),
        "Address": data.get("Address") or data.get("address", ""),
        "Birthday": data.get("Birthday") or data.get("birthday") or data.get("dob", ""),
        "Gender": data.get("Gender") or data.get("gender", ""),
        "InvitedBy": data.get("InvitedBy") or data.get("invitedBy", ""),
        "Leader @1": data.get("Leader @1") or data.get("leader1", ""),
        "Leader @12": data.get("Leader @12") or data.get("leader12", ""),
        "Leader @144": data.get("Leader @144") or data.get("leader144", ""),
        "Leader @1728": data.get("Leader @1728") or data.get("leader1728", ""),
        "Stage": data.get("Stage") or data.get("stage", "Win"),
        "UpdatedAt": utcnow_iso(),
    }

def map_person(person: dict) -> dict:
    """Map a raw Supabase row to the consistent response shape."""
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
        "LeaderPath[0]":person.get("LeaderPath[0]", ""),
        "LeaderPath[1]":person.get("LeaderPath[1]", ""),
        "LeaderPath[2]":person.get("LeaderPath[2]", ""),
        "Stage": person.get("Stage") or "Win",
        "Date Created": person.get("Date Created") or utcnow_iso(),
        "UpdatedAt": person.get("UpdatedAt") or utcnow_iso(),
        "staffStatus": person.get("staffStatus") or person.get("StaffStatus") or "none",
        "fridayServiceTarget": person.get("fridayServiceTarget") or 0,
        "sundayServiceTarget": person.get("sundayServiceTarget") or 0,
        "fridayActual": person.get("fridayActual") or 0,
        "sundayActual": person.get("sundayActual") or 0,
    }


LEADER_RESOLVER_COLUMNS = '_id, Name, Surname, "Leader @1", "LeaderPath[0]"'


def _normalized_name(value) -> str:
    return " ".join(str(value or "").replace(",", " ").strip().casefold().split())


def _person_full_name(row: dict) -> str:
    return f"{row.get('Name', '')} {row.get('Surname', '')}".strip()


def _mongo_id(value) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    match = re.search(r'"\$oid"\s*:\s*"([^"]+)"', text)
    return match.group(1) if match else text


def _fetch_people_by_name(name: str) -> list:
    text = str(name or "").strip().replace("*", "")
    if not text:
        return []
    try:
        query = supabase_admin.table(PEOPLE_TABLE).select(LEADER_RESOLVER_COLUMNS)
        if "," in text:
            parts = [part.strip() for part in text.split(",") if part.strip()]
            if len(parts) == 2:
                query = query.ilike("Surname", f"*{parts[0]}*").ilike("Name", f"*{parts[1]}*")
            else:
                query = query.ilike("Name", f"*{text}*")
        else:
            parts = text.split()
            if len(parts) >= 2:
                query = query.ilike("Name", f"*{parts[0]}*").ilike("Surname", f"*{parts[-1]}*")
            else:
                query = query.ilike("Name", f"*{text}*")
        return query.limit(20).execute().data or []
    except Exception as e:
        print(f"Error resolving leader by name '{name}': {e}")
        return []


def _leader_id_from_person(row: dict) -> str:
    return _mongo_id(row.get("LeaderPath[0]"))


def _leader_name_from_person(row: dict) -> str:
    leader = str(row.get("Leader @1") or row.get("leader1") or "").strip()
    if leader:
        return leader
    path_id = _leader_id_from_person(row)
    if not path_id:
        return ""
    try:
        res = (
            supabase_admin.table(PEOPLE_TABLE)
            .select("_id, Name, Surname")
            .eq("_id", path_id)
            .limit(1)
            .execute()
        )
        leader_row = (res.data or [None])[0]
        return _person_full_name(leader_row) if leader_row else ""
    except Exception as e:
        print(f"Error resolving top leader id '{path_id}': {e}")
        return ""


def _row_is_top_level(row: dict, name: str) -> bool:
    target = _normalized_name(name)
    if not target or _normalized_name(_person_full_name(row)) != target:
        return False
    self_in_name = _normalized_name(row.get("Leader @1")) == target
    self_in_path = _leader_id_from_person(row) == _mongo_id(row.get("_id"))
    return self_in_name or self_in_path


def _leader_id_is_top_level(path_id: str, name: str) -> Optional[bool]:
    if not path_id:
        return None
    try:
        res = (
            supabase_admin.table(PEOPLE_TABLE)
            .select(LEADER_RESOLVER_COLUMNS)
            .eq("_id", path_id)
            .limit(1)
            .execute()
        )
        leader_row = (res.data or [None])[0]
        return _row_is_top_level(leader_row, name) if leader_row else None
    except Exception as e:
        print(f"Error checking top leader id '{path_id}': {e}")
        return None


def _is_top_level_leader(name: str, path_id: str = "") -> bool:
    target = _normalized_name(name)
    if not target:
        return False
    by_id = _leader_id_is_top_level(path_id, name)
    if by_id is not None:
        return by_id
    return any(_row_is_top_level(row, name) for row in _fetch_people_by_name(name))


@lru_cache(maxsize=512)
def resolve_leader_at_1_from_leader_at_12(leader_at_12: str) -> str:
    """Resolve Leader @1 from the stored Leader @12 without using gender."""
    name = str(leader_at_12 or "").strip()
    if not name:
        return ""
    fallback = ""
    for row in _fetch_people_by_name(name):
        leader_at_1 = _leader_name_from_person(row)
        if not leader_at_1:
            continue
        if not fallback:
            fallback = leader_at_1
        if _is_top_level_leader(leader_at_1, _leader_id_from_person(row)):
            return leader_at_1
    return fallback


@router.get("/people")
async def get_people(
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
    """Get people with optional filtering and pagination"""
    try:
        query = supabase_admin.table(PEOPLE_TABLE).select("*, person_id", count="exact")
        query = _apply_people_org_filter(query, current_user)

        if name:
            escaped = name.replace(",", "")
            query = query.or_(
                f'Name.ilike.%{escaped}%,'
                f'Surname.ilike.%{escaped}%,'
                f'Email.ilike.%{escaped}%'
            )
        if email:
            query = query.ilike("Email", f"%{email}%")
        if gender:
            query = query.ilike("Gender", f"%{gender}%")
        if dob:
            query = query.eq("Birthday", dob)
        if location:
            query = query.ilike("Address", f"%{location}%")
        if leader:
            escaped = leader.replace(",", "")
            query = query.or_(
                f'"Leader @1".ilike.%{escaped}%,'
                f'"Leader @12".ilike.%{escaped}%,'
                f'"Leader @144".ilike.%{escaped}%,'
                f'"Leader @1728".ilike.%{escaped}%'
            )
        if stage:
            query = query.ilike("Stage", f"%{stage}%")

        # Handle pagination or fetch all
        if perPage != 0:
            start = (page - 1) * perPage
            end = start + perPage - 1
            query = query.range(start, end)

        response = query.execute()

        people_list = [map_person(person) for person in (response.data or [])]
        total_count = response.count or 0

        return {
            "page": page,
            "perPage": perPage,
            "total": total_count,
            "results": people_list,
        }

    except Exception as e:
        print(f"Error fetching people: {e}")
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {str(e)}")

# ========== SEARCH & AUTOCOMPLETE ENDPOINTS - MUST COME BEFORE {person_id} ==========

@router.get("/people/search-fast")
async def search_people_fast(
    query: str = Query(..., min_length=2),
    limit: int = Query(25, le=50),
    current_user: dict = Depends(get_current_user),
):
    """
    FAST search endpoint for autocomplete - optimized for signup form
    Uses simple ilike matching and returns minimal fields
    """
    try:
        term = query.strip()
        if not term or len(term) < 2:
            return {"results": []}

        escaped = term.replace(",", "")

        or_conditions = [
            f'Name.ilike.%{escaped}%',
            f'Surname.ilike.%{escaped}%',
            f'Email.ilike.%{escaped}%',
        ]

        tokens = term.split()
        if len(tokens) > 1:
            first, last = tokens[0], tokens[-1]
            or_conditions.append(f'Name.ilike.%{first}%')
            or_conditions.append(f'Surname.ilike.%{last}%')

        response = (
            _apply_people_org_filter(
                supabase_admin.table(PEOPLE_TABLE).select(
                    "_id, person_id, Name, Surname, Email, Number, \"Leader @1\", \"Leader @12\", \"Leader @144\", \"Leader @1728\""
                ),
                current_user,
            )
            .or_(",".join(or_conditions))
            .limit(limit)
            .execute()
        )

        results = []
        for person in response.data or []:
            results.append({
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
            })

        return {"results": results}

    except Exception as e:
        print(f"Error in fast search: {e}")
        return {"results": []}

@router.get("/people/all-minimal")
async def get_all_people_minimal(current_user: dict = Depends(get_current_user)):
    """
    Get all people with minimal fields for client-side caching
    Much faster than full document fetch
    """
    try:
        response = (
            _apply_people_org_filter(
                supabase_admin.table(PEOPLE_TABLE).select(
                    '_id, person_id, Name, Surname, Email, Number, '
                    '"Leader @1", "Leader @12", "Leader @144", "Leader @1728"'
                ),
                current_user,
            )
            .limit(5000)
            .execute()
        )

        people = []
        for person in response.data or []:
            people.append({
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
            })

        return {"people": people}

    except Exception as e:
        print(f"Error fetching minimal people: {e}")
        return {"people": []}


@router.get("/people/leader-at-1")
async def get_leader_at_1(
    leader12: str = Query(..., min_length=2),
    current_user: dict = Depends(get_current_user),
):
    """Resolve Leader @1 from a Leader @12 name using stored People relationships."""
    return {
        "leader12": leader12,
        "leader_at_1": resolve_leader_at_1_from_leader_at_12(leader12),
    }


@router.get("/people/leaders-only")
async def get_leaders_only(current_user: dict = Depends(get_current_user)):
    """
    Get only people who are leaders (have people under them)
    Optimized for signup form where we mostly need leaders
    """
    try:
        response = (
            _apply_people_org_filter(
                supabase_admin.table(PEOPLE_TABLE).select(
                    "_id, person_id, Name, Surname, Email, Number, \"Leader @1\", \"Leader @12\", \"Leader @144\", \"Leader @1728\""
                ),
                current_user,
            )
            .or_(
                '"Leader @1".neq.,'
                '"Leader @12".neq.,'
                '"Leader @144".neq.,'
                '"Leader @1728".neq.'
            )
            .limit(500)
            .execute()
        )

        leaders = []
        for person in response.data or []:
            leaders.append({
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
            })

        return {"leaders": leaders}

    except Exception as e:
        print(f"Error fetching leaders: {e}")
        return {"leaders": []}

# ========== SPECIFIC PERSON ROUTES - MUST COME AFTER SEARCH ROUTES ==========

@router.get("/people/paginated")
async def get_people_paginated(
    page: int = Query(1, ge=1),
    perPage: int = Query(50, ge=1, le=200),
    name: Optional[str] = None,
    current_user: dict = Depends(get_current_user),
):
    """
    Lightweight, paginated people list for the attendance modal.
    Only fetches the fields the modal needs (instead of select("*") on
    thousands of rows) and supports server-side name search.
    """
    try:
        query = supabase_admin.table(PEOPLE_TABLE).select(
            '_id, person_id, Name, Surname, Email, Number, InvitedBy, Stage, person_id,'
            '"Leader @1", "Leader @12", "Leader @144", "Leader @1728"',
            count="exact",
        )
        query = _apply_people_org_filter(query, current_user)

        if name and name.strip():
            escaped = name.strip().replace(",", "")
            query = query.or_(
                f'Name.ilike.%{escaped}%,'
                f'Surname.ilike.%{escaped}%,'
                f'Email.ilike.%{escaped}%'
            )

        start = (page - 1) * perPage
        end = start + perPage - 1
        response = query.range(start, end).execute()

        results = []
        for person in response.data or []:
            results.append({
                "_id": person.get("_id", ""),
                "person_id": person.get("person_id") or person.get("Person_id") or person.get("personId"),
                "Name": person.get("Name") or "",
                "Surname": person.get("Surname") or "",
                "Email": person.get("Email") or "",
                "Number": person.get("Number") or "",
                "InvitedBy": person.get("InvitedBy") or "",
                "Stage": person.get("Stage") or "",
                "Leader @1": person.get("Leader @1") or "",
                "Leader @12": person.get("Leader @12") or "",
                "Leader @144": person.get("Leader @144") or "",
                "Leader @1728": person.get("Leader @1728") or "",
            })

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

@router.get("/people/{person_id}")
async def get_person_by_id(person_id: str = Path(...)):
    """Get a single person by ID"""
    try:
        response = (
            supabase_admin.table(PEOPLE_TABLE)
            .select("*")
            .eq("_id", person_id)
            .execute()
        )

        rows = response.data or []
        if not rows:
            raise HTTPException(status_code=404, detail="Person not found")

        return map_person(rows[0])

    except HTTPException:
        raise
    except Exception as e:
        print(f"Error fetching person by ID: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/people")
async def create_person(
    person_data: PersonCreate,
    current_user: dict = Depends(get_current_user),
    ):
    """Create a new person"""
    try:
        # Normalize email
        email = person_data.email.lower().strip()

        # Check if email already exists
        if email:
            existing = (
                supabase_admin.table(PEOPLE_TABLE)
                .select("_id")
                .eq("Email", email)
                .execute()
            )
            if existing.data:
                raise HTTPException(
                    status_code=400,
                    detail=f"A person with email '{email}' already exists",
                )

        # Extract leader fields from the list
        leader1 = person_data.leaders[0] if len(person_data.leaders) > 0 else ""
        leader12 = person_data.leaders[1] if len(person_data.leaders) > 1 else ""
        leader144 = person_data.leaders[2] if len(person_data.leaders) > 2 else ""
        leader1728 = person_data.leaders[3] if len(person_data.leaders) > 3 else ""

        new_id = str(uuid.uuid4())
        now = utcnow_iso()

        # Prepare the row
        person_doc = {
            "_id": new_id,
            "org_id": current_user.get("org_id"),
            "Organization":current_user.get('Organization'),
            "Name": person_data.name.strip(),
            "Surname": person_data.surname.strip(),
            "Email": email,
            "Number": person_data.number.strip(),
            "Address": person_data.address.strip(),
            "Gender": person_data.gender.strip(),
            "Birthday": person_data.dob.strip(),
            "InvitedBy": person_data.invitedBy.strip(),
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

        # Insert into Supabase
        insert_response = supabase_admin.table(PEOPLE_TABLE).insert(person_doc).execute()
        if not insert_response.data:
            raise HTTPException(status_code=500, detail="Failed to create person")

        created_person = map_person(insert_response.data[0])

        return {
            "message": "Person created successfully",
            "id": new_id,
            "_id": new_id,
            "person_id": insert_response.data[0].get('person_id'),
            "person": created_person,
        }
 
    except HTTPException:
        raise
    except Exception as e:
        print(f"Error creating person: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@router.patch("/people/{person_id}")
async def update_person(person_id: str = Path(...), update_data: dict = Body(...)):
    """Update a person's information"""
    try:
        normalized_data = normalize_person_data(update_data)

        update_response = (
            supabase_admin.table(PEOPLE_TABLE)
            .update(normalized_data)
            .eq("_id", person_id)
            .execute()
        )

        if not update_response.data:
            raise HTTPException(status_code=404, detail="Person not found")

        return map_person(update_response.data[0])

    except HTTPException:
        raise
    except Exception as e:
        print(f"Error updating person: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.delete("/people/{person_id}")
async def delete_person(person_id: str = Path(...)):
    """Delete a person"""
    try:
        delete_response = (
            supabase_admin.table(PEOPLE_TABLE)
            .delete()
            .eq("_id", person_id)
            .execute()
        )

        if not delete_response.data:
            raise HTTPException(status_code=404, detail="Person not found")
        return {"message": "Person deleted successfully"}

    except HTTPException:
        raise
    except Exception as e:
        print(f"Error deleting person: {e}")
        raise HTTPException(status_code=500, detail=str(e))



# import traceback
# from datetime import datetime, timezone, timedelta
# from typing import Dict, Any, Optional
# from fastapi import FastAPI, Depends, BackgroundTasks
# from supabase import create_client, Client

# app = FastAPI()

# ── Initialize Supabase Client ───────────────────────────────────────────────
# SUPABASE_URL = "YOUR_SUPABASE_URL"
# SUPABASE_KEY = "YOUR_SUPABASE_SERVICE_ROLE_KEY"
# supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# Global in-memory cache store
people_cache: Dict[str, Any] = {
    "data": [],
    "is_valid": False,
    "is_loading": False,
    "pending_refresh": False,
    "last_updated": None,
    "expires_at": None,
    "version": 1,
    "load_progress": 0,
    "total_loaded": 0,
    "total_in_database": 0,
    "refresh_queue": []
}


# ── Helper Functions ─────────────────────────────────────────────────────────

def serialize_doc(doc: dict) -> dict:
    """Ensures document fields are JSON serializable."""
    if not isinstance(doc, dict):
        return {}
    serialized = {}
    for k, v in doc.items():
        if isinstance(v, datetime):
            serialized[k] = v.isoformat()
        else:
            serialized[k] = v
    return serialized


def parse_expires(val: Any) -> Optional[datetime]:
    """Converts strings/datetimes into UTC-aware datetime objects."""
    if val is None:
        return None
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


# ── Background Worker Function with Pagination ───────────────────────────────

async def background_refresh_people_cache():
    """Paginates through Supabase to fetch ALL 17k+ records and populates cache."""
    try:
        people_cache["is_loading"] = True
        people_cache["load_progress"] = 0
        print("Starting paginated background load from Supabase...")

        # 1. Get total record count first
        count_response = supabase_admin.table("People").select("person_id", count="exact").limit(1).execute()
        total_in_db = count_response.count if count_response.count is not None else 0
        people_cache["total_in_database"] = total_in_db

        all_records = []
        page_size = 1000  # Maximum page size allowed by Supabase
        start = 0

        # 2. Paginate until all rows are retrieved
        while True:
            end = start + page_size - 1
            response = (
                supabase_admin.table("People")
                .select(PEOPLE_CACHE_COLUMNS)
                .range(start, end)
                .execute()
            )
            chunk = response.data or []

            if not chunk:
                break

            all_records.extend(chunk)

            # Update progress dynamically for live endpoint reporting
            if total_in_db > 0:
                progress = min(100, int((len(all_records) / total_in_db) * 100))
                people_cache["load_progress"] = progress
                people_cache["total_loaded"] = len(all_records)

            print(f"Fetched rows {start} to {end} ({len(all_records)} / {total_in_db if total_in_db else 'unknown'})")

            if len(chunk) < page_size:
                break

            start += page_size

        # 3. Format and update cache state
        serialized_records = [serialize_doc(p) for p in all_records]

        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(hours=1)

        people_cache["data"] = serialized_records
        people_cache["is_valid"] = True
        people_cache["is_loading"] = False
        people_cache["pending_refresh"] = False
        people_cache["last_updated"] = now.isoformat()
        people_cache["expires_at"] = expires_at.isoformat()
        people_cache["load_progress"] = 100
        people_cache["total_loaded"] = len(serialized_records)
        people_cache["total_in_database"] = len(serialized_records)
        people_cache["version"] = people_cache.get("version", 1) + 1

        print(f"Background refresh complete! Successfully cached {len(serialized_records)} records.")

    except Exception as err:
        print(f"Background refresh failed: {err}")
        traceback.print_exc()
        people_cache["is_loading"] = False
        people_cache["pending_refresh"] = False


# ── Endpoint Handler ─────────────────────────────────────────────────────────

@router.get("/cache/people")
async def get_cached_people(
    background_tasks: BackgroundTasks,
    current_user: dict = Depends(get_current_user)
):
    try:
        current_time = datetime.now(timezone.utc)

        org_label = current_user.get("Organization") or current_user.get("org_id") or "ALL"

        if "refresh_queue" not in people_cache:
            people_cache["refresh_queue"] = []

        expires_at = parse_expires(people_cache.get("expires_at"))
        raw_data = people_cache.get("data") or []
        data = [p for p in raw_data if _person_matches_org(p, current_user)]
        has_data = bool(raw_data)
        is_valid = people_cache.get("is_valid", False)
        is_loading = people_cache.get("is_loading", False)

        # ── 1. Fresh valid cache ──────────────────────────────────────────────
        if has_data and is_valid and expires_at and current_time < expires_at:
            print(f"CACHE HIT: {len(data)} people")
            return {
                "success":       True,
                "cached_data":   data,
                "cached_at":     people_cache["last_updated"],
                "expires_at":    people_cache["expires_at"],
                "source":        "cache",
                "total_count":   len(data),
                "is_complete":   True,
                "load_progress": 100,
                "cache_version": people_cache["version"],
                "is_valid":      True,
                "organization":  org_label,
            }

        # ── 2. Cache currently loading ────────────────────────────────────────
        if is_loading:
            return {
                "success":           True,
                "cached_data":       data,
                "cached_at":         people_cache["last_updated"],
                "source":            "loading",
                "total_count":       len(data),
                "is_complete":       False,
                "load_progress":     people_cache.get("load_progress", 0),
                "loaded_so_far":     people_cache.get("total_loaded", 0),
                "total_in_database": people_cache.get("total_in_database", 0),
                "message":           f"Loading... {people_cache.get('load_progress', 0)}% complete",
                "cache_version":     people_cache["version"],
                "is_valid":          people_cache["is_valid"],
                "organization":      org_label,
            }

        # ── 3. Stale cache — serve stale, trigger background refresh ─────────
        if has_data and not is_valid:
            print("Cache stale — returning stale data while refreshing...")
            if not is_loading:
                people_cache["is_loading"] = True
                background_tasks.add_task(background_refresh_people_cache)
            return {
                "success":        True,
                "cached_data":    data,
                "cached_at":      people_cache["last_updated"],
                "expires_at":     people_cache["expires_at"],
                "source":         "stale_cache",
                "total_count":    len(data),
                "is_complete":    True,
                "message":        "Stale data (refresh in progress)",
                "cache_version":  people_cache["version"],
                "is_valid":       False,
                "refresh_queued": True,
                "organization":   org_label,
            }

        # ── 4. Empty cache — trigger background load ─────────────────────────
        if not has_data and not is_loading:
            print("Cache empty — triggering background load...")
            people_cache["is_loading"] = True
            background_tasks.add_task(background_refresh_people_cache)
            return {
                "success":       True,
                "cached_data":   [],
                "cached_at":     None,
                "source":        "triggered_load",
                "total_count":   0,
                "is_complete":   False,
                "message":       "Background loading started...",
                "load_progress": 0,
                "cache_version": people_cache["version"],
                "organization":  org_label,
            }

        # ── 5. Fallback ───────────────────────────────────────────────────────
        return {
            "success":       True,
            "cached_data":   data,
            "cached_at":     people_cache["last_updated"],
            "source":        "fallback",
            "total_count":   len(data),
            "is_complete":   bool(data),
            "cache_version": people_cache["version"],
            "organization":  org_label,
        }

    except Exception as e:
        print(f"Error in /cache/people: {str(e)}")
        traceback.print_exc()
        return {
            "success":     False,
            "error":       str(e),
            "cached_data": [],
            "total_count": 0,
        }



# ── Leader Fields Helper Functions ─────────────────────────────────────────────

def _extract_leader_fields(row: dict) -> Dict[str, Any]:
    """Extract required leader fields from a person row."""
    raw_path = row.get("LeaderPath")
    path_list = raw_path if isinstance(raw_path, (list, tuple)) else []

    def get_path_item(idx: int):
        val = row.get(f"LeaderPath[{idx}]")
        if val is not None and val != "":
            return val
        if idx < len(path_list) and path_list[idx] is not None:
            return path_list[idx]
        return row.get(f"LeaderPath[{idx}]")

    return {
        "LeaderPath[0]": get_path_item(0),
        "LeaderPath[1]": get_path_item(1),
        "LeaderPath[2]": get_path_item(2),
        "LeaderPath[3]": get_path_item(3),
        "Leader @1": row.get("Leader @1") if row.get("Leader @1") is not None else row.get("leader1"),
        "Leader @12": row.get("Leader @12") if row.get("Leader @12") is not None else row.get("leader12"),
        "Leader @144": row.get("Leader @144") if row.get("Leader @144") is not None else row.get("leader144"),
        "Leader @1728": row.get("Leader @1728") if row.get("Leader @1728") is not None else row.get("leader1728"),
    }


def _get_person_from_cache(person_id: Any) -> Optional[dict]:
    """Retrieve person dict from people_cache by _id or person_id."""
    if person_id is None:
        return None
    data = people_cache.get("data") or []
    if not data:
        return None

    pid_str = str(person_id).strip()
    if not pid_str:
        return None

    # Check if indexed cache is up to date with people_cache version
    cache_version = people_cache.get("version", 1)
    id_map = people_cache.get("_by_id_map")
    if id_map is None or people_cache.get("_by_id_version") != cache_version:
        id_map = {}
        for p in data:
            if not isinstance(p, dict):
                continue
            for key in ("_id", "person_id", "id"):
                val = p.get(key)
                if val is not None:
                    id_map[str(val).strip()] = p
        people_cache["_by_id_map"] = id_map
        people_cache["_by_id_version"] = cache_version

    return id_map.get(pid_str)


def get_person_leader_fields(person_id: Any) -> Optional[Dict[str, Any]]:
    """Takes in a person's id as a parameter and returns the following fields from the person's row:
        LeaderPath[0]
        LeaderPath[1]
        LeaderPath[2]
        LeaderPath[3]
        Leader @1
        Leader @12
        Leader @144
        Leader @1728

    Uses the background cache (people_cache) for efficiency and falls back
    to Supabase database query if not present in the cache.
    """
    if person_id is None:
        print("get_person_leader_fields: person_id is None")
        return None

    if isinstance(person_id, dict):
        person_id = person_id.get("_id") or person_id.get("person_id") or person_id.get("id")
        if not person_id:
            return None

    pid_str = str(person_id).strip()
    if not pid_str:
        return None

    # 1. Try to fetch from background cache first for maximum efficiency
    cached_person = _get_person_from_cache(pid_str)
    if cached_person:
        return _extract_leader_fields(cached_person)

    # 2. Fall back to direct database query
    print('finding person',pid_str)
    try:
        # Match by _id
        res = (
            supabase_admin.table(PEOPLE_TABLE)
            .select("*")
            .eq("_id", pid_str)
            .limit(1)
            .execute()
        )
        row = res.data[0] if (res and res.data) else None

        # Fallback to match by person_id
        if not row:
            res = (
                supabase_admin.table(PEOPLE_TABLE)
                .select("*")
                .eq("person_id", pid_str)
                .limit(1)
                .execute()
            )
            row = res.data[0] if (res and res.data) else None

        if row:
            # Store in cache map for future lookups
            id_map = people_cache.get("_by_id_map")
            if id_map is not None:
                for key in ("_id", "person_id", "id"):
                    v = row.get(key)
                    if v is not None:
                        id_map[str(v).strip()] = row
            return _extract_leader_fields(row)

    except Exception as e:
        print(f"Error fetching leader fields for person_id '{person_id}': {e}")

    return None


# Aliases for flexibility and convenience
get_person_leaders = get_person_leader_fields
get_person_leader_info = get_person_leader_fields
