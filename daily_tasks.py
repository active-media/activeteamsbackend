import logging
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Optional, List

import pytz
from bson import ObjectId
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.encoders import jsonable_encoder

from auth.models import TaskModel
from auth.utils import get_current_user
from database import users_collection          # still needed for userId lookups
from supabase_helpers.activity_log import log_activity
from supabase_helpers.supabase_client import supabase_admin as supabase

logger = logging.getLogger("daily_tasks")

router = APIRouter(tags=["Daily Tasks"])

# Constants
SAST = pytz.timezone("Africa/Johannesburg")
EXCLUDED_TASK_TYPES_FROM_COMPLETED = ["no answer", "Awaiting Call"]
COMPLETED_STATUSES = ("completed", "done", "closed", "finished")

TABLE = 'Tasks' 

# Helper functions
def _org_name_from_user(current_user: dict) -> str:
    for key in current_user.keys():
        if key.lower() == "organization":
            return current_user[key] or ""
    return ""


def _org_id_from_user(current_user: dict) -> str:
    return current_user.get("org_id") or current_user.get("orgId") or ""


def _parse_followup_date(raw) -> Optional[str]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.isoformat()
    if isinstance(raw, str):
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).isoformat()
        except ValueError:
            return None
    if isinstance(raw, dict) and "$date" in raw:
        try:
            return datetime.fromisoformat(
                str(raw["$date"]).replace("Z", "+00:00")
            ).isoformat()
        except ValueError:
            return None
    return None


def _localize_iso(iso_str: Optional[str]) -> Optional[str]:
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(str(iso_str).replace("Z", "+00:00"))
        return dt.astimezone(SAST).isoformat()
    except Exception:
        return iso_str


# Scheduling rules
def _is_completed_status(status) -> bool:
    return str(status or "").strip().lower() in COMPLETED_STATUSES


def _today_sast():
    return datetime.now(SAST).date()


def _sast_date(iso_str: Optional[str]):
    """Calendar date (in SAST) of an ISO timestamp. Naive values are treated as UTC."""
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(str(iso_str).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(SAST).date()


def _validate_task_schedule(
    followup_iso: Optional[str],
    status,
    original_iso: Optional[str] = None,
    is_update: bool = False,
) -> None:
    """
    Enforce the scheduling rules (compared by calendar date in SAST):
      1. A due date in the past is rejected, except when updating a task and
         leaving its date unchanged (so overdue tasks can still be edited/completed).
      2. A task due on a future date cannot be marked as completed.
    """
    due = _sast_date(followup_iso)
    if due is None:
        return

    today = _today_sast()

    if due < today:
        unchanged = is_update and _sast_date(original_iso) == due
        if not unchanged:
            raise HTTPException(status_code=400, detail="Due date cannot be in the past.")

    if due > today and _is_completed_status(status):
        raise HTTPException(
            status_code=400,
            detail="A task scheduled for a future date can't be marked as completed yet.",
        )


def _format_task_row(row: dict) -> dict:
    """Map a Tasks row to the shape the frontend expects."""
    task_type       = row.get("taskType") or ""
    task_type_lower = task_type.lower()

    is_consolidation = (
        bool(row.get("is_consolidation_task"))
        or task_type_lower == "consolidation"
    )
    is_new_person = task_type_lower in ("service follow up", "new_person", "new person")

    # Reconstruct contacted_person dict from flat columns
    contacted_person = {
        "name":  row.get("contacted_person_name") or "",
        "email": row.get("contacted_person_email") or "",
        "phone": row.get("contacted_person_phone") or "",
    }

    return {
        "_id":                   row.get("_id", ""),
        "memberID":              row.get("memberID", ""),
        "name":                  row.get("name", "Unnamed Task"),
        "taskType":              task_type,
        "description":           row.get("description", ""),
        "followup_date":         _localize_iso(row.get("followup_date")),
        "status":                row.get("status", "Open"),
        "assignedfor":           row.get("assignedfor", ""),
        "assigned_to_email":     row.get("assigned_to_email", ""),
        "assigned_to_user_id":   row.get("assigned_to_user_id", ""),
        "leader_name":           row.get("leader_name", ""),
        "leader_assigned":       row.get("leader_assigned", ""),
        "type":                  row.get("type", "call"),
        "priority":              row.get("priority", ""),
        "consolidation_id":      row.get("consolidation_id", ""),
        "person_id":             row.get("person_id", ""),
        "person_name":           row.get("person_name", ""),
        "person_surname":        row.get("person_surname", ""),
        "decision_type":         row.get("decision_type", ""),
        "decision_display_name": row.get("decision_display_name", ""),
        "consolidation_source":  row.get("consolidation_source", "manual"),
        "source_display":        row.get("source_display", "Manual"),
        "contacted_person":      contacted_person,
        "is_consolidation_task": is_consolidation,
        "is_new_person_task":    is_new_person,
        "completedAt":           row.get("completedAt") or "",
        "created_at":            row.get("created_at") or "",
        "createdAt":             row.get("created_at") or "",
        "created_by":            row.get("created_by") or "",
        "Organization":          row.get("Organization") or "",
        "org_id":                row.get("org_id") or "",
    }


def _new_id() -> str:
    return str(uuid.uuid4())


def _task_owned_by_user(row: dict, current_user: dict) -> bool:
    """Mirror the ownership rules used by GET /tasks for bulk mutations."""
    email = (current_user.get("email") or "").strip().lower()
    full_name = (
        f"{current_user.get('name', '')} {current_user.get('surname', '')}".strip()
    )

    assignedfor = (row.get("assignedfor") or "").strip().lower()
    assigned_to_email = (row.get("assigned_to_email") or "").strip().lower()
    created_by = (row.get("created_by") or "").strip().lower()
    leader_name = row.get("leader_name") or ""
    leader_assigned = row.get("leader_assigned") or ""

    if not email:
        return False

    return (
        assignedfor == email
        or assigned_to_email == email
        or created_by == email
        or (
            bool(row.get("is_consolidation_task"))
            and full_name
            and (leader_name == full_name or leader_assigned == full_name)
        )
    )


def _task_org_allowed(row: dict, org_name: str, current_user: dict) -> bool:
    role_key = (
        str(current_user.get("role") or "")
        .lower()
        .replace(" ", "")
        .replace("_", "")
    )
    if role_key in {"superadmin", "supremeadmin"}:
        return True
    task_org = (row.get("Organization") or "").strip().lower()
    return not task_org or task_org == (org_name or "").strip().lower()

@router.get("/test-supabase")
async def test_supabase():
    try:
        result = (
            supabase.table("Tasks")
            .select("_id")
            .limit(1)
            .execute()
        )

        return {
            "success": True,
            "rows_returned": len(result.data or []),
            "data": result.data,
        }

    except Exception as e:
        return {
            "success": False,
            "error": str(e)
        }


# POST /tasks
@router.post("/tasks")
async def create_task(
    task: TaskModel,
    current_user: dict = Depends(get_current_user),
):
    try:
        org_name = _org_name_from_user(current_user)
        org_id   = _org_id_from_user(current_user)
        d        = task.dict()

        assignedfor       = (d.get("assignedfor") or current_user["email"]).lower()
        assigned_to_email = (d.get("assigned_to_email") or assignedfor).lower()

        # Flatten contacted_person
        cp = d.get("contacted_person") or {}
        if isinstance(cp, str):
            cp = {}

        followup_iso = _parse_followup_date(d.get("followup_date"))
        status = str(d.get("status") or "Open").strip().lower()

        # Reject past due dates and "completed" on future-dated tasks
        _validate_task_schedule(followup_iso, status, is_update=False)

        row = {
            "_id":                   _new_id(),
            "memberID":              d.get("memberID") or d.get("member_id") or "",
            "name":                  d.get("name", ""),
            "taskType":              d.get("taskType", ""),
            "description":           d.get("description", ""),
            "followup_date":         followup_iso,
            "status":                status,
            "completedAt":           datetime.now(timezone.utc).isoformat() if _is_completed_status(status) else None,
            "assignedfor":           assignedfor,
            "assigned_to_email":     assigned_to_email,
            "assigned_to_user_id":   d.get("assigned_to_user_id", ""),
            "leader_name":           d.get("leader_name", ""),
            "leader_assigned":       d.get("leader_assigned", ""),
            "type":                  d.get("type", "call"),
            "priority":              d.get("priority", ""),
            "consolidation_id":      d.get("consolidation_id", ""),
            "person_id":             d.get("person_id", ""),
            "person_name":           d.get("person_name", ""),
            "person_surname":        d.get("person_surname", ""),
            "decision_type":         d.get("decision_type") or d.get("decision_date", ""),
            "decision_display_name": d.get("decision_display_name", ""),
            "consolidation_source":  d.get("consolidation_source", "manual"),
            "source_display":        d.get("source_display", "Manual"),
            "contacted_person_name": cp.get("name", ""),
            "contacted_person_email": cp.get("email", ""),
            "contacted_person_phone": cp.get("phone", ""),
            "is_consolidation_task": bool(d.get("is_consolidation_task")),
            "created_at":            datetime.utcnow().isoformat(),
            "created_by":            current_user.get("email", "").lower(),
            "Organization":          org_name,
            "org_id":                org_id,
        }

        result = supabase.table("Tasks").insert(row).execute()
        if not result.data:
            raise HTTPException(status_code=500, detail="Failed to create task")

        created = result.data[0]
        log_activity(
            current_user.get("email", ""),
            "TASK_CREATED",
            (
                f'Created task "{created.get("name", "Untitled")}" '
                f'({created.get("taskType", "task")}) assigned to '
                f'{created.get("assigned_to_email") or assignedfor}'
            ),
            org_name,
        )

        return {
            "status": "success",
            "task":   jsonable_encoder(_format_task_row(created)),
        }

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"create_task error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


# GET /tasks/my-special-tasks
@router.get("/tasks/my-special-tasks")
async def get_my_special_tasks(
    page:          int           = Query(1, ge=1),
    limit:         int           = Query(50, ge=1, le=500),
    email:         Optional[str] = Query(None),
    start_date:    Optional[str] = Query(None),
    end_date:      Optional[str] = Query(None),
    task_type:     Optional[str] = Query(None),
    status:        Optional[str] = Query(None),
    task_stage:    Optional[str] = Query(None),
    view_all:      bool          = Query(False),
    current_user:  dict          = Depends(get_current_user),
):
    try:
        org_name = _org_name_from_user(current_user)
        current_user_email = (current_user.get("email") or "").strip().lower()
        is_super_admin = current_user.get("role") == "super_admin"
        is_leader = current_user.get("role") in ["admin", "leader", "manager", "org_admin"]
        view_all_scope = bool(view_all and (is_leader or is_super_admin))

        if not org_name:
            raise HTTPException(status_code=403, detail="No organization found")

        explicit_email_filter = bool(email)
        emails = (
            [value.strip().lower() for value in email.split(",") if value.strip()]
            if email
            else ([current_user_email] if current_user_email else [])
        )
        if explicit_email_filter and not (is_leader or is_super_admin):
            emails = [current_user_email] if current_user_email else []
        if not emails and not view_all_scope:
            raise HTTPException(status_code=400, detail="User email not found")

        query = supabase.table("Tasks").select("*").eq("Organization", org_name)
        if emails and not view_all_scope:
            if len(emails) == 1:
                query = query.eq("assigned_to_email", emails[0])
            else:
                query = query.in_("assigned_to_email", emails)

        query = (
            query
            .or_(
                'is_consolidation_task.eq.true,'
                '"taskType".ilike.consolidation,'
                '"taskType".ilike.service follow up,'
                '"taskType".ilike.cell consolidation,'
                '"taskType".ilike.New Person,'
                'consolidation_source.eq.cell_consolidation,'
                'consolidation_source.eq.service_consolidation'
            )
            .neq("source_display", "Manual")
            .order("created_at", desc=True)
        )

        # Optional task type / status filters (case-insensitive contains)
        # if task_type:
        #     query = query.ilike("taskType", f"%{task_type}%")
        stage_filter = (task_stage or status or "").strip().lower()
        if stage_filter and stage_filter != "overdue":
            query = query.ilike("status", f"%{stage_filter}%")

        rows = (query.limit(5000).execute().data) or []
        print("ROWS =====>>>>>>.", rows)

        now_utc = datetime.now(timezone.utc)

        def is_overdue(row: dict) -> bool:
            stage = (row.get("status") or "").strip().lower()
            if stage in ("completed", "done", "closed", "finished", "cancelled", "deleted"):
                return False
            due_raw = row.get("followup_date") or row.get("created_at")
            if not due_raw:
                return False
            try:
                due = datetime.fromisoformat(str(due_raw).replace("Z", "+00:00"))
            except ValueError:
                return False
            if due.tzinfo is None:
                due = due.replace(tzinfo=timezone.utc)
            return due < now_utc

        if stage_filter == "overdue":
            rows = [row for row in rows if is_overdue(row)]
        elif start_date or end_date:
            period_start = date.fromisoformat(start_date) if start_date else None
            period_end = date.fromisoformat(end_date) if end_date else None

            def created_within_period(row: dict) -> bool:
                created_day = _sast_date(row.get("created_at"))
                if created_day is None:
                    return False
                return (
                    (period_start is None or created_day >= period_start)
                    and (period_end is None or created_day <= period_end)
                )

            rows = [
                row
                for row in rows
                if created_within_period(row) or is_overdue(row)
            ]

        tasks = [_format_task_row(row) for row in rows]
        total = len(tasks)
        start = (page - 1) * limit
        page_tasks = tasks[start:start + limit]

        return {
            "tasks":       page_tasks,
            "total":       total,
            "total_tasks": total,
            "has_more":    start + limit < total,
            "page":        page,
            "limit":       limit,
            "status":      "success",
        }

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"get_my_special_tasks error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


# GET /tasks
@router.get("/tasks")
async def get_user_tasks(
    email:             Optional[str] = Query(None),
    assigned_to_email: Optional[str] = Query(None),
    assignedfor:       Optional[str] = Query(None),
    userId:            Optional[str] = Query(None),
    start_date:        Optional[str] = Query(None),
    end_date:          Optional[str] = Query(None),
    all_dates:         bool          = Query(False),
    task_type:         Optional[str] = Query(None),
    task_stage:        Optional[str] = Query(None),
    status:            Optional[str] = Query(None),
    view_all:          bool          = Query(False),
    page:              int           = Query(1, ge=1),
    limit:             int           = Query(50, ge=1, le=500),
    current_user:      dict          = Depends(get_current_user),
):
    try:
        org_name = _org_name_from_user(current_user)
        if not org_name:
            raise HTTPException(status_code=403, detail="You don't have access to this church's data.")

        is_super_admin = current_user.get("role") == "super_admin"
        is_leader      = current_user.get("role") in ["admin", "leader", "manager", "org_admin"]
        view_all_scope = bool(view_all and (is_leader or is_super_admin))
        current_user_email = (current_user.get("email") or "").strip().lower()

        # Resolve target email(s) - support multiple emails for disciples view
        emails = []
        explicit_email_filter = False
        if email:
            explicit_email_filter = True
            # Support multiple emails (comma-separated or repeated param)
            if isinstance(email, str):
                emails = [e.strip().lower() for e in email.split(",") if e.strip()]
            else:
                emails = [e.strip().lower() for e in email if e.strip()]
        elif assigned_to_email:
            explicit_email_filter = True
            emails = [assigned_to_email.strip().lower()]
        elif assignedfor:
            explicit_email_filter = True
            emails = [assignedfor.strip().lower()]
        elif userId:
            user_doc   = await users_collection.find_one({"_id": ObjectId(userId)})
            user_email = (user_doc.get("email", "") if user_doc else "").lower()
            if user_email:
                emails = [user_email]
                explicit_email_filter = True
        elif current_user_email:
            emails = [current_user_email]

        # Non-leaders may only query their own tasks, even if they pass another email.
        if explicit_email_filter and not (is_leader or is_super_admin):
            emails = [e for e in emails if e == current_user_email] or [current_user_email]

        if not emails and not view_all_scope:
            return {"error": "User email not found", "status": "failed"}

        user_name = f"{current_user.get('name', '')} {current_user.get('surname', '')}".strip()

        # Build base query
        query = supabase.table("Tasks").select("*")

        # Filter by email(s) unless this is an organization-wide view.
        if emails and not view_all_scope:
            if len(emails) == 1:
                query = query.eq("assigned_to_email", emails[0])
            else:
                # Use OR for multiple emails
                email_conditions = ",".join([f"assigned_to_email.eq.{e}" for e in emails])
                query = query.or_(email_conditions)

        # Date range filters
        if start_date or end_date:
            if start_date:
                query = query.gte("followup_date", start_date)
            if end_date:
                query = query.lte("followup_date", f"{end_date}T23:59:59.999999")
        elif not all_dates:
            sixty_days_ago = (
                datetime.now(timezone.utc) - timedelta(days=60)
            ).isoformat()
            query = query.gte("followup_date", sixty_days_ago)

        query = query.order("followup_date", desc=True)

        if is_super_admin and view_all:
            pass
        else:
            query = query.eq('Organization', org_name)

        # Optional task type filter (case-insensitive contains)
        if task_type:
            query = query.ilike("taskType", f"%{task_type}%")
        
        # Optional task stage filter. "Overdue" is derived from the due date,
        # so it is applied in Python after the rows are fetched.
        stage_filter = (task_stage or status or "").strip().lower()
        if stage_filter and stage_filter != "overdue":
            query = query.ilike("status", f"%{stage_filter}%")

        rows = (query.limit(5000).execute().data) or []

        if stage_filter == "overdue":
            now_utc = datetime.now(timezone.utc)

            def overdue(row: dict) -> bool:
                stage = (row.get("status") or "").strip().lower()
                if stage in ("completed", "done", "closed", "finished", "cancelled", "deleted"):
                    return False
                due_raw = row.get("followup_date")
                if not due_raw:
                    return False
                try:
                    due = datetime.fromisoformat(str(due_raw).replace("Z", "+00:00"))
                except ValueError:
                    return False
                if due.tzinfo is None:
                    due = due.replace(tzinfo=timezone.utc)
                return due < now_utc

            rows = [r for r in rows if overdue(r)]

        if not view_all_scope and not explicit_email_filter:
            def owned(row: dict) -> bool:
                af  = (row.get("assignedfor") or "").lower()
                ate = (row.get("assigned_to_email") or "").lower()
                cbe = (row.get("created_by") or "").lower()
                ln  = row.get("leader_name", "")
                la  = row.get("leader_assigned", "")
                return (
                    af == current_user_email
                    or ate == current_user_email
                    or cbe == current_user_email
                    or (ln == user_name and row.get("is_consolidation_task"))
                    or (la == user_name and row.get("is_consolidation_task"))
                )
            rows = [r for r in rows if owned(r)]

        tasks = sorted(
            [_format_task_row(r) for r in rows],
            key=lambda t: t["followup_date"] or "",
            reverse=True,
        )

        total = len(tasks)
        start = (page - 1) * limit
        page_tasks = tasks[start:start + limit]

        return {
            "user_email":     "all_users" if view_all_scope else current_user.get("email"),
            "total_tasks":    total,
            "total":          total,
            "has_more":       start + limit < total,
            "page":           page,
            "limit":          limit,
            "tasks":          page_tasks,
            "status":         "success",
            "is_leader_view": view_all_scope,
            "Organization":   org_name,
        }

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"get_user_tasks error: {exc}", exc_info=True)
        return {"error": str(exc), "status": "failed"}


# GET /tasks/all
@router.get("/tasks/all")
async def get_all_tasks(current_user: dict = Depends(get_current_user)):
    try:
        role = current_user.get("role", "").lower()
        if role not in ["admin", "leader", "manager", "super_admin"]:
            raise HTTPException(status_code=403, detail="Access denied.")

        result = (
            supabase.table("Tasks")
            .select("*")
            .order("followup_date", desc=True)
            .execute()
        )
        tasks = [_format_task_row(r) for r in (result.data or [])]
        tasks.sort(key=lambda t: t["followup_date"] or "9999-12-31", reverse=True)

        return {
            "total_tasks": len(tasks),
            "tasks":       tasks,
            "status":      "success",
            "fetched_by":  current_user.get("email"),
            "timestamp":   datetime.utcnow().isoformat(),
        }

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"get_all_tasks error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


# GET /tasks/leader/{leader_email}
@router.get("/tasks/leader/{leader_email}")
async def get_leader_tasks(
    leader_email: str,
    current_user: dict = Depends(get_current_user),
):
    try:
        result = (
            supabase.table("Tasks")
            .select("*")
            .eq("is_consolidation_task", True)
            .or_(
                f"assigned_to_email.ilike.{leader_email},"
                f"assignedfor.ilike.{leader_email},"
                f"leader_assigned.ilike.{leader_email}"
            )
            .execute()
        )
        tasks = [_format_task_row(r) for r in (result.data or [])]
        return {"leader_email": leader_email, "total_tasks": len(tasks), "tasks": tasks}

    except Exception as exc:
        logger.error(f"get_leader_tasks error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


# POST /tasks/bulk — complete, reopen or delete several owned tasks at once.
@router.post("/tasks/bulk")
async def bulk_update_tasks(
    payload: dict = Body(...),
    current_user: dict = Depends(get_current_user),
):
    try:
        org_name = _org_name_from_user(current_user)
        if not org_name:
            raise HTTPException(
                status_code=403, detail="You don't have access to this church's data."
            )

        raw_ids = payload.get("task_ids") or []
        action = str(payload.get("action") or "").strip().lower()
        action = {
            "completed": "complete",
            "done": "complete",
            "open": "reopen",
            "pending": "reopen",
            "remove": "delete",
        }.get(action, action)

        if action not in {"complete", "reopen", "delete"}:
            raise HTTPException(
                status_code=400,
                detail="action must be one of: complete, reopen, delete",
            )

        task_ids = list(dict.fromkeys(str(task_id) for task_id in raw_ids if task_id))
        if not task_ids:
            raise HTTPException(status_code=400, detail="task_ids is required")
        if len(task_ids) > 200:
            raise HTTPException(status_code=400, detail="A maximum of 200 tasks can be changed at once")

        result = (
            supabase.table("Tasks")
            .select("*")
            .in_("_id", task_ids)
            .execute()
        )
        rows = result.data or []
        rows_by_id = {str(row.get("_id")): row for row in rows}
        missing = [task_id for task_id in task_ids if task_id not in rows_by_id]
        if missing:
            raise HTTPException(
                status_code=404,
                detail=f"Tasks not found: {', '.join(missing[:10])}",
            )

        role_key = (
            str(current_user.get("role") or "")
            .lower()
            .replace(" ", "")
            .replace("_", "")
        )
        privileged = role_key in {"admin", "superadmin", "supremeadmin", "manager", "orgadmin"}
        for task_id in task_ids:
            row = rows_by_id[task_id]
            if not _task_org_allowed(row, org_name, current_user):
                raise HTTPException(
                    status_code=403,
                    detail="You don't have access to one or more of these tasks.",
                )
            if not privileged and not _task_owned_by_user(row, current_user):
                raise HTTPException(
                    status_code=403,
                    detail="You can only bulk-update tasks assigned to you.",
                )

        # Tasks scheduled for a future date can't be completed yet
        if action == "complete":
            today = _today_sast()
            future_ids = [
                task_id
                for task_id in task_ids
                if (_sast_date(rows_by_id[task_id].get("followup_date")) or today) > today
            ]
            if future_ids:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"{len(future_ids)} task(s) are scheduled for a future date "
                        "and can't be marked as completed yet."
                    ),
                )

        now_iso = datetime.utcnow().isoformat()
        if action == "delete":
            deleted = (
                supabase.table("Tasks")
                .delete()
                .in_("_id", task_ids)
                .execute()
                .data
                or []
            )
            changed_count = len(deleted) or len(task_ids)
        else:
            update_payload = {
                "status": "completed" if action == "complete" else "open",
                "completedAt": now_iso if action == "complete" else None,
                "updated_at": now_iso,
            }
            changed = (
                supabase.table("Tasks")
                .update(update_payload)
                .in_("_id", task_ids)
                .execute()
                .data
                or []
            )
            changed_count = len(changed)

        sample_names = ", ".join(
            (rows_by_id[task_id].get("name") or task_id)[:60]
            for task_id in task_ids[:5]
        )
        action_label = {
            "complete": "TASKS_BULK_COMPLETED",
            "reopen": "TASKS_BULK_REOPENED",
            "delete": "TASKS_BULK_DELETED",
        }[action]
        log_activity(
            current_user.get("email", ""),
            action_label,
            f"{action_label.split('_')[-1].title()} {len(task_ids)} task(s): {sample_names}",
            org_name,
        )

        return {
            "status": "success",
            "action": action,
            "task_ids": task_ids,
            "updated_count": changed_count,
        }

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"bulk_update_tasks error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


# PUT /tasks/{task_id}
@router.put("/tasks/{task_id}")
async def update_task(
    task_id:      str,
    updated_task: dict,
    current_user: dict = Depends(get_current_user),
):
    try:
        org_name = _org_name_from_user(current_user)

        existing = supabase.table("Tasks").select("*").eq("_id", task_id).execute()
        if not existing.data:
            raise HTTPException(status_code=404, detail="Task not found")

        row      = existing.data[0]
        task_org = row.get("Organization")

        if (
            task_org
            and task_org.lower() != org_name.lower()
            and current_user.get("role") != "super_admin"
        ):
            raise HTTPException(status_code=403, detail="You don't have access to this church's data.")

        payload: dict = {}

        if "name"         in updated_task: payload["name"]         = updated_task["name"]
        if "taskType"     in updated_task: payload["taskType"]     = updated_task["taskType"]
        if "description"  in updated_task: payload["description"]  = updated_task["description"]
        if "type"         in updated_task: payload["type"]         = updated_task["type"]
        if "priority"     in updated_task: payload["priority"]     = updated_task["priority"]
        if "person_name"  in updated_task: payload["person_name"]  = updated_task["person_name"]
        if "person_surname" in updated_task: payload["person_surname"] = updated_task["person_surname"]
        if "consolidation_id" in updated_task: payload["consolidation_id"] = updated_task["consolidation_id"]

        if "followup_date" in updated_task:
            payload["followup_date"] = _parse_followup_date(updated_task["followup_date"])

        if "status" in updated_task:
            normalized = updated_task["status"].lower()
            payload["status"] = normalized
            if normalized in ("completed", "done", "closed", "finished"):
                payload["completedAt"] = datetime.utcnow().isoformat()
            elif normalized in ("open", "pending", "incomplete"):
                payload["completedAt"] = None

        # Validate the resulting schedule (new values, falling back to the stored ones)
        if "followup_date" in payload or "status" in payload:
            _validate_task_schedule(
                payload.get("followup_date", row.get("followup_date")),
                payload.get("status", row.get("status")),
                original_iso=row.get("followup_date"),
                is_update=True,
            )

        if "assignedfor" in updated_task:
            payload["assignedfor"] = updated_task["assignedfor"].lower()

        if "assigned_to_email" in updated_task:
            payload["assigned_to_email"] = updated_task["assigned_to_email"].lower()

        if "assigned_to_user_id" in updated_task:
            payload["assigned_to_user_id"] = updated_task["assigned_to_user_id"]

        # Support reassignment from Daily Tasks UI (name/leader fields may be sent).
        if "leader_name" in updated_task:
            payload["leader_name"] = updated_task["leader_name"]
        if "leader_assigned" in updated_task:
            payload["leader_assigned"] = updated_task["leader_assigned"]
        if "assignedTo" in updated_task and isinstance(updated_task.get("assignedTo"), str):
            payload["assignedTo"] = updated_task["assignedTo"]

        # Allow updating flattened contacted_person fields
        if "contacted_person" in updated_task:
            cp = updated_task["contacted_person"] or {}
            if isinstance(cp, dict):
                if "name"  in cp: payload["contacted_person_name"]  = cp["name"]
                if "email" in cp: payload["contacted_person_email"] = cp["email"]
                if "phone" in cp: payload["contacted_person_phone"] = cp["phone"]

        payload["updated_at"] = datetime.utcnow().isoformat()

        result = supabase.table("Tasks").update(payload).eq("_id", task_id).execute()
        if not result.data:
            raise HTTPException(status_code=500, detail="Failed to update task")

        changed_fields = ", ".join(
            field for field in sorted(payload) if field != "updated_at"
        ) or "details"
        log_activity(
            current_user.get("email", ""),
            "TASK_UPDATED",
            (
                f'Updated task "{result.data[0].get("name") or task_id}" '
                f"({changed_fields})"
            ),
            org_name,
        )

        return {"updatedTask": _format_task_row(result.data[0])}

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"update_task error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Database error: {str(exc)}")


# DELETE /tasks/cleanup-orphaned
@router.delete("/tasks/cleanup-orphaned")
async def cleanup_orphaned_tasks(
    user_email:   Optional[str] = Query(None),
    current_user: dict          = Depends(get_current_user),
):
    """Remove consolidation tasks that no longer have a corresponding consolidation record."""
    try:
        # Case-insensitive match: task types are stored inconsistently
        # ("Consolidation" vs "consolidation"), so an exact-match here would
        # silently skip orphaned tasks saved with a different casing.
        query = (
            supabase.table("Tasks")
            .select("*")
            .ilike('"taskType"', "consolidation")
            .not_.in_("status", ["completed", "cancelled", "deleted"])
        )
        if user_email:
            query = query.eq("assignedfor", user_email.lower())

        rows          = (query.execute().data) or []
        deleted       = 0
        deleted_ids: List[str] = []

        for row in rows:
            task_id          = row.get("_id", "")
            consolidation_id = row.get("consolidation_id")
            person_email     = row.get("contacted_person_email")

            consolidation_exists = False

            if consolidation_id:
                check = (
                    supabase.table("consolidations")
                    .select("_id")
                    .eq("_id", consolidation_id)
                    .neq("status", "removed")
                    .execute()
                )
                consolidation_exists = bool(check.data)

            if not consolidation_exists and person_email:
                check = (
                    supabase.table("consolidations")
                    .select("_id")
                    .eq("person_email", person_email)
                    .neq("status", "removed")
                    .execute()
                )
                consolidation_exists = bool(check.data)

            if not consolidation_exists:
                supabase.table("Tasks").delete().eq("_id", task_id).execute()
                deleted += 1
                deleted_ids.append(task_id)

        return {
            "success":       True,
            "message":       f"Cleaned up {deleted} orphaned consolidation tasks",
            "deleted_count": deleted,
            "deleted_ids":   deleted_ids,
        }

    except Exception as exc:
        logger.error(f"cleanup_orphaned_tasks error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Cleanup error: {str(exc)}")


# Dashboard stats
def _get_period_range(period: str):
    from calendar import monthrange

    # Resolve relative periods on the SAST calendar, matching the date range
    # the Daily Tasks frontend calculates for the same period token.
    today = datetime.now(SAST).date()

    if period == "today":
        return today, today
    if period == "thisWeek":
        start = today - timedelta(days=today.weekday())
        return start, start + timedelta(days=6)
    if period == "thisMonth":
        start = today.replace(day=1)
        _, last_day = monthrange(today.year, today.month)
        return start, today.replace(day=last_day)
    if period == "previous7":
        end = today - timedelta(days=1)
        return end - timedelta(days=6), end
    if period == "previousWeek":
        last_monday = today - timedelta(days=today.weekday() + 7)
        return last_monday, last_monday + timedelta(days=6)
    if period == "previousMonth":
        year, month = today.year, today.month - 1
        if month == 0:
            month, year = 12, year - 1
        _, last_day = monthrange(year, month)
        return date(year, month, 1), date(year, month, last_day)

    raise ValueError(f"Invalid period '{period}'")


@router.get("/stats/dashboard-quick")
async def get_dashboard_quick_stats(
    period:       str  = Query("today", regex="^(today|thisWeek|thisMonth|previous7|previousWeek|previousMonth)$"),
    current_user: dict = Depends(get_current_user),
):
    try:
        org_name = _org_name_from_user(current_user)
        if not org_name:
            raise HTTPException(status_code=403, detail="Organization not associated with user")

        is_super_admin = current_user.get("role") == "super_admin"
        start_day, end_day = _get_period_range(period)
        start_str, end_str = start_day.isoformat(), end_day.isoformat()
        end_filter = f"{end_str}T23:59:59.999999"

        def base_query():
            q = supabase.table("Tasks").select("*")
            if not is_super_admin:
                q = q.eq('"Organization"', org_name)
            return q

        # Use the same followup_date window as GET /tasks so the quick task
        # count matches the Daily Tasks list for the same period.
        period_rows    = (base_query().gte("followup_date", start_str).lte("followup_date", end_filter).execute().data) or []
        completed_rows = (base_query().gte("completedAt", start_str).lte("completedAt", end_filter).execute().data) or []
        all_rows       = (supabase.table("Tasks").select('_id,status,"taskType","completedAt"')
                         .eq('"Organization"', org_name).execute().data) or [] if not is_super_admin else \
                         (supabase.table("Tasks").select('_id,status,"taskType","completedAt"').execute().data) or []

        def is_done(status: str) -> bool:
            return (status or "").lower() in ("completed", "done", "closed", "finished")

        def not_excluded(task_type: str) -> bool:
            return (task_type or "") not in EXCLUDED_TASK_TYPES_FROM_COMPLETED

        tasks_due_in_period       = sum(1 for r in period_rows if not is_done(r.get("status", "")))
        tasks_completed_in_period = sum(1 for r in completed_rows if is_done(r.get("status", "")) and not_excluded(r.get("taskType", "")))
        total_completed           = sum(1 for r in all_rows if is_done(r.get("status", "")) and not_excluded(r.get("taskType", "")))
        total_tasks_all           = len(all_rows)

        cons_all  = [r for r in all_rows if (r.get("taskType") or "").lower() == "consolidation"]
        cons_done = sum(1 for r in cons_all if is_done(r.get("status", "")))
        cons_done_in_period = sum(1 for r in completed_rows if (r.get("taskType") or "").lower() == "consolidation" and is_done(r.get("status", "")))

        type_stats: dict = {}
        for r in all_rows:
            tt = r.get("taskType") or "Uncategorized"
            if tt not in type_stats:
                type_stats[tt] = {"total": 0, "completed": 0, "completed_in_period": 0, "due_in_period": 0, "is_excluded": tt in EXCLUDED_TASK_TYPES_FROM_COMPLETED}
            type_stats[tt]["total"] += 1
            if is_done(r.get("status", "")):
                type_stats[tt]["completed"] += 1

        for r in period_rows:
            tt = r.get("taskType") or "Uncategorized"
            if tt in type_stats:
                type_stats[tt]["due_in_period"] += 1

        for r in completed_rows:
            tt = r.get("taskType") or "Uncategorized"
            if tt in type_stats and is_done(r.get("status", "")):
                type_stats[tt]["completed_in_period"] += 1

        for s in type_stats.values():
            s["completion_rate"]           = round(s["completed"] / s["total"] * 100, 2) if s["total"] else 0
            s["completion_rate_in_period"] = round(s["completed_in_period"] / s["due_in_period"] * 100, 2) if s["due_in_period"] else 0

        return {
            "period":                          period,
            "date_range":                      {"start": start_str, "end": end_str},
            "taskCount":                       len(period_rows),
            "tasksDueInPeriod":                tasks_due_in_period,
            "tasksCompletedInPeriod":          tasks_completed_in_period,
            "totalCompletedTasks":             total_completed,
            "consolidationTasks":              len(cons_all),
            "consolidationCompleted":          cons_done,
            "consolidationCompletedInPeriod":  cons_done_in_period,
            "consolidationCompletionRate":     round(cons_done / len(cons_all) * 100, 2) if cons_all else 0,
            "completionRateDueTasks":          round(tasks_completed_in_period / tasks_due_in_period * 100, 2) if tasks_due_in_period else 0,
            "overallCompletionRate":           round(total_completed / total_tasks_all * 100, 2) if total_tasks_all else 0,
            "taskTypeBreakdown":               type_stats,
            "totalTaskTypesFound":             len(type_stats),
            "excludedTaskTypes":               EXCLUDED_TASK_TYPES_FROM_COMPLETED,
            "timestamp":                       datetime.utcnow().isoformat(),
        }

    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"get_dashboard_quick_stats error: {exc}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Error fetching quick stats: {str(exc)}")