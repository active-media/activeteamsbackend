import os
from datetime import date, datetime, timezone
import pytz

from dotenv import load_dotenv
from supabase import create_client

load_dotenv()

ORG = "Active Church"
EMAIL = "madlanganhlakanipho@gmail.com".lower()
START = date(2026, 12, 7)
END = date(2026, 12, 13)

url = os.getenv("SUPABASE_URL") or os.getenv("VITE_SUPABASE_URL")
key = (
    os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    or os.getenv("SUPABASE_SECRET_KEY")
    or os.getenv("SUPABASE_SERVICE_KEY")
)
if not key and (os.getenv("SUPABASE_KEY") or "").startswith("sb_secret_"):
    key = os.getenv("SUPABASE_KEY")

if not url or not key:
    raise RuntimeError("Set SUPABASE_URL and a service-role key in the backend .env")

client = create_client(url, key)
sast = pytz.timezone("Africa/Johannesburg")
columns = (
    "_id,name,taskType,status,followup_date,created_at,"
    "assignedfor,assigned_to_email,source_display,Organization,"
    "is_consolidation_task,consolidation_source"
)
page_size = 1000


def fetch_all(make_query):
    rows = []
    offset = 0
    while True:
        page = (
            make_query()
            .range(offset, offset + page_size - 1)
            .execute()
            .data
            or []
        )
        rows.extend(page)
        if len(page) < page_size:
            return rows
        offset += page_size


def parse_datetime(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def local_day(value):
    parsed = parse_datetime(value)
    return parsed.astimezone(sast).date() if parsed else None


def in_week(value):
    day = local_day(value)
    return day is not None and START <= day <= END


def is_special(row):
    task_type = str(row.get("taskType") or "").lower()
    source = str(row.get("consolidation_source") or "").lower()
    return (
        row.get("is_consolidation_task") is True
        or any(term in task_type for term in (
            "consolidation", "service follow up", "new person"
        ))
        or source in {"cell_consolidation", "service_consolidation"}
    )


def is_overdue(row, now):
    if str(row.get("status") or "").strip().lower() in {
        "completed", "done", "closed", "finished", "cancelled", "deleted"
    }:
        return False
    due = parse_datetime(row.get("followup_date") or row.get("created_at"))
    return due is not None and due < now


# Scan this organization, and also find email-assigned rows in other organizations.
org_rows = fetch_all(
    lambda: client.table("Tasks").select(columns).eq("Organization", ORG)
)
email_rows = fetch_all(
    lambda: client.table("Tasks").select(columns).or_(
        f"assigned_to_email.ilike.{EMAIL},assignedfor.ilike.{EMAIL}"
    )
)

rows_by_id = {}
for row in org_rows + email_rows:
    rows_by_id[str(row.get("_id"))] = row

now = datetime.now(timezone.utc)
results = []

for row in rows_by_id.values():
    due_in_week = in_week(row.get("followup_date"))
    created_in_week = in_week(row.get("created_at"))
    special = is_special(row)
    overdue = is_overdue(row, now)

    if not (due_in_week or created_in_week or (special and overdue)):
        continue

    assigned_email = str(row.get("assigned_to_email") or "").strip().lower()
    assigned_for = str(row.get("assignedfor") or "").strip().lower()
    org_matches = str(row.get("Organization") or "").strip().lower() == ORG.lower()

    # Include the user's matches and rows in this org with no email assignment.
    if not (
        assigned_email == EMAIL
        or assigned_for == EMAIL
        or (org_matches and not assigned_email)
    ):
        continue

    regular_match = org_matches and assigned_email == EMAIL and due_in_week
    special_match = (
        org_matches
        and assigned_email == EMAIL
        and special
        and str(row.get("source_display") or "").lower() != "manual"
        and (created_in_week or overdue)
    )

    flags = []
    if due_in_week and not regular_match:
        flags.append("regular-task filters would exclude this row")
    if assigned_for == EMAIL and assigned_email != EMAIL:
        flags.append("assignedfor matches, but assigned_to_email does not")
    if special and due_in_week and not special_match:
        flags.append("special-task filters would exclude this row")
    if not org_matches:
        flags.append("Organization does not match")

    results.append((row, flags, regular_match, special_match))

print(f"Week: {START} through {END} | Organization: {ORG} | User: {EMAIL}")
print(f"Relevant rows found: {len(results)}")

for row, flags, regular_match, special_match in results:
    print("-" * 80)
    print(
        f"id={row.get('_id')} | name={row.get('name')} | "
        f"type={row.get('taskType')} | status={row.get('status')}"
    )
    print(
        f"assigned_to_email={row.get('assigned_to_email')} | "
        f"assignedfor={row.get('assignedfor')} | "
        f"Organization={row.get('Organization')}"
    )
    print(
        f"followup_date={row.get('followup_date')} | "
        f"created_at={row.get('created_at')} | "
        f"source_display={row.get('source_display')}"
    )
    print(f"regular endpoint match={regular_match} | special endpoint match={special_match}")
    print("Flags: " + ("; ".join(flags) if flags else "none"))