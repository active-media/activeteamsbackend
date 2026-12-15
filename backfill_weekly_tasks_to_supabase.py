import argparse
import os
from datetime import date, datetime, time, timezone
from pathlib import Path

import pytz
from dotenv import load_dotenv
from pymongo import MongoClient
from supabase import create_client

load_dotenv(Path(__file__).with_name(".env"))

ORG = "Active Church"
ORG_ID = "69c63afc4c3e2fdfc5a4840d"  # matches Organizations._id and all existing Tasks rows
START_DATE = date(2026, 12, 7)
END_DATE_EXCLUSIVE = date(2026, 12, 14)
SAST = pytz.timezone("Africa/Johannesburg")
PAGE_SIZE = 1000
INSERT_BATCH_SIZE = 100


def get_supabase_client():
    url = os.getenv("SUPABASE_URL") or os.getenv("VITE_SUPABASE_URL")
    key = (
        os.getenv("SUPABASE_SERVICE_ROLE_KEY")
        or os.getenv("SUPABASE_SECRET_KEY")
        or os.getenv("SUPABASE_SERVICE_KEY")
    )
    if not key and (os.getenv("SUPABASE_KEY") or "").startswith("sb_secret_"):
        key = os.getenv("SUPABASE_KEY")

    if not url or not key:
        raise RuntimeError("Set SUPABASE_URL and a Supabase service-role key in .env")
    return create_client(url, key)


def parse_datetime(value):
    if isinstance(value, dict) and "$date" in value:
        value = value["$date"]
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def is_in_week(value):
    parsed = parse_datetime(value)
    if parsed is None:
        return False

    local_time = parsed.astimezone(SAST)
    start = SAST.localize(datetime.combine(START_DATE, time.min))
    end = SAST.localize(datetime.combine(END_DATE_EXCLUSIVE, time.min))
    return start <= local_time < end


def as_iso(value):
    parsed = parse_datetime(value)
    return parsed.isoformat() if parsed else value


def to_supabase_row(source):
    contacted = source.get("contacted_person") or {}
    if not isinstance(contacted, dict):
        contacted = {}

    source_id = source.get("_id")
    if source_id is None:
        raise ValueError("Source task has no _id; refusing to insert it")

    return {
        "_id": str(source_id),
        "memberID": str(source.get("memberID") or source.get("member_id") or ""),
        "name": source.get("name") or "",
        "taskType": source.get("taskType") or "",
        "followup_date": as_iso(source.get("followup_date")),
        "status": source.get("status") or "Open",
        "assignedfor": source.get("assignedfor") or "",
        "assigned_to_email": source.get("assigned_to_email") or "",
        "type": source.get("type") or "call",
        "contacted_person_name": (
            source.get("contacted_person_name") or contacted.get("name") or ""
        ),
        "contacted_person_email": (
            source.get("contacted_person_email") or contacted.get("email") or ""
        ),
        "contacted_person_phone": (
            source.get("contacted_person_phone") or contacted.get("phone") or ""
        ),
        "created_at": as_iso(source.get("created_at") or source.get("createdAt")),
        "created_by": (
            source.get("created_by")
            or source.get("created_by_email")
            or ""
        ),
        "is_consolidation_task": bool(source.get("is_consolidation_task", False)),
        "Organization": ORG,
        # Always use the known org id so a stray value on an old Mongo
        # document can't trip the Tasks_org_id_fkey constraint.
        "org_id": ORG_ID,
    }


def existing_task_ids(client):
    ids = set()
    offset = 0

    while True:
        rows = (
            client.table("Tasks")
            .select("_id")
            .eq("Organization", ORG)
            .range(offset, offset + PAGE_SIZE - 1)
            .execute()
            .data
            or []
        )
        ids.update(str(row["_id"]) for row in rows if row.get("_id"))
        if len(rows) < PAGE_SIZE:
            return ids
        offset += PAGE_SIZE


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Insert missing tasks. Without this flag, only show a dry run.",
    )
    args = parser.parse_args()

    mongo_uri = os.getenv("MONGO_URI")
    if not mongo_uri:
        raise RuntimeError("Set MONGO_URI in .env")

    mongo = MongoClient(mongo_uri)
    try:
        db = mongo[os.getenv("DB_NAME", "active-teams-db")]
        source_tasks = {}

        for task in db["tasks"].find({"Organization": ORG}):
            followup = task.get("followup_date")
            created = task.get("created_at") or task.get("createdAt")
            if is_in_week(followup) or is_in_week(created):
                source_id = task.get("_id")
                if source_id is None:
                    raise ValueError("Found a matching source task without _id")
                source_tasks[str(source_id)] = task

        supabase = get_supabase_client()
        existing_ids = existing_task_ids(supabase)
        missing = [
            to_supabase_row(task)
            for task_id, task in source_tasks.items()
            if task_id not in existing_ids
        ]

        print(
            f"Week: {START_DATE} through {END_DATE_EXCLUSIVE} (exclusive) | "
            f"Organization: {ORG}"
        )
        print(f"Matching MongoDB tasks: {len(source_tasks)}")
        print(f"Already in Supabase: {len(source_tasks) - len(missing)}")
        print(f"Missing from Supabase: {len(missing)}")

        if not args.apply:
            print("Dry run only. Re-run with --apply to insert the missing tasks.")
            return

        inserted = 0
        for start in range(0, len(missing), INSERT_BATCH_SIZE):
            batch = missing[start : start + INSERT_BATCH_SIZE]
            result = supabase.table("Tasks").insert(batch).execute()
            inserted += len(result.data or [])

        print(f"Inserted {inserted} task(s).")
        if inserted != len(missing):
            raise RuntimeError(
                f"Expected to insert {len(missing)} tasks, but Supabase returned {inserted}"
            )
    finally:
        mongo.close()


if __name__ == "__main__":
    main()