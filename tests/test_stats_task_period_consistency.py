import re
from datetime import datetime, timezone
from types import SimpleNamespace

from supabase_helpers import supabase_stats


def _matches_or_expression(task, expression):
    """Match a small subset of PostgREST ``or_()`` clauses used by the code."""
    for clause in expression.split(","):
        match = re.match(r'^"?([^".]+)"?\.(eq|ilike)\.(.*)$', clause.strip())
        if not match:
            continue
        column, op, expected = match.groups()
        actual = task.get(column)
        if op == "eq":
            if str(actual).lower() == expected.lower():
                return True
        elif expected.lower() in str(actual or "").lower():
            return True
    return False


class _Query:
    """Tiny Supabase-query stand-in for the Tasks/Users/Task Types tables."""

    def __init__(self, table, tasks):
        self.table = table
        self.tasks = tasks
        self.filters = []
        self.neq_filters = []
        self.or_expression = None
        self.in_filters = []
        self.start = None
        self.end = None
        self.want_count = False

    def select(self, *_args, **kwargs):
        self.want_count = bool(kwargs.get("count"))
        return self

    def eq(self, column, value):
        self.filters.append((column, value))
        return self

    def gte(self, column, value):
        self.filters.append((column, (">=", value)))
        return self

    def lte(self, column, value):
        self.filters.append((column, ("<=", value)))
        return self

    def neq(self, column, value):
        self.neq_filters.append((column, value))
        return self

    def or_(self, expression):
        self.or_expression = expression
        return self

    def in_(self, column, values):
        self.in_filters.append((column, set(values)))
        return self

    @property
    def not_(self):
        return self

    def range(self, start, end):
        self.start, self.end = start, end
        return self

    def execute(self):
        if self.table == "Tasks":
            rows = []
            for task in self.tasks:
                keep = True
                for column, value in self.filters:
                    actual = str(task.get(column) or "")
                    if isinstance(value, tuple):
                        op, expected = value
                        if op == ">=" and actual < expected:
                            keep = False
                        if op == "<=" and actual > expected:
                            keep = False
                    elif actual != str(value):
                        keep = False
                for column, values in self.in_filters:
                    if str(task.get(column) or "") not in values:
                        keep = False
                if self.or_expression and not _matches_or_expression(task, self.or_expression):
                    keep = False
                for column, value in self.neq_filters:
                    actual = task.get(column)
                    # PostgREST's ``<> value`` also drops NULL rows.
                    if actual is None or str(actual) == str(value):
                        keep = False
                if keep:
                    rows.append(task)
            if self.start is not None:
                rows = rows[self.start:self.end + 1]
            return SimpleNamespace(data=rows, count=len(rows))
        if self.table in ("Users", "Task Types"):
            return SimpleNamespace(data=[], count=0)
        if self.table == "events":
            return SimpleNamespace(data=[], count=0)
        raise AssertionError(f"Unexpected table queried: {self.table}")


class _Supabase:
    def __init__(self, tasks):
        self.tasks = tasks

    def table(self, name):
        return _Query(name, self.tasks)

    def rpc(self, *_args, **_kwargs):
        return SimpleNamespace(execute=lambda: SimpleNamespace(data=[]))


def _task(task_id, due, *, status="open", completed=None, created="2026-12-01T08:00:00"):
    return {
        "_id": task_id,
        "name": task_id,
        "taskType": "Follow Up",
        "followup_date": due,
        "completedAt": completed,
        "created_at": created,
        "status": status,
        "assignedfor": "leader@example.com",
        "assigned_to_email": "leader@example.com",
        "Organization": "Active Church",
    }


def test_comprehensive_only_includes_tasks_due_in_period(monkeypatch):
    tasks = [
        # Due in the period -> shown on Daily Tasks and Stats.
        _task("due-open", "2026-12-14T09:00:00"),
        _task(
            "due-completed",
            "2026-12-14T18:00:00",
            status="completed",
            completed="2026-12-14T19:00:00",
        ),
        # Stored as a date-only value (older rows) -> still due that day.
        _task("due-date-only", "2026-12-14"),
        # Created in the period but due later -> must NOT appear in the list.
        _task("created-only", "2026-12-20T09:00:00"),
        # Completed in the period but due before it -> must NOT appear either.
        _task(
            "completed-only",
            "2026-12-13T09:00:00",
            status="completed",
            completed="2026-12-14T10:00:00",
        ),
        # Due after the period.
        _task("due-later", "2026-12-15T09:00:00"),
    ]
    monkeypatch.setattr(supabase_stats, "supabase", _Supabase(tasks))

    result = supabase_stats.sb_get_dashboard_comprehensive(
        period="custom",
        start_date="2026-12-14",
        end_date="2026-12-14",
        org_filter={"Organization": "Active Church"},
    )

    overview = result["overview"]
    assert overview["total_Tasks_in_period"] == 3
    assert overview["Tasks_due_in_period"] == 3
    assert overview["Tasks_completed_in_period"] == 1
    assert {task["_id"] for task in result["allTasks"]} == {
        "due-open",
        "due-completed",
        "due-date-only",
    }


def test_comprehensive_includes_special_tasks_created_in_period(monkeypatch):
    tasks = [
        _task("due-open", "2026-12-14T09:00:00"),
        # Special/consolidation task created in the period but due later.
        # Daily Tasks lists it via /tasks/my-special-tasks, so Stats must too.
        {
            **_task(
                "special-created",
                "2026-12-20T09:00:00",
                created="2026-12-14T10:00:00",
            ),
            "is_consolidation_task": True,
            "consolidation_source": "cell_consolidation",
            "source_display": "Cell consolidation",
        },
        # A normal task created in the period but due later stays excluded.
        _task("created-only", "2026-12-20T09:00:00", created="2026-12-14T10:00:00"),
        # Manual special tasks are excluded by /tasks/my-special-tasks.
        {
            **_task("special-manual", "2026-12-20T09:00:00"),
            "is_consolidation_task": True,
            "source_display": "Manual",
        },
    ]
    monkeypatch.setattr(supabase_stats, "supabase", _Supabase(tasks))

    result = supabase_stats.sb_get_dashboard_comprehensive(
        period="custom",
        start_date="2026-12-14",
        end_date="2026-12-14",
        org_filter={"Organization": "Active Church"},
    )

    overview = result["overview"]
    assert {task["_id"] for task in result["allTasks"]} == {
        "due-open",
        "special-created",
    }
    # Only the task whose due date is in the period counts as "due".
    assert overview["Tasks_due_in_period"] == 1
    assert overview["total_Tasks_in_period"] == 2


def test_quick_task_count_uses_due_date_period(monkeypatch):
    tasks = [
        _task("due-open", "2026-12-14T09:00:00"),
        _task(
            "due-completed",
            "2026-12-14T18:00:00",
            status="completed",
            completed="2026-12-14T19:00:00",
        ),
        # Due in a later month but created in December -> excluded from count.
        _task("created-only", "2027-01-05T09:00:00", created="2026-12-14T08:00:00"),
    ]
    monkeypatch.setattr(supabase_stats, "supabase", _Supabase(tasks))

    result = supabase_stats.sb_get_dashboard_quick(
        period="2026-12",
        org_filter={"Organization": "Active Church"},
    )

    assert result["taskCount"] == 2
    assert result["TasksCompletedInPeriod"] == 1


def test_period_tokens_use_sast_calendar(monkeypatch):
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            # 23:30 UTC on 13 Dec is already 01:30 on 14 Dec in SAST.
            value = cls(2026, 12, 13, 23, 30, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)

    monkeypatch.setattr(supabase_stats, "datetime", FrozenDateTime)

    start, end = supabase_stats._period_range("today")

    assert start.date().isoformat() == "2026-12-14"
    assert end.date().isoformat() == "2026-12-14"
