from datetime import date
from types import SimpleNamespace

from Reports import twelve_tasks


class MockSupabaseQuery:
    def __init__(self, client, table):
        self.client = client
        self.table_name = table
        self.filters = []
        self.range_window = None

    def select(self, _columns):
        return self

    def eq(self, column, value):
        self.filters.append(("eq", column, value))
        return self

    def in_(self, column, values):
        self.filters.append(("in", column, values))
        return self

    def gte(self, column, value):
        self.filters.append(("gte", column, value))
        return self

    def lte(self, column, value):
        self.filters.append(("lte", column, value))
        return self

    def range(self, start, end):
        self.range_window = (start, end)
        return self

    def execute(self):
        rows = self.client.tables.get(self.table_name, [])
        self.client.queries.append((self.table_name, list(self.filters)))
        for operation, column, expected in self.filters:
            if operation == "eq":
                rows = [row for row in rows if row.get(column) == expected]
            elif operation == "in":
                rows = [row for row in rows if row.get(column) in expected]
            elif operation == "gte":
                rows = [row for row in rows if str(row.get(column) or "") >= expected]
            elif operation == "lte":
                rows = [row for row in rows if str(row.get(column) or "") <= expected]
        if self.range_window is not None:
            start, end = self.range_window
            rows = rows[start:end + 1]
        return SimpleNamespace(data=rows)


class MockSupabase:
    def __init__(self, targets, people=(), users=(), tasks=()):
        self.tables = {
            "twelve_tasks_targets": list(targets),
            "People": list(people),
            "Users": list(users),
            "Tasks": list(tasks),
        }
        self.queries = []

    def table(self, name):
        return MockSupabaseQuery(self, name)


ORG = "Active Church"
WEEK_START = date(2026, 11, 2)
WEEK_END = date(2026, 11, 8)
MONTH_START = date(2026, 11, 1)
MONTH_END = date(2026, 11, 30)


def target(person_id, value, week="2026-W45", organization=ORG, is_default=False):
    return {
        "person_id": person_id,
        "target": value,
        "week_identifier": week,
        "organization": organization,
        "is_default": is_default,
    }


def person(person_id):
    return {
        "_id": person_id,
        "Name": f"Name {person_id}",
        "Surname": "Person",
        "Gender": "Female",
        "Email": f"{person_id}@example.test",
    }


def admin_user(person_id, name, surname, email):
    return {
        "_id": person_id,
        "name": name,
        "surname": surname,
        "gender": "Female",
        "email": email,
    }


def task(person_id, followup_date, status="Open", organization=ORG):
    return {
        "status": status,
        "memberID": person_id,
        "assigned_to_email": f"{person_id}@example.test",
        "followup_date": followup_date,
        "Organization": organization,
    }


def report_for(monkeypatch, supabase, period, start, end, org=ORG):
    monkeypatch.setattr(twelve_tasks, "supabase", supabase)
    return twelve_tasks.sb_get_twelve_tasks_report(
        period=period,
        org_filter={"Organization": org},
        start_date=start,
        end_date=end,
    )


def test_this_week_returns_three_admin_targets(monkeypatch):
    supabase = MockSupabase(
        targets=[
            target("person-1", 10),
            target("person-2", 40),
            target("person-3", 10),
        ],
        people=[person("person-1"), person("person-2"), person("person-3")],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert len(report["rows"]) == 3
    assert {row["person_id"]: row["target"] for row in report["rows"]} == {
        "person-1": 10,
        "person-2": 40,
        "person-3": 10,
    }
    target_query = next(filters for table, filters in supabase.queries if table == "twelve_tasks_targets")
    assert ("in", "week_identifier", ["2026-W45"]) in target_query


def test_this_month_includes_admin_targets_from_overlapping_weeks(monkeypatch):
    supabase = MockSupabase(
        targets=[
            target("person-1", 10),
            target("person-2", 40),
            target("person-3", 10),
        ],
        people=[person("person-1"), person("person-2"), person("person-3")],
    )

    report = report_for(monkeypatch, supabase, "thisMonth", MONTH_START, MONTH_END)

    assert len(report["rows"]) == 3
    assert {row["person_id"]: row["target"] for row in report["rows"]} == {
        "person-1": 10,
        "person-2": 40,
        "person-3": 10,
    }
    target_query = next(filters for table, filters in supabase.queries if table == "twelve_tasks_targets")
    assert (
        "in",
        "week_identifier",
        ["2026-W44", "2026-W45", "2026-W46", "2026-W47", "2026-W48", "2026-W49"],
    ) in target_query


def test_month_sums_multiple_week_targets_and_actuals_per_person(monkeypatch):
    supabase = MockSupabase(
        targets=[
            target("person-1", 8, week="2026-W45"),
            target("person-1", 12, week="2026-W46"),
        ],
        people=[person("person-1")],
        tasks=[
            task("person-1", "2026-11-03T10:00:00+00:00"),
            task("person-1", "2026-11-12T10:00:00+00:00"),
        ],
    )

    report = report_for(monkeypatch, supabase, "thisMonth", MONTH_START, MONTH_END)

    assert len(report["rows"]) == 1
    assert report["rows"][0]["person_id"] == "person-1"
    assert report["rows"][0]["target"] == 20
    assert report["rows"][0]["this_week"] == 2
    assert report["rows"][0]["week_identifier"] == "2026-W45, 2026-W46"


def test_actuals_match_daily_tasks_assignee_email_to_admin_person(monkeypatch):
    supabase = MockSupabase(
        targets=[target("admin-user-1", 10)],
        users=[admin_user("admin-user-1", "Gloire", "Tsina", "gloire@example.test")],
        tasks=[
            {
                **task("creator", "2026-11-03T10:00:00+00:00", status="Open"),
                "assigned_to_email": "gloire@example.test",
            },
        ],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert report["rows"] == [
        {
            "person_id": "admin-user-1",
            "name": "Gloire Tsina",
            "gender": "Female",
            "week_identifier": "2026-W45",
            "last_week": 0,
            "target": 10,
            "this_week": 1,
        },
    ]


def test_actuals_count_tasks_assigned_to_target_person(monkeypatch):
    supabase = MockSupabase(
        targets=[target("target-person", 10)],
        users=[admin_user("target-person", "Target", "Person", "target@example.test")],
        tasks=[
            {
                **task("capturing-person", "2026-11-03T10:00:00+00:00"),
                "assigned_to_user_id": "target-person",
                "assignedfor": "target@example.test",
                "assigned_to_email": "target@example.test",
            },
        ],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert report["rows"][0]["this_week"] == 1


def test_admin_weekly_actuals_match_assigned_to_email(monkeypatch):
    supabase = MockSupabase(
        targets=[],
        users=[admin_user("target-person", "Target", "Person", "target@example.test")],
        tasks=[
            {
                **task("capturing-person", "2026-11-03T10:00:00+00:00"),
                "assignedfor": "target@example.test",
                "assigned_to_email": "target@example.test",
            },
        ],
    )
    monkeypatch.setattr(twelve_tasks, "supabase", supabase)

    actuals = twelve_tasks.sb_get_twelve_tasks_actuals_for_week(
        "2026-W45",
        org_filter={"Organization": ORG},
        person_ids=["target-person"],
    )

    assert actuals == {"target-person": 1}


def test_actuals_fetch_all_matching_task_pages(monkeypatch):
    supabase = MockSupabase(
        targets=[],
        users=[admin_user("target-person", "Target", "Person", "target@example.test")],
        tasks=[
            {
                "assigned_to_email": "target@example.test",
                "followup_date": "2026-11-03T10:00:00+00:00",
                "Organization": ORG,
            }
            for _ in range(1001)
        ],
    )
    monkeypatch.setattr(twelve_tasks, "supabase", supabase)

    actuals = twelve_tasks.sb_get_twelve_tasks_actuals_for_week(
        "2026-W45",
        org_filter={"Organization": ORG},
        person_ids=["target-person"],
    )

    assert actuals == {"target-person": 1001}


def test_scoped_twelve_tasks_hides_unowned_defaults_and_other_branches(monkeypatch):
    targets = [
        target("leader-1", 3),
        target("child-1", 5),
        target("sibling-1", 20),
        target("parent-1", 30),
        target(None, 100, is_default=True),
    ]
    people = [
        {**person("leader-1"), "LeaderPath": ["parent-1", "leader-1"]},
        {**person("child-1"), "LeaderPath": ["parent-1", "leader-1", "child-1"]},
        {**person("sibling-1"), "LeaderPath": ["parent-1", "sibling-1"]},
        {**person("parent-1"), "LeaderPath": ["parent-1"]},
    ]
    mock = MockSupabase(targets, people=people)
    monkeypatch.setattr(twelve_tasks, "supabase", mock)
    monkeypatch.setattr(
        twelve_tasks,
        "load_people_for_organization",
        lambda _org_filter: people,
    )

    report = twelve_tasks.sb_get_twelve_tasks_report(
        period="thisWeek",
        org_filter={"Organization": ORG},
        start_date=WEEK_START,
        end_date=WEEK_END,
        visible_leader_ids={"leader-1", "child-1"},
    )

    assert {row["person_id"] for row in report["rows"]} == {"leader-1", "child-1"}


def test_actuals_count_captured_tasks_by_followup_date_regardless_of_status(monkeypatch):
    supabase = MockSupabase(
        targets=[target("person-1", 12)],
        people=[person("person-1")],
        tasks=[
            task("person-1", "2026-11-03T10:00:00+00:00", status="Completed"),
            task("person-1", "2026-11-04T10:00:00+00:00", status="Open"),
            task("person-1", "2026-11-05T10:00:00+00:00", status="Done"),
        ],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert report["rows"][0]["this_week"] == 3


def test_actuals_follow_daily_tasks_assignee_email_and_exclude_out_of_period(monkeypatch):
    supabase = MockSupabase(
        targets=[target("person-1", 12)],
        people=[person("person-1")],
        tasks=[
            {
                "status": "Open",
                "memberID": "",
                "assigned_to_user_id": "person-1",
                "assigned_to_email": "someone-else@example.test",
                "followup_date": "2026-11-03T10:00:00+00:00",
                "Organization": ORG,
            },
            task("person-1", "2026-11-04T10:00:00+00:00"),
            {
                "status": "completed",
                "memberID": "person-1",
                "assigned_to_email": "someone-else@example.test",
                "followup_date": "2026-10-31T23:59:59+00:00",
                "Organization": ORG,
            },
        ],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert report["rows"][0]["this_week"] == 1


def test_actuals_include_last_day_and_zero_task_targets(monkeypatch):
    supabase = MockSupabase(
        targets=[target("person-1", 5), target("person-2", 5)],
        people=[person("person-1"), person("person-2")],
        tasks=[task("person-1", "2026-11-08T23:59:59.999999+00:00")],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert {row["person_id"]: row["this_week"] for row in report["rows"]} == {
        "person-1": 1,
        "person-2": 0,
    }
    task_query = next(filters for table, filters in supabase.queries if table == "Tasks")
    assert any(operation == "lte" and column == "followup_date" for operation, column, _ in task_query)


def test_targets_outside_month_return_period_empty_state(monkeypatch):
    supabase = MockSupabase(
        targets=[target("person-1", 22, week="2026-W43")],
        people=[person("person-1")],
    )

    report = report_for(monkeypatch, supabase, "thisMonth", MONTH_START, MONTH_END)

    assert report["rows"] == []
    assert report["empty_state"] == "No tasks set for this period"


def test_targets_from_other_organizations_are_isolated(monkeypatch):
    supabase = MockSupabase(
        targets=[
            target("person-other", 99, organization="Other Org"),
        ],
        people=[person("person-other")],
    )

    report = report_for(monkeypatch, supabase, "thisWeek", WEEK_START, WEEK_END)

    assert report["rows"] == []
    assert report["empty_state"] == "No tasks set for this week"
    target_query = next(filters for table, filters in supabase.queries if table == "twelve_tasks_targets")
    assert ("eq", "organization", ORG) in target_query
