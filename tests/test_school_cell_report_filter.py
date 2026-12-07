from supabase_helpers import excel_export, school_cell_report


class FakeResult:
    def __init__(self, data):
        self.data = data


class Query:
    def __init__(self, rows):
        self.rows = rows

    def select(self, *_args):
        return self

    def gte(self, *_args):
        return self

    def lte(self, *_args):
        return self

    def execute(self):
        return FakeResult(self.rows)


def test_school_cell_fetcher_excludes_regular_cells(monkeypatch):
    rows = [
        {
            "session_date": "2025-02-03",
            "week_identifier": "2025-W06",
            "event_id": "regular-cell",
            "events": {
                "event_type_name": "Cells",
                "is_school_cell": False,
                "Organization": "Example Org",
            },
        },
        {
            "session_date": "2025-02-03",
            "week_identifier": "2025-W06",
            "event_id": "school-cell-by-type",
            "events": {
                "event_type_name": "School Cell",
                "is_school_cell": False,
                "Organization": "Example Org",
            },
        },
        {
            "session_date": "2025-02-03",
            "week_identifier": "2025-W06",
            "event_id": "school-cell-by-flag",
            "events": {
                "event_type_name": "Cells",
                "is_school_cell": True,
                "Organization": "Example Org",
            },
        },
    ]

    class Supabase:
        def table(self, _name):
            return Query(rows)

    monkeypatch.setattr("supabase_helpers.supabase_connection.supabase", Supabase())

    result = excel_export._get_weekly_cells_data(
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
        school_cell=True,
    )

    assert [row["event_id"] for row in result] == [
        "school-cell-by-type",
        "school-cell-by-flag",
    ]

    regular_cells = excel_export._get_weekly_cells_data(
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
    )
    assert [row["event_id"] for row in regular_cells] == ["regular-cell"]


def test_school_cell_report_requests_school_cell_rows(monkeypatch):
    calls = []

    def fake_fetch(*args, **kwargs):
        calls.append((args, kwargs))
        return []

    monkeypatch.setattr(excel_export, "_get_weekly_cells_data", fake_fetch)

    result = school_cell_report.sb_get_school_cell_report(
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
    )

    assert calls == [(
        ({"Organization": "Example Org"}, "2025-02-01", "2025-02-28", None),
        {"school_cell": True},
    )]
    assert result == {"weeklyData": [], "leaders": []}


def test_school_cell_report_groups_by_monday_and_sorts_chronologically(monkeypatch):
    rows = [
        {
            "session_date": "2026-12-07",
            "week_identifier": "2026-12-07",
            "event_id": "monday-cell",
            "event_name": "Monday Cell",
            "event_leader": "Alex",
            "checked_in_count": 14,
        },
        {
            "session_date": "2026-12-08",
            "week_identifier": "2026-12-06",
            "event_id": "tuesday-cell",
            "event_name": "Tuesday Cell",
            "event_leader": "Blair",
            "checked_in_count": 0,
        },
        {
            "session_date": "2026-12-14",
            "week_identifier": "2026-12-13",
            "event_id": "next-week-cell",
            "event_name": "Next Week Cell",
            "event_leader": "Casey",
            "checked_in_count": 5,
        },
    ]
    monkeypatch.setattr(excel_export, "_get_weekly_cells_data", lambda *_args, **_kwargs: rows)

    result = school_cell_report.sb_get_school_cell_report(
        None,
        "2026-12-07",
        "2026-12-20",
    )

    assert result["weeklyData"] == [
        {
            "week_identifier": "2026-12-07",
            "event_name": "Monday Cell",
            "cell_count": 2,
            "attendance": 14,
        },
        {
            "week_identifier": "2026-12-14",
            "event_name": "Next Week Cell",
            "cell_count": 1,
            "attendance": 5,
        },
    ]


def test_school_cell_excel_requests_school_cell_rows(monkeypatch):
    calls = []

    def fake_build(*args, **kwargs):
        calls.append((args, kwargs))
        return b"xlsx"

    monkeypatch.setattr(excel_export, "build_cells_excel", fake_build)

    result = school_cell_report.build_school_cell_excel(
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
    )

    assert result == b"xlsx"
    assert calls == [(
        ({"Organization": "Example Org"}, "2025-02-01", "2025-02-28", None),
        {"school_cell": True},
    )]
