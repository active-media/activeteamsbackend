from datetime import date
from types import SimpleNamespace

from supabase_helpers import supabase_stats


def test_dashboard_new_visitor_count_uses_event_session_totals(monkeypatch):
    events = [{"event_id": "service-1", "event_type_name": "Sunday Service"}]
    sessions = [
        {
            "event_id": "service-1",
            "session_date": "2026-10-04",
            "status": "complete",
            "checked_in_count": 20,
            "new_people_total": 2,
        },
        {
            "event_id": "service-1",
            "session_date": "2026-10-11",
            "status": "complete",
            "checked_in_count": 15,
            "new_people_total": 3,
        },
        {
            "event_id": "service-1",
            "session_date": "2026-09-30",
            "status": "complete",
            "checked_in_count": 99,
            "new_people_total": 50,
        },
        {
            "event_id": "other-event",
            "session_date": "2026-10-18",
            "status": "complete",
            "checked_in_count": 99,
            "new_people_total": 40,
        },
    ]
    session_selects = []
    queried_tables = []

    class Query:
        def __init__(self, table):
            self.table = table
            self.filters = {}

        def select(self, columns, **_kwargs):
            if self.table == "event_sessions":
                session_selects.append(columns)
            return self

        def eq(self, column, value):
            self.filters[column] = value
            return self

        def gte(self, column, value):
            self.filters[column + "_gte"] = value
            return self

        def lte(self, column, value):
            self.filters[column + "_lte"] = value
            return self

        def range(self, _start, _end):
            return self

        def execute(self):
            if self.table == "events":
                rows = events
            elif self.table == "event_sessions":
                rows = [
                    session for session in sessions
                    if all(
                        session.get(column) == value
                        for column, value in self.filters.items()
                        if not column.endswith("_gte") and not column.endswith("_lte")
                    )
                    and session.get("session_date", "") >= self.filters.get("session_date_gte", "")
                    and session.get("session_date", "") <= self.filters.get("session_date_lte", "")
                ]
            elif self.table == "People":
                return SimpleNamespace(data=[], count=0)
            else:
                raise AssertionError(f"Unexpected table queried: {self.table}")
            return SimpleNamespace(data=rows, count=None)

    class Supabase:
        def table(self, name):
            queried_tables.append(name)
            return Query(name)

    monkeypatch.setattr(supabase_stats, "supabase", Supabase())

    result = supabase_stats.sb_get_reporting_dashboard(
        period="2026-10",
        start_date=date(2026, 10, 1),
        end_date=date(2026, 10, 31),
    )

    assert result["new_visitors"] == 5
    assert "new_people_total" in session_selects[0]
    assert "event_new_people" not in queried_tables
