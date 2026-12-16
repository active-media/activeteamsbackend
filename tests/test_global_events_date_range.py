import asyncio

import events


def test_global_event_sessions_are_filtered_by_requested_date_range(monkeypatch):
    query_calls = []

    class FakeResponse:
        def __init__(self, data):
            self.data = data

        def execute(self):
            return self

    class FakeQuery:
        def select(self, *_args):
            return self

        def in_(self, *_args):
            return self

        def eq(self, *_args):
            return self

        def gte(self, field, value):
            query_calls.append(("gte", field, value))
            return self

        def lte(self, field, value):
            query_calls.append(("lte", field, value))
            return self

        def execute(self):
            return FakeResponse([
                {
                    "event_id": "event-1",
                    "session_id": "00000000-0000-0000-0000-000000000001",
                    "session_date": "2026-12-11",
                    "event_name": "Friday Service",
                    "event_type_name": "Global Events",
                    "is_global": True,
                },
            ])

    class FakeSupabase:
        def rpc(self, function_name, _params=None):
            assert function_name == "get_global_events"
            return FakeResponse([
                {"event_id": "event-1", "event_name": "Friday Service"},
            ])

        def table(self, _table):
            return FakeQuery()

    monkeypatch.setattr(events, "supabase", FakeSupabase())
    monkeypatch.setattr(events, "_get_event_type_id", lambda *_args: None)
    monkeypatch.setattr(events, "_get_event_type_category", lambda *_args: "general")

    response = asyncio.run(
        events.get_other_events(
            current_user={"role": "admin", "email": "admin@example.test"},
            page=1,
            limit=500,
            status=None,
            event_type=None,
            search=None,
            personal=None,
            start_date="2026-12-07",
            end_date="2026-12-13",
            day=None,
            show_all_dates=False,
            is_global=True,
        )
    )

    assert query_calls == [
        ("gte", "session_date", "2026-12-07"),
        ("lte", "session_date", "2026-12-13"),
    ]
    assert len(response["events"]) == 1
    assert response["events"][0]["session_id"] == "00000000-0000-0000-0000-000000000001"

