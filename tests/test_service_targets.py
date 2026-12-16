from datetime import date
from types import SimpleNamespace

from supabase_helpers import service_targets


def test_service_target_report_uses_global_event_actuals_rpc(monkeypatch):
    calls = {}

    class FakeQuery:
        def __init__(self, rows):
            self.rows = rows

        def select(self, *_args):
            return self

        def eq(self, *_args):
            return self

        def execute(self):
            return SimpleNamespace(data=self.rows)

    class FakeSupabase:
        def table(self, name):
            assert name == "service_targets"
            return FakeQuery([
                {
                    "leader_name": "Alex Leader",
                    "target_count": 12,
                    "week_identifier": "2025-W06",
                },
                {
                    "leader_name": "Other Leader",
                    "target_count": 8,
                    "week_identifier": "2025-W06",
                    "service": "sunday",
                },
            ])

        def rpc(self, function_name, params):
            calls["function_name"] = function_name
            calls["params"] = params
            return self

        def execute(self):
            return SimpleNamespace(data=[{"name": "Alex Leader", "actual": 9}])

    monkeypatch.setattr(service_targets, "supabase", FakeSupabase())

    result = service_targets.sb_get_service_target_report(
        "2025-W06",
        {"Organization": "Example Org"},
        session_id="00000000-0000-0000-0000-000000000001",
        actuals_service="friday",
    )

    assert calls == {
        "function_name": "get_service_actuals",
        "params": {
            "p_names": ["Alex Leader"],
            "p_session_id": "00000000-0000-0000-0000-000000000001",
        },
    }
    assert result["targets"][0]["actual"] == 9
    assert result["targets"][0]["service"] == "Friday"
    assert "actual" not in result["targets"][1]


def test_global_service_session_requires_global_and_valid_session_date(monkeypatch):
    class FakeQuery:
        def select(self, *_args):
            return self

        def eq(self, *_args):
            return self

        def limit(self, *_args):
            return self

        def execute(self):
            return SimpleNamespace(data=[{
                "session_id": "session-1",
                "session_date": "2025-02-07",
                "is_global": True,
            }])

    class FakeSupabase:
        def table(self, name):
            assert name == "event_sessions"
            return FakeQuery()

    monkeypatch.setattr(service_targets, "supabase", FakeSupabase())

    assert service_targets.sb_get_global_service_session("session-1") == {
        "session_date": date(2025, 2, 7),
    }
