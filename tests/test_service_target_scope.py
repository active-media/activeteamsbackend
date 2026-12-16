from types import SimpleNamespace

from supabase_helpers import service_targets


class TargetQuery:
    def __init__(self, rows):
        self.rows = rows
        self.filters = []

    def select(self, *_args):
        return self

    def eq(self, key, value):
        self.filters.append((key, value))
        return self

    def execute(self):
        rows = self.rows
        for key, value in self.filters:
            rows = [row for row in rows if row.get(key) == value]
        return SimpleNamespace(data=rows)


class TargetClient:
    def __init__(self, rows):
        self.rows = rows

    def table(self, _name):
        return TargetQuery(self.rows)


def test_service_target_scope_filters_rows_before_totals(monkeypatch):
    rows = [
        {"person_id": "leader-1", "leader_name": "Alex Leader", "target_count": 2, "organization": "Org"},
        {"person_id": "child-1", "leader_name": "Jamie Child", "target_count": 3, "organization": "Org"},
        {"person_id": "sibling-1", "leader_name": "Sam Sibling", "target_count": 100, "organization": "Org"},
        {"person_id": "parent-1", "leader_name": "Pat Parent", "target_count": 200, "organization": "Org"},
    ]
    people = [
        {"_id": "leader-1", "Email": "leader@example.test"},
        {"_id": "child-1", "LeaderPath": ["leader-1", "child-1"]},
        {"_id": "sibling-1", "LeaderPath": ["parent-1", "sibling-1"]},
        {"_id": "parent-1"},
    ]
    monkeypatch.setattr(service_targets, "supabase", TargetClient(rows))
    monkeypatch.setattr(
        service_targets,
        "load_people_for_organization",
        lambda _org_filter: people,
    )

    scoped = service_targets.sb_get_service_target_report(
        None,
        {"Organization": "Org"},
        {"leader-1", "child-1"},
    )
    unrestricted = service_targets.sb_get_service_target_report(
        None,
        {"Organization": "Org"},
        None,
    )

    assert {row["person_id"] for row in scoped["targets"]} == {"leader-1", "child-1"}
    assert scoped["total_target"] == 5
    assert scoped["total_targets"] == 2
    assert unrestricted["total_target"] == 305
