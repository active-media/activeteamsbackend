import asyncio
from datetime import datetime

import pytest
from fastapi import HTTPException

import events
from auth.models import EventCreate


class FakeQuery:
    def __init__(self, client, table):
        self.client = client
        self.table_name = table
        self.filters = {}
        self.payload = None

    def select(self, *_args, **_kwargs):
        return self

    def eq(self, field, value):
        self.filters[field] = value
        return self

    def in_(self, field, values):
        self.filters[field] = values
        return self

    def limit(self, *_args):
        return self

    def insert(self, payload):
        self.payload = payload
        return self

    def execute(self):
        if self.table_name == "event_types":
            return FakeResult([{
                "event_type_id": "event-type-id",
                "name": "Cells",
                "is_ticketed": False,
            }])
        if self.table_name == "People":
            if "Email" in self.filters:
                emails = self.filters["Email"]
                if not isinstance(emails, list):
                    emails = [emails]
                return FakeResult(
                    [self.client.leader]
                    if self.client.leader.get("Email") in emails
                    else []
                )
            if "_id" in self.filters:
                ids = self.filters["_id"]
                if not isinstance(ids, list):
                    ids = [ids]
                return FakeResult([
                    self.client.ancestors[person_id]
                    for person_id in ids
                    if person_id in self.client.ancestors
                ])
            return FakeResult([])
        if self.table_name == "events":
            self.client.inserted_event = self.payload
            return FakeResult([{"event_id": "created-event-id"}])
        if self.table_name == "event_sessions":
            self.client.inserted_session = self.payload
            return FakeResult([{"session_id": "created-session-id"}])
        raise AssertionError(f"Unexpected table: {self.table_name}")


class FakeResult:
    def __init__(self, data):
        self.data = data


class FakeSupabase:
    def __init__(self, leader, ancestors=None):
        self.leader = leader
        self.ancestors = ancestors or {}
        self.inserted_event = None
        self.inserted_session = None

    def table(self, table_name):
        return FakeQuery(self, table_name)


def _event_create():
    return EventCreate(
        eventTypeName="Cells",
        eventName="Test Cell",
        date=datetime(2026, 12, 2, 19, 0),
        recurring_day=["Wednesday"],
        location="Test location",
        eventLeader="Test Leader",
        eventLeaderEmail="leader@example.test",
    )


def test_create_cell_persists_selected_leaders_person_id(monkeypatch):
    person_id = "8e714c9a-61d0-41fb-a6c5-6033cb4dc387"
    fake_supabase = FakeSupabase({
        "_id": "legacy-person-id",
        "person_id": person_id,
        "Name": "Test",
        "Surname": "Leader",
        "Email": "leader@example.test",
        "Leader @1": "Legacy Leader One",
        "Leader @12": "Legacy Leader Twelve",
        "Leader @144": "Legacy Leader 144",
        "Leader @1728": "Legacy Leader 1728",
        "LeaderPath[0]": "leader-1",
        "LeaderPath[1]": "leader-12",
        "LeaderPath[2]": "leader-144",
        "LeaderPath[3]": "leader-1728",
    }, ancestors={
        "leader-1": {"_id": "leader-1", "Name": "Leader", "Surname": "One"},
        "leader-12": {"_id": "leader-12", "Name": "Leader", "Surname": "Twelve", "Email": "leader12@example.test"},
        "leader-144": {"_id": "leader-144", "Name": "Leader", "Surname": "144"},
        "leader-1728": {"_id": "leader-1728", "Name": "Leader", "Surname": "1728"},
    })
    monkeypatch.setattr(events, "supabase", fake_supabase)

    result = asyncio.run(events.create_event(
        _event_create(),
        {"org_id": "test-org", "Organization": "Test Org"},
    ))

    assert result["id"] == "created-event-id"
    assert fake_supabase.inserted_event["person_id"] == person_id
    assert fake_supabase.inserted_event["running"] is True
    assert fake_supabase.inserted_event["leader_at_1"] == "Leader One"
    assert fake_supabase.inserted_event["leader_at_12"] == "Leader Twelve"
    assert fake_supabase.inserted_event["leader_at_12_email"] == "leader12@example.test"


def test_fetch_cell_leader_fields_includes_all_current_levels(monkeypatch):
    person = {
        "_id": "selected-leader",
        "Email": "leader@example.test",
        "Leader @1": "Legacy Leader One",
        "Leader @12": "Legacy Leader Twelve",
        "Leader @144": "Legacy Leader 144",
        "Leader @1728": "Legacy Leader 1728",
        "LeaderPath[0]": "leader-1",
        "LeaderPath[1]": "leader-12",
        "LeaderPath[2]": "leader-144",
        "LeaderPath[3]": "leader-1728",
    }
    ancestors = {
        "leader-1": {"_id": "leader-1", "Name": "Leader", "Surname": "One"},
        "leader-12": {"_id": "leader-12", "Name": "Leader", "Surname": "Twelve", "Email": "leader12@example.test"},
        "leader-144": {"_id": "leader-144", "Name": "Leader", "Surname": "144"},
        "leader-1728": {"_id": "leader-1728", "Name": "Leader", "Surname": "1728"},
    }
    monkeypatch.setattr(events, "supabase", FakeSupabase(person, ancestors))

    fields = events._fetch_cell_leader_fields([
        {"event_leader_email": "leader@example.test"},
    ])["leader@example.test"]

    assert fields == {
        "leader1": "Leader One",
        "leader12": "Leader Twelve",
        "leader12email": "leader12@example.test",
        "leader144": "Leader 144",
        "leader1728": "Leader 1728",
    }


def test_create_cell_rejects_leader_without_person_id(monkeypatch):
    fake_supabase = FakeSupabase({
        "_id": "legacy-person-id",
        "Name": "Test",
        "Surname": "Leader",
        "Email": "leader@example.test",
        "LeaderPath[1]": None,
    })
    monkeypatch.setattr(events, "supabase", fake_supabase)

    with pytest.raises(HTTPException) as error:
        asyncio.run(events.create_event(
            _event_create(),
            {"org_id": "test-org", "Organization": "Test Org"},
        ))

    assert error.value.status_code == 422
    assert fake_supabase.inserted_event is None
