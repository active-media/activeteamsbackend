from supabase_helpers import service_checkin_routes
from supabase_helpers.service_checkin_routes import _attach_attendee_leaders


def test_history_rows_get_leaders_when_mongo_ids_differ_from_person_ids():
    attendees = [
        {
            "person_id": "person-uuid",
            "mongo_person_id": "mongo-person-id",
            "email": "visitor@example.com",
            "leader_at_1": "Gavin Enslin",
            "leader_at_12": "Nash Bobo Mbankumuna",
            "leader_at_144": "Kayla Enslin",
        }
    ]
    new_people = [
        {
            "mongo_id": "MONGO-PERSON-ID",
            "email": "other@example.com",
        }
    ]
    consolidations = [
        {
            "person_id": "unmatched-id",
            "person_email": "VISITOR@example.com",
        }
    ]

    _attach_attendee_leaders(new_people, attendees)
    _attach_attendee_leaders(consolidations, attendees)

    expected_leaders = {
        "leader_at_1": "Gavin Enslin",
        "leader_at_12": "Nash Bobo Mbankumuna",
        "leader_at_144": "Kayla Enslin",
    }
    for field, leader in expected_leaders.items():
        assert new_people[0][field] == leader
        assert consolidations[0][field] == leader


def test_history_leader_enrichment_preserves_existing_leader_values(monkeypatch):
    rows = [{"person_id": "person-uuid", "leader_at_12": "Existing leader"}]
    attendees = [
        {
            "person_id": "person-uuid",
            "leader_at_1": "Gavin Enslin",
            "leader_at_12": "Different leader",
        }
    ]
    monkeypatch.setattr(
        service_checkin_routes,
        "get_person_leader_fields",
        lambda _person_id: None,
    )

    _attach_attendee_leaders(rows, attendees)

    assert rows[0]["leader_at_1"] == "Gavin Enslin"
    assert rows[0]["leader_at_12"] == "Existing leader"


def test_history_rows_resolve_leaders_from_person_profile_when_attendee_is_blank(monkeypatch):
    rows = [{"mongo_id": "mongo-person-id"}]
    attendees = [
        {
            "mongo_person_id": "mongo-person-id",
            "leader_at_1": "",
            "leader_at_12": None,
            "leader_at_144": "-",
        }
    ]
    lookup_calls = []

    def get_profile(person_id):
        lookup_calls.append(person_id)
        return {
            "Leader @1": "Gavin Enslin",
            "Leader @12": "Nash Bobo Mbankumuna",
            "Leader @144": "Kayla Enslin",
        }

    monkeypatch.setattr(service_checkin_routes, "get_person_leader_fields", get_profile)

    _attach_attendee_leaders(rows, attendees)

    assert rows[0]["leader_at_1"] == "Gavin Enslin"
    assert rows[0]["leader_at_12"] == "Nash Bobo Mbankumuna"
    assert rows[0]["leader_at_144"] == "Kayla Enslin"
    assert lookup_calls == ["mongo-person-id"]


def test_history_attendee_resolves_missing_leaders_from_person_profile(monkeypatch):
    attendees = [
        {
            "person_id": "person-uuid",
            "mongo_person_id": "mongo-person-id",
            "leader_at_1": None,
            "leader_at_12": "Kenny Bebel",
            "leader_at_144": "-",
        }
    ]
    lookup_calls = []

    def get_profile(person_id):
        lookup_calls.append(person_id)
        return {
            "Leader @1": "Gavin Enslin",
            "Leader @12": "Different leader",
            "Leader @144": "Austin Mwelwa",
        }

    monkeypatch.setattr(service_checkin_routes, "get_person_leader_fields", get_profile)

    _attach_attendee_leaders(attendees, attendees)

    assert attendees[0]["leader_at_1"] == "Gavin Enslin"
    assert attendees[0]["leader_at_12"] == "Kenny Bebel"
    assert attendees[0]["leader_at_144"] == "Austin Mwelwa"
    assert lookup_calls == ["person-uuid"]


def test_history_rows_reuse_profile_lookup_between_tabs(monkeypatch):
    first_tab = [{"person_id": "person-uuid"}]
    second_tab = [{"person_id": "person-uuid"}]
    lookup_calls = []

    def get_profile(person_id):
        lookup_calls.append(person_id)
        return {"Leader @12": "Nash Bobo Mbankumuna"}

    monkeypatch.setattr(service_checkin_routes, "get_person_leader_fields", get_profile)
    profile_cache = {}

    _attach_attendee_leaders(first_tab, [], profile_cache)
    _attach_attendee_leaders(second_tab, [], profile_cache)

    assert first_tab[0]["leader_at_12"] == "Nash Bobo Mbankumuna"
    assert second_tab[0]["leader_at_12"] == "Nash Bobo Mbankumuna"
    assert lookup_calls == ["person-uuid"]
