import pytest
from fastapi import HTTPException

from reporting_core.scope import (
    build_report_scope,
    filter_rows_to_visible_people,
    visible_person_ids,
)


def test_user_without_organization_gets_403():
    with pytest.raises(HTTPException) as error:
        build_report_scope({"role": "admin"})

    assert error.value.status_code == 403
    assert "Organization" in error.value.detail


@pytest.mark.parametrize("role", ["user", "registrant"])
def test_non_reporting_roles_get_403(role):
    with pytest.raises(HTTPException) as error:
        build_report_scope({"role": role, "Organization": "Example Org"})

    assert error.value.status_code == 403


def test_admin_gets_organization_scope():
    scope = build_report_scope({"role": "admin", "Organization": "Example Org"})

    assert scope.org_filter == {"Organization": "Example Org"}
    assert scope.visible_leader_ids is None


def test_leader_gets_only_own_hierarchy():
    user = {
        "role": "leader",
        "Organization": "Example Org",
        "user_id": "leader-1",
        "email": "leader@example.test",
    }
    people = [
        {"_id": "leader-1", "Email": "leader@example.test", "Name": "Alex Leader"},
        {"_id": "child-1", "LeaderPath": ["leader-1", "child-1"]},
        {"_id": "other-1", "LeaderPath": ["other-1"]},
    ]

    scope = build_report_scope(user, people)

    assert scope.visible_leader_ids == {"leader-1", "child-1"}


def test_leader_without_person_record_fails_closed():
    scope = build_report_scope(
        {"role": "leader", "Organization": "Example Org", "email": "missing@example.test"},
        [],
    )

    assert scope.visible_leader_ids == set()
    assert scope.scope_owner_person_id is None


@pytest.mark.parametrize("role", ["leaderAt12", "leader@12", "leader at 12", "LeaderAt12", "leader"])
def test_leader_role_spellings_resolve_email_and_hierarchy(role):
    user = {
        "role": role,
        "Organization": "Example Org",
        "user_id": "auth-user-1",
        "email": "LEADER@example.test",
    }
    people = [
        {"_id": "leader-1", "Email": "leader@example.test", "Name": "Alex Leader"},
        {"_id": "child-1", "LeaderPath": ["leader-1", "child-1"]},
        {"_id": "sibling-1", "LeaderPath": ["parent-1", "sibling-1"]},
        {"_id": "parent-1", "LeaderPath": ["parent-1"]},
        {"_id": "other-branch", "LeaderPath": ["other-branch"]},
    ]

    scope = build_report_scope(user, people)

    assert scope.visible_leader_ids == {"leader-1", "child-1"}
    assert scope.scope_owner_person_id == "leader-1"


def test_leader_does_not_fall_back_to_person_id_or_name():
    user = {
        "role": "Leader @12",
        "Organization": "Example Org",
        "user_id": "auth-user-1",
        "person_id": "leader-1",
        "email": "missing@example.test",
    }

    people = [{"_id": "leader-1", "Name": "Alex Leader", "Email": "other@example.test"}]
    scope = build_report_scope(user, people)

    assert scope.visible_leader_ids == set()


def test_person_id_aliases_in_leader_path_resolve_to_person_record_ids():
    people = [
        {"_id": "leader-1", "person_id": "leader-person-uuid"},
        {"_id": "child-1", "LeaderPath": ["leader-person-uuid", "child-person-uuid"]},
    ]

    assert visible_person_ids("leader-1", people) == {"leader-1", "child-1"}


def test_exact_name_matching_does_not_match_similar_names():
    people = [
        {"_id": "leader-1", "Email": "leader@example.test"},
        {"_id": "john-smith", "Name": "John", "Surname": "Smith"},
        {"_id": "john-smithson", "Name": "John", "Surname": "Smithson"},
    ]
    rows = [
        {"leader_name": "John Smith"},
        {"leader_name": "John Smithson"},
    ]

    assert filter_rows_to_visible_people(
        rows,
        {"leader-1", "john-smith"},
        people,
        person_id_keys=(),
        identity_keys=("leader_name",),
    ) == [{"leader_name": "John Smith"}]
    assert filter_rows_to_visible_people(rows, None, people) == rows


def test_person_id_prevents_fallback_to_another_visible_name():
    people = [
        {"_id": "leader-1", "Name": "Alex", "Surname": "Leader"},
        {"_id": "sibling-1", "Name": "Sam", "Surname": "Sibling"},
    ]
    rows = [
        {"person_id": "sibling-1", "leader_name": "Alex Leader"},
        {"leader_name": "Alex Leader"},
    ]

    assert filter_rows_to_visible_people(rows, {"leader-1"}, people) == [
        {"leader_name": "Alex Leader"}
    ]