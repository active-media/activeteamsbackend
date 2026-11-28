import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

import profile_router


class FakeResult:
    def __init__(self, data):
        self.data = data


class FakeQuery:
    def __init__(self, client):
        self.client = client
        self.payload = None

    def select(self, *_args):
        return self

    def update(self, payload):
        self.payload = payload
        return self

    def eq(self, *_args):
        return self

    def limit(self, *_args):
        return self

    def execute(self):
        if self.payload is not None:
            self.client.updated_payload = self.payload
            self.client.user.update(self.payload)
            return FakeResult([{"_id": self.client.user["_id"]}])
        return FakeResult([self.client.user.copy()])


class FakeSupabase:
    def __init__(self, user):
        self.user = user
        self.updated_payload = None

    def table(self, _table_name):
        return FakeQuery(self)


def make_user(**values):
    return {
        "_id": "user-1",
        "email": "member@example.test",
        "name": "Ari",
        "surname": "Member",
        "role": "user",
        **values,
    }


def test_profile_load_succeeds_without_linked_person(monkeypatch):
    client = FakeSupabase(make_user())
    monkeypatch.setattr(profile_router, "_supabase_admin", client)
    monkeypatch.setattr(profile_router, "get_person_leader_fields", lambda _person_id: None)

    profile = asyncio.run(profile_router.get_profile("user-1", {"user_id": "user-1"}))

    assert profile["id"] == "user-1"
    assert profile["leaders"] == {
        "leaderAt1": None,
        "leaderAt12": None,
        "leaderAt144": None,
    }


def test_regular_user_can_update_contact_but_not_managed_fields(monkeypatch):
    client = FakeSupabase(make_user())
    monkeypatch.setattr(profile_router, "_supabase_admin", client)
    monkeypatch.setattr(profile_router, "get_person_leader_fields", lambda _person_id: None)

    asyncio.run(profile_router.update_profile(
        "user-1",
        {"phone_number": "0712345678", "name": "Changed Name", "organization": "Other Church"},
        {"user_id": "user-1", "role": "user"},
    ))

    assert client.updated_payload["phone_number"] == "0712345678"
    assert "name" not in client.updated_payload
    assert "organization" not in client.updated_payload


def test_profile_email_change_is_rejected(monkeypatch):
    client = FakeSupabase(make_user())
    monkeypatch.setattr(profile_router, "_supabase_admin", client)

    with pytest.raises(HTTPException) as error:
        asyncio.run(profile_router.update_profile(
            "user-1",
            {"email": "new@example.test"},
            {"user_id": "user-1", "role": "user"},
        ))

    assert error.value.status_code == 400
    assert client.updated_payload is None


def test_leader_at_role_format_can_update_name():
    assert profile_router._can_manage_profile({"role": "Leader@12"})


def test_leader_at_12_profile_update_saves_name(monkeypatch):
    client = FakeSupabase(make_user())
    monkeypatch.setattr(profile_router, "_supabase_admin", client)
    monkeypatch.setattr(profile_router, "get_person_leader_fields", lambda _person_id: None)

    asyncio.run(profile_router.update_profile(
        "user-1",
        {"name": "New Name"},
        {"user_id": "user-1", "role": "Leader@12"},
    ))

    assert client.updated_payload["name"] == "New Name"


def test_profile_uses_root_path_leader_name_instead_of_cached_label(monkeypatch):
    user = make_user(person_id="person-1", invited_by="")

    class LeaderQuery:
        def __init__(self, table_name):
            self.table_name = table_name
            self.filters = {}

        def select(self, *_args):
            return self

        def eq(self, field, value):
            self.filters[field] = value
            return self

        def limit(self, *_args):
            return self

        def execute(self):
            if self.table_name == "Users":
                return FakeResult([user])
            if self.filters.get("_id") == "person-1":
                return FakeResult([{"LeaderPath[0]": "leader-1"}])
            if self.filters.get("_id") == "leader-1":
                return FakeResult([{"Name": "Correct", "Surname": "Leader"}])
            return FakeResult([])

    class LeaderSupabase:
        def table(self, table_name):
            return LeaderQuery(table_name)

    monkeypatch.setattr(profile_router, "_supabase_admin", LeaderSupabase())
    monkeypatch.setattr(
        profile_router,
        "get_person_leader_fields",
        lambda _person_id: {"Leader @1": "Stale Leader"},
    )

    profile = asyncio.run(profile_router.get_profile("user-1", {"user_id": "user-1"}))

    assert profile["leaders"]["leaderAt1"] == "Correct Leader"
    assert profile["invited_by"] == "Correct Leader"


def test_password_change_requires_and_verifies_current_password(monkeypatch):
    client = FakeSupabase(make_user())
    monkeypatch.setattr(profile_router, "_supabase_admin", client)
    auth_state = {"verified": False, "updated": False}

    def create_auth_client(_url, _key):
        def sign_in(credentials):
            auth_state["verified"] = credentials["password"] == "current-password"
            if not auth_state["verified"]:
                raise RuntimeError("Invalid credentials")

        admin = SimpleNamespace(
            update_user_by_id=lambda _user_id, _values: auth_state.update(updated=True)
        )
        return SimpleNamespace(auth=SimpleNamespace(
            sign_in_with_password=sign_in,
            admin=admin,
        ))

    monkeypatch.setattr(profile_router, "create_client", create_auth_client)

    with pytest.raises(HTTPException) as error:
        asyncio.run(profile_router.change_password(
            "user-1",
            {"currentPassword": "wrong-password", "newPassword": "new-password"},
            {"user_id": "user-1", "supabase_uuid": "auth-1", "role": "user"},
        ))

    assert error.value.status_code == 400
    assert not auth_state["updated"]

    response = asyncio.run(profile_router.change_password(
        "user-1",
        {"currentPassword": "current-password", "newPassword": "new-password"},
        {"user_id": "user-1", "supabase_uuid": "auth-1", "role": "user"},
    ))

    assert response["message"] == "Password updated successfully"
    assert auth_state["verified"]
    assert auth_state["updated"]
