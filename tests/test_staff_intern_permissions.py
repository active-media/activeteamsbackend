from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from auth.utils import get_current_user
from main import app
from routers import staff_intern


@pytest.fixture
def client():
    original_startup = app.router.on_startup
    original_shutdown = app.router.on_shutdown
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def empty_lifespan(application):
        yield

    app.router.on_startup = []
    app.router.on_shutdown = []
    app.router.lifespan_context = empty_lifespan
    app.dependency_overrides.clear()
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client
    app.dependency_overrides.clear()
    app.router.on_startup = original_startup
    app.router.on_shutdown = original_shutdown
    app.router.lifespan_context = original_lifespan


def sign_in(client, user):
    app.dependency_overrides[get_current_user] = lambda: user


VIEW_ROLES = [
    {"role": "admin"},
    {"role": "Admin"},
    {"role": "leader"},
    {"role": "leader@1"},
    {"role": "leaderAt12"},
    {"role": "leader@12"},
    {"role": "user", "is_supreme_admin": True},
    {"role": "superadmin"},
    {"role": "user", "email": "plaatjiessamuel98@gmail.com"},
]

DENIED_ROLES = [
    {"role": "user"},
    {"role": "registrant"},
    {"role": "member"},
    {"role": "Bishop"},
    {"role": "leader144"},
    {"role": ""},
]


def test_allowed_roles_can_view_staff_intern_data():
    for user in VIEW_ROLES:
        assert staff_intern.is_authorized(user) is True, user
        assert staff_intern.is_admin(user) is (user.get("role", "").lower() in {"admin", "superadmin"} or user.get("is_supreme_admin") is True or user.get("email") == "plaatjiessamuel98@gmail.com"), user


def test_other_roles_cannot_view_staff_intern_data():
    for user in DENIED_ROLES:
        assert staff_intern.is_authorized(user) is False, user
        assert staff_intern.is_admin(user) is False, user


def test_only_admins_may_edit_a_saved_target(client, monkeypatch):
    existing = {"id": 7, "person_id": "person-1", "target_count": 10, "actual": 4, "closed": False}
    monkeypatch.setattr(staff_intern, "_fetch_one", lambda *args, **kwargs: existing)

    sign_in(client, {"role": "leaderAt12", "email": "leader@example.test"})
    response = client.put(
        "/staff-intern/targets/person-1",
        json={"service": "friday", "target": 12, "actual": 5},
    )
    assert response.status_code == 403
    assert "admins" in response.json()["detail"].lower()

    sign_in(client, {"role": "admin", "email": "admin@example.test"})
    response = client.put(
        "/staff-intern/targets/person-1",
        json={"service": "friday", "target": 12, "actual": 5},
    )
    assert response.status_code == 200


def test_a_leader_may_set_a_target_for_the_first_time(client, monkeypatch):
    monkeypatch.setattr(staff_intern, "_fetch_one", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        staff_intern,
        "_insert",
        lambda payload: {"id": 11, **payload},
    )

    sign_in(client, {"role": "leader@1", "email": "leader@example.test"})
    response = client.put(
        "/staff-intern/targets/person-1",
        json={"service": "friday", "target": 10, "actual": 0},
    )
    assert response.status_code == 200
    assert response.json()["target"]["id"] == 11


def test_only_admins_may_close_reopen_or_reset_a_target(client, monkeypatch):
    existing = {"id": 7, "person_id": "person-1", "target_count": 10, "actual": 4, "closed": False}
    monkeypatch.setattr(staff_intern, "_fetch_one", lambda *args, **kwargs: existing)
    monkeypatch.setattr(staff_intern, "_update", lambda row_id, patch: {**existing, **patch})
    monkeypatch.setattr(staff_intern, "_delete", lambda row_id: None)

    leader = {"role": "leader", "email": "leader@example.test"}
    sign_in(client, leader)
    assert client.post("/staff-intern/targets/person-1/close", json={"service": "friday"}).status_code == 403
    assert client.post("/staff-intern/targets/person-1/reopen", json={"service": "friday"}).status_code == 403
    assert client.delete("/staff-intern/targets/person-1?service=friday").status_code == 403

    admin = {"role": "admin", "email": "admin@example.test"}
    sign_in(client, admin)
    assert client.post("/staff-intern/targets/person-1/close", json={"service": "friday"}).status_code == 200
    assert client.delete("/staff-intern/targets/person-1?service=friday").status_code == 200


def test_unprivileged_roles_are_rejected_by_the_api(client):
    for user in DENIED_ROLES:
        sign_in(client, user)
        response = client.get("/staff-intern/targets")
        assert response.status_code == 403, user


def test_actuals_use_get_service_actuals_rpc(monkeypatch):
    calls = {}

    class FakeSupabase:
        def rpc(self, function_name, params):
            calls["function_name"] = function_name
            calls["params"] = params
            return self

        def execute(self):
            return SimpleNamespace(data=[{"name": "Ada Person", "actual": 7}])

    monkeypatch.setattr(staff_intern, "get_supabase", lambda: FakeSupabase())

    actuals = asyncio.run(
        staff_intern._get_actuals_by_names_and_session(
            ["Ada Person"],
            "00000000-0000-0000-0000-000000000001",
        )
    )

    assert calls == {
        "function_name": "get_service_actuals",
        "params": {
            "p_names": ["Ada Person"],
            "p_session_id": "00000000-0000-0000-0000-000000000001",
        },
    }
    assert actuals == {"Ada Person": 7}


def test_selected_session_actuals_only_replace_its_service(client, monkeypatch):
    rows = [
        {
            "id": 1,
            "person_id": "person-1",
            "service": "friday",
            "week_identifier": "2026-W24",
            "target_count": 5,
            "actual": 1,
        },
        {
            "id": 2,
            "person_id": "person-1",
            "service": "sunday",
            "week_identifier": "2026-W24",
            "target_count": 6,
            "actual": 2,
        },
    ]

    class FakePeopleTable:
        def select(self, *_args):
            return self

        def eq(self, *_args):
            return self

        def limit(self, *_args):
            return self

        def execute(self):
            return SimpleNamespace(data=[{"Name": "Ada", "Surname": "Person"}])

    class FakeAdmin:
        def table(self, *_args):
            return FakePeopleTable()

    async def available_services(_week):
        return {"friday": [{}], "sunday": [{}]}

    async def actuals_for_session(names, session_id):
        assert names == ["Ada Person"]
        assert session_id == "00000000-0000-0000-0000-000000000001"
        return {"Ada Person": 7}

    async def service_info(_week):
        return {}

    monkeypatch.setattr(staff_intern, "_fetch", lambda _week: rows)
    monkeypatch.setattr(staff_intern, "_get_available_services", available_services)
    monkeypatch.setattr(staff_intern, "_get_actuals_by_names_and_session", actuals_for_session)
    monkeypatch.setattr(staff_intern, "_service_info_with_events", service_info)
    monkeypatch.setattr(staff_intern, "_auto_close", lambda _rows: None)
    monkeypatch.setattr(staff_intern, "get_supabase_admin", lambda: FakeAdmin())

    sign_in(client, {"role": "admin", "email": "admin@example.test"})
    response = client.get(
        "/staff-intern/targets",
        params={
            "week": "2026-W24",
            "session_id": "00000000-0000-0000-0000-000000000001",
            "actuals_service": "friday",
        },
    )

    assert response.status_code == 200
    targets = {target["service"]: target for target in response.json()["targets"]}
    assert targets["friday"]["actual"] == 7
    assert targets["sunday"]["actual"] == 2


def test_selected_session_requires_its_service_category(client):
    sign_in(client, {"role": "admin", "email": "admin@example.test"})
    response = client.get(
        "/staff-intern/targets",
        params={
            "session_id": "00000000-0000-0000-0000-000000000001",
        },
    )

    assert response.status_code == 400
    assert "actuals_service" in response.json()["detail"]
