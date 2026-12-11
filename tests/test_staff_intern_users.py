import asyncio

from fastapi import HTTPException
import pytest

import routers.staff_intern as staff_intern


class FakeResult:
    def __init__(self, data):
        self.data = data


class FakeQuery:
    def __init__(self, client, table_name):
        self.client = client
        self.table_name = table_name
        self.filters = []
        self.payload = None
        self.start = 0
        self.end = None
        self.org_filter = None

    def select(self, *_args):
        return self

    def order(self, *_args):
        return self

    def or_(self, condition):
        self.org_filter = condition
        return self

    def range(self, start, end):
        self.start = start
        self.end = end
        return self

    def update(self, payload):
        self.payload = payload
        return self

    def eq(self, field, value):
        self.filters.append((field, value))
        return self

    def execute(self):
        self.client.table_name = self.table_name
        self.client.org_filter = self.org_filter
        if self.payload is not None:
            updated = []
            for row in self.client.users:
                if all(row.get(field) == value for field, value in self.filters):
                    row.update(self.payload)
                    updated.append(row.copy())
            return FakeResult(updated)

        return FakeResult(self.client.users[self.start : self.end + 1])


class FakeSupabase:
    def __init__(self, users):
        self.users = users
        self.table_name = None
        self.org_filter = None

    def table(self, table_name):
        return FakeQuery(self, table_name)


def test_list_staff_intern_users_reads_users_and_preserves_person_id(monkeypatch):
    client = FakeSupabase(
        [
            {
                "_id": "user-1",
                "person_id": "person-1",
                "name": "Ari",
                "surname": "Member",
                "email": "ari@example.test",
                "staffStatus": "intern",
            }
        ]
    )
    monkeypatch.setattr(staff_intern, "get_supabase_admin", lambda: client)

    result = asyncio.run(
        staff_intern.list_staff_intern_users(
            {"role": "admin", "org_id": "org-1", "Organization": "Active Church"}
        )
    )

    assert client.table_name == "Users"
    assert client.org_filter == (
        "org_id.eq.org-1,Organization.ilike.%Active Church%"
    )
    assert result["total"] == 1
    assert result["users"][0] == {
        "_id": "person-1",
        "person_id": "person-1",
        "user_id": "user-1",
        "name": "Ari",
        "surname": "Member",
        "email": "ari@example.test",
        "staffStatus": "intern",
    }


def test_update_staff_intern_classification_writes_users_row(monkeypatch):
    client = FakeSupabase(
        [
            {
                "_id": "user-1",
                "person_id": "person-1",
                "staffStatus": "none",
            }
        ]
    )
    monkeypatch.setattr(staff_intern, "get_supabase_admin", lambda: client)

    result = asyncio.run(
        staff_intern.update_user_staff_intern(
            "user-1",
            {"staffStatus": " STAFF "},
            {"role": "admin"},
        )
    )

    assert client.table_name == "Users"
    assert client.users[0]["staffStatus"] == "staff"
    assert result == {
        "success": True,
        "user_id": "user-1",
        "staffStatus": "staff",
    }


def test_staff_intern_users_endpoints_reject_unauthorized_users(monkeypatch):
    with pytest.raises(HTTPException) as error:
        asyncio.run(staff_intern.list_staff_intern_users({"role": "user"}))

    assert error.value.status_code == 403
