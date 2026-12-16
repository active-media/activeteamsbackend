from types import SimpleNamespace

import pytest

from auth import email_utils
from supabase_helpers import scheduled_report_delivery as delivery


class FakeBucket:
    def __init__(self, calls, *, fail_previous_delete=False):
        self.calls = calls
        self.fail_previous_delete = fail_previous_delete

    def upload(self, path, content, options):
        self.calls.append(("upload", path, content, options))

    def create_signed_url(self, path, expires_in):
        self.calls.append(("signed_url", path, expires_in))
        return {"signedURL": f"{delivery.SUPABASE_URL}{delivery.SIGNED_OBJECT_PREFIX}{path}?token=signed"}

    def remove(self, paths):
        path = paths[0]
        self.calls.append(("remove", path))
        if self.fail_previous_delete and path == "schedule-1/previous.pdf":
            raise RuntimeError("previous object is already missing")
        return [{"name": path}]


class FakeAdmin:
    def __init__(self, calls, *, update_data=None):
        self.calls = calls
        self.bucket = FakeBucket(calls)
        self.update_data = [{"id": "schedule-1"}] if update_data is None else update_data

    @property
    def storage(self):
        return self

    def from_(self, name):
        assert name == delivery.BUCKET_NAME
        return self.bucket

    def table(self, name):
        assert name == "report_schedules"
        return self

    def update(self, payload):
        self.calls.append(("update_payload", payload))
        return self

    def eq(self, column, value):
        assert (column, value) == ("id", "schedule-1")
        return self

    def select(self, columns):
        assert columns == "id"
        return self

    def execute(self):
        self.calls.append(("update",))
        return SimpleNamespace(data=self.update_data)


def _schedule():
    return {
        "id": "schedule-1",
        "report_type": "cells_graph",
        "format": "pdf",
        "next_run_at": "2026-12-10T05:00:00+00:00",
        "recipients": ["one@example.test", "two@example.test"],
        "report_link": f"{delivery.SUPABASE_URL}{delivery.PUBLIC_OBJECT_PREFIX}schedule-1/previous.pdf",
    }


def test_next_run_email_datetime_is_formatted_in_sast():
    assert delivery._format_next_run("2026-12-10T05:00:00Z") == (
        "Thursday, 10 December 2026 at 07:00 SAST"
    )


def _configure_delivery(monkeypatch, *, send_report, update_data=None):
    calls = []
    admin = FakeAdmin(calls, update_data=update_data)
    monkeypatch.setattr(delivery, "supabase_admin", admin)
    monkeypatch.setattr(
        "supabase_helpers.report_schedule_runner._generate_report",
        lambda _schedule: b"%PDF-report",
    )

    def record_send(**kwargs):
        calls.append(("email", kwargs["to_email"]))
        return send_report(**kwargs)

    monkeypatch.setattr(delivery, "send_report_email", record_send)
    return calls


def test_emailjs_sender_sends_link_parameters_and_raises_for_http_failure(monkeypatch):
    monkeypatch.setenv("EMAILJS_SERVICE_ID", "service-id")
    monkeypatch.setenv("EMAILJS_TEMPLATE_ID", "template-id")
    monkeypatch.setenv("EMAILJS_PUBLIC_KEY", "public-key")
    monkeypatch.setenv("EMAILJS_PRIVATE_KEY", "private-key")
    monkeypatch.setattr(email_utils, "_emailjs_last_request_at", 0)
    monkeypatch.setattr(email_utils.time, "monotonic", lambda: 10)
    posts = []

    class Response:
        status_code = 429
        text = "rate limited"

    def post(url, **kwargs):
        posts.append((url, kwargs))
        return Response()

    monkeypatch.setattr(email_utils.requests, "post", post)

    with pytest.raises(RuntimeError, match="HTTP 429"):
        email_utils.send_report_email(
            "person@example.test",
            "https://reports.test/file.pdf",
            "Cells Graph",
            "Thursday, 10 December 2026 at 07:00 SAST",
        )

    assert posts == [(
        email_utils.EMAILJS_SEND_URL,
        {
            "json": {
                "service_id": "service-id",
                "template_id": "template-id",
                "user_id": "public-key",
                "template_params": {
                    "to_email": "person@example.test",
                    "report_link": "https://reports.test/file.pdf",
                    "report_name": "Cells Graph",
                    "next_run": "Thursday, 10 December 2026 at 07:00 SAST",
                },
                "accessToken": "private-key",
            },
            "timeout": 30,
        },
    )]


def test_delivery_rejects_non_list_recipients(monkeypatch):
    schedule = _schedule()
    schedule["recipients"] = "person@example.test"

    with pytest.raises(ValueError, match="recipients must be a list"):
        delivery.deliver_scheduled_report(schedule)


def test_delivery_sends_to_all_recipients_then_rotates_previous_report(monkeypatch):
    sent = []

    def send_report_email(**kwargs):
        sent.append(kwargs)
        return True

    calls = _configure_delivery(monkeypatch, send_report=send_report_email)

    link = delivery.deliver_scheduled_report(_schedule())

    assert len(sent) == 2
    assert [item["to_email"] for item in sent] == ["one@example.test", "two@example.test"]
    assert all(item["report_link"] == link for item in sent)
    assert all(item["report_name"] == "Cells Graph" for item in sent)
    assert all(item["next_run"] == "Thursday, 10 December 2026 at 07:00 SAST" for item in sent)
    assert calls[0][0] == "upload"
    assert calls[1] == ("signed_url", calls[1][1], delivery.SIGNED_URL_EXPIRES_IN_SECONDS)
    assert [call[0] for call in calls[2:4]] == ["email", "email"]
    assert calls[4] == ("remove", "schedule-1/previous.pdf")
    assert calls[-1] == ("update",)


def test_delivery_removes_new_file_and_preserves_old_link_if_no_email_succeeds(monkeypatch):
    calls = _configure_delivery(
        monkeypatch,
        send_report=lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("EmailJS down")),
    )

    with pytest.raises(RuntimeError, match="EmailJS delivery failed for 2 of 2"):
        delivery.deliver_scheduled_report(_schedule())

    removes = [call[1] for call in calls if call[0] == "remove"]
    assert len(removes) == 1
    assert removes[0].startswith("schedule-1/")
    assert removes[0] != "schedule-1/previous.pdf"
    assert not any(call[0] == "update" for call in calls)


def test_partial_recipient_failure_keeps_new_file_and_preserves_old_link(monkeypatch):
    sent_count = 0

    def send_report_email(**_kwargs):
        nonlocal sent_count
        sent_count += 1
        if sent_count == 1:
            raise RuntimeError("recipient unavailable")
        return True

    calls = _configure_delivery(monkeypatch, send_report=send_report_email)

    with pytest.raises(RuntimeError, match="EmailJS delivery failed for 1 of 2"):
        delivery.deliver_scheduled_report(_schedule())

    assert not any(call[0] == "remove" for call in calls)
    assert not any(call[0] == "update" for call in calls)


def test_previous_file_deletion_failure_does_not_fail_delivery(monkeypatch):
    calls = _configure_delivery(monkeypatch, send_report=lambda **_kwargs: True)
    admin = delivery.supabase_admin
    admin.bucket.fail_previous_delete = True

    link = delivery.deliver_scheduled_report(_schedule())

    assert ".pdf?token=signed" in link
    assert any(call[0] == "update" for call in calls)


def test_report_link_update_failure_is_a_delivery_failure_and_keeps_new_file(monkeypatch):
    calls = _configure_delivery(
        monkeypatch,
        send_report=lambda **_kwargs: True,
        update_data=[],
    )

    with pytest.raises(RuntimeError, match="report_link could not be saved"):
        delivery.deliver_scheduled_report(_schedule())

    assert calls[-1] == ("update",)
    assert [call[1] for call in calls if call[0] == "remove"] == [
        "schedule-1/previous.pdf",
    ]
