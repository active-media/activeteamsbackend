from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from reporting_core.router import LEGACY_SCHEDULE_TYPES
from reporting_core.schemas import ReportEnvelope
from supabase_helpers import report_schedule_runner as runner


def report_envelope():
    return ReportEnvelope.model_validate({
        "meta": {
            "report_type": "cells_graph",
            "title": "Cells Graph",
            "period": {
                "start": "2025-02-01",
                "end": "2025-02-28",
                "label": "February 2025",
                "token": "2025-02",
            },
            "generated_at": "2025-03-01T00:00:00Z",
        },
        "kpis": [{"key": "attendance", "label": "Attendance", "value": 24}],
        "tables": [{
            "key": "cells",
            "title": "Cells",
            "columns": [{"key": "name", "label": "Cell"}],
            "rows": [{"name": "Central Cell"}],
        }],
        "series": [],
    })


def test_report_pdf_renderer_returns_pdf_with_report_data():
    from reporting_core.pdf_export import build_report_pdf

    content = build_report_pdf(report_envelope())

    assert content.startswith(b"%PDF-")
    assert content.rstrip().endswith(b"%%EOF")


def test_scheduled_pdf_uses_report_envelope_and_works_inside_running_loop(monkeypatch):
    envelope = report_envelope()
    rendered = []
    received = []

    async def get_envelope(report_type, scope, period, campus):
        received.append((report_type, scope.org_filter, period.token, campus))
        return envelope

    def render(value):
        rendered.append(value)
        return b"%PDF-test"

    monkeypatch.setattr("reporting_core.router._report_envelope", get_envelope)
    monkeypatch.setattr("reporting_core.pdf_export.build_report_pdf", render)
    schedule = {
        "report_type": "cells_report",
        "format": "pdf",
        "frequency": "monthly",
        "Organization": "Example Org",
    }

    async def generate():
        return runner._generate_report(schedule)

    assert asyncio.run(generate()) == b"%PDF-test"
    assert received == [("cells_graph", {"Organization": "Example Org"}, "previousMonth", None)]
    assert rendered == [envelope]


@pytest.mark.parametrize(
    ("report_type", "canonical"),
    list(LEGACY_SCHEDULE_TYPES.items()),
)
def test_scheduled_pdf_supports_all_report_types(monkeypatch, report_type, canonical):
    received = []
    envelope = report_envelope()

    async def get_envelope(report, *_args):
        received.append(report)
        return envelope

    monkeypatch.setattr("reporting_core.router._report_envelope", get_envelope)
    monkeypatch.setattr("reporting_core.pdf_export.build_report_pdf", lambda _envelope: b"%PDF-test")

    result = runner._generate_report({
        "report_type": report_type,
        "format": "pdf",
        "frequency": "daily",
        "Organization": "Example Org",
    })

    assert result == b"%PDF-test"
    assert received == [canonical]


def test_run_due_schedules_skips_schedules_not_due_today(monkeypatch):
    tomorrow = datetime.now(runner.SAST).date() + timedelta(days=1)
    schedule = {
        "id": "future-schedule",
        "active": True,
        "next_run_at": datetime.combine(
            tomorrow, datetime.min.time(), tzinfo=runner.SAST
        ).isoformat(),
    }
    monkeypatch.setattr(runner.report_schedules_helpers, "list_all_active_schedules", lambda: [schedule])

    class UnexpectedSupabaseCall:
        def table(self, _name):
            raise AssertionError("A future schedule must not be claimed")

    monkeypatch.setattr(runner, "supabase", UnexpectedSupabaseCall())

    summary = runner.run_due_schedules()

    assert summary["processed"] == 0
    assert summary["skipped"] == 1


def test_run_due_schedules_records_delivery_failure_in_failed_total(monkeypatch):
    schedule = {
        "id": "delivery-failure",
        "active": True,
        "next_run_at": (datetime.now(runner.SAST) - timedelta(minutes=1)).isoformat(),
    }
    monkeypatch.setattr(
        runner.report_schedules_helpers,
        "list_all_active_schedules",
        lambda: [schedule],
    )
    monkeypatch.setattr(
        runner.report_schedules_helpers,
        "compute_next_run",
        lambda *_args: (datetime.now(runner.SAST) + timedelta(days=1)).isoformat(),
    )

    class Query:
        def update(self, _payload):
            return self

        def eq(self, *_args):
            return self

        def execute(self):
            return SimpleNamespace(data=[schedule])

    class FakeSupabase:
        def table(self, _name):
            return Query()

    monkeypatch.setattr(runner, "supabase", FakeSupabase())
    recorded_runs = []
    monkeypatch.setattr(
        runner.report_schedules_helpers,
        "mark_schedule_run",
        lambda schedule_id, **kwargs: recorded_runs.append((schedule_id, kwargs)),
    )

    def fail_delivery(_schedule):
        raise RuntimeError("EmailJS rejected the message")

    monkeypatch.setattr(
        "supabase_helpers.scheduled_report_delivery.deliver_scheduled_report",
        fail_delivery,
    )

    summary = runner.run_due_schedules()

    assert summary["processed"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 1
    assert recorded_runs[0][1]["status"] == "error"
    assert recorded_runs[0][1]["error"] == "EmailJS rejected the message"
