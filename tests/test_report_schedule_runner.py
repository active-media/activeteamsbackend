from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from reporting_core.router import LEGACY_SCHEDULE_TYPES
from reporting_core.schemas import ReportEnvelope
from supabase_helpers import report_schedule_runner as runner

OWNER_ID = "schedule-owner"


@pytest.fixture(autouse=True)
def scope_scheduled_reports(monkeypatch):
    monkeypatch.setattr(
        "reporting_core.scope.load_people_for_organization",
        lambda _org_filter: [{"_id": OWNER_ID}],
    )

    async def get_envelope(*_args):
        return report_envelope()

    monkeypatch.setattr("reporting_core.router._report_envelope", get_envelope)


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


def test_scheduled_report_fails_closed_with_invalid_owner():
    with pytest.raises(ValueError, match="owner"):
        runner._generate_report({
            "Organization": "Example Org",
            "scope_owner_person_id": "missing-owner",
            "report_type": "cells_graph",
            "format": "pdf",
            "frequency": "weekly",
        })


def test_scheduled_report_without_owner_runs_for_whole_organization(monkeypatch):
    envelope = report_envelope()
    received = []

    async def get_envelope(report_type, scope, period, campus):
        received.append(scope)
        return envelope

    monkeypatch.setattr("reporting_core.router._report_envelope", get_envelope)
    monkeypatch.setattr("reporting_core.pdf_export.build_report_pdf", lambda _envelope: b"%PDF-test")

    result = runner._generate_report({
        "Organization": "Example Org",
        "report_type": "cells_graph",
        "format": "pdf",
        "frequency": "weekly",
    })

    assert result == b"%PDF-test"
    assert len(received) == 1
    assert received[0].org_filter == {"Organization": "Example Org"}
    assert received[0].visible_leader_ids is None
    assert received[0].scope_owner_person_id is None


def test_scheduled_pdf_uses_report_envelope_and_works_inside_running_loop(monkeypatch):
    envelope = report_envelope()
    rendered = []
    received = []

    async def get_envelope(report_type, scope, period, campus):
        received.append((
            report_type, scope.org_filter, scope.visible_leader_ids,
            scope.scope_owner_person_id, period.token, campus,
        ))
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
        "scope_owner_person_id": OWNER_ID,
    }

    async def generate():
        return runner._generate_report(schedule)

    assert asyncio.run(generate()) == b"%PDF-test"
    assert received == [(
        "cells_graph", {"Organization": "Example Org"}, {OWNER_ID},
        OWNER_ID, "previousMonth", None,
    )]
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
        "scope_owner_person_id": OWNER_ID,
    })

    assert result == b"%PDF-test"
    assert received == [canonical]


def test_scheduled_cells_xlsx_uses_exporter_date_parameter_names(monkeypatch):
    received = []

    def build_cells_excel(*args):
        received.append(args)
        return b"xlsx-bytes"

    monkeypatch.setattr("reporting_core.router.build_cells_excel", build_cells_excel)
    monkeypatch.setattr(
        "reporting_core.periods.resolve_period",
        lambda *_args: SimpleNamespace(
            start=datetime(2025, 2, 1).date(),
            end=datetime(2025, 2, 28).date(),
        ),
    )

    result = runner._generate_report({
        "report_type": "cells_graph",
        "format": "xlsx",
        "frequency": "monthly",
        "Organization": "Example Org",
        "scope_owner_person_id": OWNER_ID,
    })

    assert result == b"xlsx-bytes"
    assert received == [(
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
        {OWNER_ID},
        None,
    )]


def test_scheduled_school_cell_xlsx_uses_exporter_signature(monkeypatch):
    received = []

    def build_school_cell_excel(org_filter, start_date, end_date, visible_leader_ids=None):
        received.append((org_filter, start_date, end_date, visible_leader_ids))
        return b"xlsx-bytes"

    monkeypatch.setattr("reporting_core.router.build_school_cell_excel", build_school_cell_excel)
    monkeypatch.setattr(
        "reporting_core.periods.resolve_period",
        lambda *_args: SimpleNamespace(
            start=datetime(2025, 2, 1).date(),
            end=datetime(2025, 2, 28).date(),
        ),
    )

    result = runner._generate_report({
        "report_type": "school_cell_report",
        "format": "xlsx",
        "frequency": "monthly",
        "Organization": "Example Org",
        "scope_owner_person_id": OWNER_ID,
    })

    assert result == b"xlsx-bytes"
    assert received == [(
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
        {OWNER_ID},
    )]


@pytest.mark.parametrize(
    ("report_type", "canonical"),
    [
        ("life_class_report", "life_class"),
        ("school_of_leaders_report", "school_of_leaders"),
        ("plan_40_report", "plan_40"),
    ],
)
def test_scheduled_training_xlsx_uses_reporting_exporter(monkeypatch, report_type, canonical):
    received = []

    def build_training_xlsx(report, org_filter, start, end, visible_leader_ids=None):
        received.append((report, org_filter, start, end, visible_leader_ids))
        return b"xlsx-bytes"

    monkeypatch.setattr(
        "report_exports.training_exports.build_training_xlsx",
        build_training_xlsx,
    )
    monkeypatch.setattr(
        "reporting_core.periods.resolve_period",
        lambda *_args: SimpleNamespace(
            token="previousMonth",
            start=datetime(2025, 2, 1).date(),
            end=datetime(2025, 2, 28).date(),
        ),
    )

    result = runner._generate_report({
        "report_type": report_type,
        "format": "xlsx",
        "frequency": "monthly",
        "Organization": "Example Org",
        "scope_owner_person_id": OWNER_ID,
    })

    assert result == b"xlsx-bytes"
    assert received == [(
        canonical,
        {"Organization": "Example Org"},
        "2025-02-01",
        "2025-02-28",
        {OWNER_ID},
    )]


@pytest.mark.parametrize("fmt", ["xlsx", "csv"])
def test_scheduled_twelve_tasks_uses_resolved_period_and_owner_scope(monkeypatch, tmp_path, fmt):
    received = []
    resolved = SimpleNamespace(
        token="previous7",
        start=datetime(2025, 2, 1).date(),
        end=datetime(2025, 2, 7).date(),
    )
    monkeypatch.setattr("reporting_core.periods.resolve_period", lambda *_args: resolved)

    def get_report(*args, **kwargs):
        received.append((args, kwargs))
        return {"rows": []}

    monkeypatch.setattr("reporting_core.router.sb_get_twelve_tasks_report", get_report)
    if fmt == "xlsx":
        output_path = tmp_path / "report.xlsx"

        def export_report(_report, path):
            from pathlib import Path
            Path(path).write_bytes(b"xlsx-bytes")

        monkeypatch.setattr("reporting_core.router.export_twelve_tasks_xlsx", export_report)

    result = runner._generate_report({
        "report_type": "twelve_tasks_report",
        "format": fmt,
        "frequency": "daily",
        "Organization": "Example Org",
        "scope_owner_person_id": OWNER_ID,
    })

    if fmt == "xlsx":
        assert result == b"xlsx-bytes"
        assert received[0][0][0] == "previous7"
        assert received[0] == (
            (
                "previous7",
                {"Organization": "Example Org"},
                None,
                datetime(2025, 2, 1).date(),
                datetime(2025, 2, 7).date(),
                {OWNER_ID},
                False,
            ),
            {},
        )
    else:
        assert result.startswith(b"Cells")
        assert received == []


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
    delivered_schedules = []
    monkeypatch.setattr(
        runner.report_schedules_helpers,
        "mark_schedule_run",
        lambda schedule_id, **kwargs: recorded_runs.append((schedule_id, kwargs)),
    )

    def fail_delivery(delivery_schedule):
        delivered_schedules.append(delivery_schedule)
        raise RuntimeError("EmailJS rejected the message")

    monkeypatch.setattr(
        "supabase_helpers.scheduled_report_delivery.deliver_scheduled_report",
        fail_delivery,
    )

    summary = runner.run_due_schedules()

    assert summary["processed"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 1
    assert delivered_schedules[0]["next_run_at"] == recorded_runs[0][1]["next_run_at"]
    assert recorded_runs[0][1]["status"] == "error"
    assert recorded_runs[0][1]["error"] == "EmailJS rejected the message"
