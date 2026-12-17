from __future__ import annotations

import asyncio
import csv
import io
import logging
import os
import tempfile
import time
from dataclasses import replace
from datetime import date
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response

from Reports.twelve_tasks import sb_get_twelve_tasks_report, export_twelve_tasks_xlsx
from report_exports.training_exports import (
    TRAINING_REPORT_TYPES, build_training_view, build_training_xlsx, load_training,
)
from report_exports import build_report as build_export_report
from report_exports.staff_data import fetch_staff_report, fetch_staff_intern_service_targets
from report_exports.staff_interns_youth import build_view as staff_view
from report_exports.staff_interns_youth import build_staff_intern_view
from supabase_helpers.excel_export import build_cells_excel
from supabase_helpers.school_cell_report import sb_get_school_cell_report, build_school_cell_excel
from supabase_helpers.service_targets import (
    sb_get_global_service_session,
    sb_get_service_target_report,
)
from supabase_helpers.supabase_connection import supabase_admin
from supabase_helpers.supabase_stats import sb_get_reporting_dashboard

from .cells_drilldown import cell_payload, fetch_cell_sessions, leader_payload

from .envelope import (
    cells_graph_envelope,
    dashboard_envelope,
    school_cell_envelope,
    service_target_envelope,
    training_envelope,
    twelve_tasks_envelope,
)
from .periods import ResolvedPeriod, period_to_week_ids, resolve_period
from .schemas import (
    DashboardEnvelope,
    ReportCatalogItem,
    ReportErrorResponse,
    ReportEnvelope,
    ReportNotImplementedResponse,
    ReportRunRecord,
)
from .scope import ReportScope, downline_ids, ensure_visible, get_report_scope, load_scope_people
from auth.utils import get_current_user


logger = logging.getLogger(__name__)
router = APIRouter(prefix="/reporting", tags=["Reporting API"])

# Reporting results are expensive to compute for wide date ranges (a full
# year scans thousands of sessions). Cache them longer so repeat views and
# dashboard drill-downs don't re-trigger the heavy query and hit Render's
# request timeout.
_REPORT_CACHE_TTL_SECONDS = 300
_report_cache: dict[str, tuple[float, Any]] = {}


def _report_cache_key(
    scope: ReportScope,
    report_type: str,
    period: ResolvedPeriod,
    campus: str | None,
    variant: str = "",
) -> str:
    visible = ""
    if scope.visible_leader_ids is not None:
        visible = str(sum(1 for _ in scope.visible_leader_ids))
    org = (scope.org_filter or {}).get("Organization") or (scope.org_filter or {}).get("organization") or ""
    return "|".join([
        report_type,
        period.token,
        period.start.isoformat(),
        period.end.isoformat(),
        str(campus or ""),
        str(org),
        str(scope.role),
        str(scope.user_id),
        str(scope.scope_owner_person_id or ""),
        visible,
        "super" if scope.is_super else "scoped",
        variant,
    ])

PERIOD_TOKENS = [
    "today", "thisWeek", "thisMonth", "previous7", "previousWeek",
    "previousMonth", "thisQuarter", "yearly", "YYYY-MM",
]
REPORT_CATALOG = [
    ReportCatalogItem(
        report_type="twelve_tasks", title="Twelve Tasks",
        description="Completed task counts for tracked people and targets.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="cells_graph", title="Cells Graph",
        description="Cell attendance and active-cell trends.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}, {"name": "campus"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="life_class", title="Life Class",
        description="Life Class attendance report.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}, {"name": "campus"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="school_of_leaders", title="School of Leaders",
        description="School of Leaders attendance report.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}, {"name": "campus"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="plan_40", title="Plan 40",
        description="Plan 40 progress report.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}, {"name": "campus"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="staff_interns_youth", title="Staff/Interns/Youth",
        description="Staff, interns, and youth report.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}, {"name": "campus"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="school_cell", title="School Cell",
        description="Weekly School Cell attendance and leader summary.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
    ReportCatalogItem(
        report_type="service_target", title="Service Target",
        description="Weekly leader service targets.",
        params=[{"name": "period", "allowed_values": PERIOD_TOKENS}, {"name": "start_date"}, {"name": "end_date"}],
        supports_export=["csv", "xlsx"], implemented=True,
    ),
]
CATALOG_BY_TYPE = {item.report_type: item for item in REPORT_CATALOG}
LEGACY_SCHEDULE_TYPES = {
    "overall_church_performance": "cells_graph",
    "cells_report": "cells_graph",
    "life_class_report": "life_class",
    "school_of_leaders_report": "school_of_leaders",
    "plan_40_report": "plan_40",
    "school_cell_report": "school_cell",
    "service_target_report": "service_target",
    "twelve_tasks_report": "twelve_tasks",
    "staff_interns_youth_report": "staff_interns_youth",
}
NOT_IMPLEMENTED_RESPONSE = {
    501: {
        "model": ReportNotImplementedResponse,
        "description": "The report or requested export is not implemented.",
    }
}
COMMON_ERROR_RESPONSES = {
    status_code: {"model": ReportErrorResponse, "description": description}
    for status_code, description in {
        401: "Authentication is required.",
        403: "The user role or organization scope is not permitted.",
        422: "The request parameters are invalid.",
        500: "The report could not be calculated or retrieved.",
    }.items()
}
REPORT_ERROR_RESPONSES = {**COMMON_ERROR_RESPONSES, **NOT_IMPLEMENTED_RESPONSE}
REPORT_ERROR_RESPONSES[404] = {
    "model": ReportErrorResponse,
    "description": "The requested report type or report run was not found.",
}
EXPORT_RESPONSES = {
    **REPORT_ERROR_RESPONSES,
    200: {
        "description": "CSV or XLSX report download.",
        "content": {
            "text/csv": {"schema": {"type": "string"}},
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": {
                "schema": {"type": "string", "format": "binary"}
            },
        },
    },
}


def _not_implemented(report_type: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=501,
        detail={"code": "not_implemented", "report_type": report_type, "message": message},
    )


def _resolved_period(period: str | None, start_date: str | None, end_date: str | None) -> ResolvedPeriod:
    return resolve_period(period, start_date, end_date)


def _dates(period: ResolvedPeriod) -> tuple[str, str]:
    return period.start.isoformat(), period.end.isoformat()


def _organization_scope(scope: ReportScope, organization: str | None) -> ReportScope:
    if scope.is_super and organization:
        return replace(scope, org_filter={"Organization": organization})
    return scope


async def _apply_scope_view(scope: ReportScope, view: str | None, current_user: dict) -> ReportScope:
    """Allow admins/super admins to toggle between org-wide and personal/downline view."""
    mode = str(view or "").strip().lower()
    if mode not in {"personal", "my", "disciples", "downline", "self"}:
        return scope
    role = _normal_role(scope.role)
    if not (scope.is_super or role == "admin"):
        return scope
    try:
        org_filter = scope.org_filter
        if not org_filter:
            organization = current_user.get("Organization") or current_user.get("organization")
            if organization:
                org_filter = {"Organization": str(organization).strip()}
        people = await asyncio.to_thread(load_people_for_organization, org_filter or {})
        personal = build_report_scope(current_user, people)
        # Keep selected org context for super admins.
        if scope.org_filter and personal.org_filter is None:
            personal = replace(personal, org_filter=scope.org_filter)
        # If no person record was resolved, return an empty personal scope (not org-wide).
        return personal
    except Exception:
        logger.exception("Unable to resolve personal reporting scope")
        return replace(scope, visible_leader_ids=set())


async def _dashboard_data(
    scope: ReportScope,
    period: ResolvedPeriod,
    campus: str | None,
    event_type_filter: str | None = None,
) -> dict:
    start, end = _dates(period)
    return await asyncio.to_thread(
        sb_get_reporting_dashboard,
        period.token,
        scope.org_filter,
        campus,
        scope.visible_leader_ids,
        date.fromisoformat(start),
        date.fromisoformat(end),
        event_type_filter,
    )


async def _service_target_data(
    scope: ReportScope,
    period: ResolvedPeriod,
    session_id: UUID | None = None,
    actuals_service: str | None = None,
) -> dict:
    if bool(session_id) != bool(actuals_service):
        raise HTTPException(
            status_code=400,
            detail="session_id and actuals_service must be provided together",
        )

    selected_week = None
    if session_id and actuals_service:
        try:
            session = await asyncio.to_thread(
                sb_get_global_service_session,
                str(session_id),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        service_date = session["session_date"]
        expected_service = {4: "friday", 6: "sunday"}.get(service_date.weekday())
        if expected_service != actuals_service:
            raise HTTPException(
                status_code=400,
                detail="actuals_service must match the selected event's Friday or Sunday date",
            )
        if not period.start <= service_date <= period.end:
            raise HTTPException(
                status_code=422,
                detail="Selected event must fall within the report date range",
            )
        iso_year, iso_week, _ = service_date.isocalendar()
        selected_week = f"{iso_year}-W{iso_week:02d}"

    rows = []
    for week_id in period_to_week_ids(period):
        selected_session = (
            {"session_id": str(session_id), "actuals_service": actuals_service}
            if session_id and week_id == selected_week
            else {}
        )
        result = await asyncio.to_thread(
            sb_get_service_target_report,
            week_id,
            scope.org_filter,
            scope.visible_leader_ids,
            **selected_session,
        )
        rows.extend(result.get("targets") or [])
    return {
        "targets": rows,
        "total_target": sum(row.get("target_count") or 0 for row in rows),
        "total_targets": len(rows),
    }


async def _twelve_tasks_data(
    scope: ReportScope,
    period: ResolvedPeriod,
    nullable_targets: bool = True,
) -> dict:
    if scope.is_super and not scope.org_filter:
        raise HTTPException(
            status_code=422,
            detail="organization is required to run the Twelve Tasks report",
        )
    return await asyncio.to_thread(
        sb_get_twelve_tasks_report,
        period.token,
        scope.org_filter,
        None,
        period.start,
        period.end,
        scope.visible_leader_ids,
        nullable_targets,
    )


async def _optional_dashboard_data(section: str, data_awaitable):
    try:
        return await data_awaitable
    except Exception:
        logger.exception("Unable to calculate reporting dashboard %s data", section)
        return None


async def _staff_intern_data(scope: ReportScope, period: ResolvedPeriod) -> dict:
    start, end = _dates(period)
    return await asyncio.to_thread(
        fetch_staff_intern_service_targets,
        scope.org_filter,
        start,
        end,
        scope.visible_leader_ids,
    )


async def _report_envelope(
    report_type: str,
    scope: ReportScope,
    period: ResolvedPeriod,
    campus: str | None,
    session_id: UUID | None = None,
    actuals_service: str | None = None,
) -> ReportEnvelope:
    if report_type not in CATALOG_BY_TYPE:
        raise HTTPException(status_code=404, detail=f"Unknown report_type '{report_type}'")
    if not CATALOG_BY_TYPE[report_type].implemented:
        raise _not_implemented(report_type, f"The {report_type} report is not implemented.")
    if report_type != "service_target" and (session_id or actuals_service):
        raise HTTPException(
            status_code=400,
            detail="Global event actuals are only supported by the service_target report",
        )

    try:
        if report_type in TRAINING_REPORT_TYPES:
            start, end = _dates(period)
            data = await asyncio.to_thread(
                load_training, report_type, scope.org_filter, start, end, scope.visible_leader_ids
            )
            return training_envelope(
                report_type, CATALOG_BY_TYPE[report_type].title, build_training_view(report_type, data), period
            )
        if report_type == "staff_interns_youth":
            start, end = _dates(period)
            payload, staff_intern = await asyncio.gather(
                asyncio.to_thread(
                    fetch_staff_report, scope.org_filter, start, end, scope.visible_leader_ids
                ),
                asyncio.to_thread(
                    fetch_staff_intern_service_targets, scope.org_filter, start, end, scope.visible_leader_ids
                ),
            )
            view = staff_view(payload)
            staff_intern_view = build_staff_intern_view(staff_intern)
            view["kpis"] = [*view["kpis"], *staff_intern_view["kpis"]]
            view["tables"] = [*view["tables"], *staff_intern_view["tables"]]
            view["series"] = [*view["series"], *staff_intern_view["series"]]
            return training_envelope(report_type, CATALOG_BY_TYPE[report_type].title, view, period)
        if report_type == "twelve_tasks":
            return twelve_tasks_envelope(await _twelve_tasks_data(scope, period), period)
        if report_type == "school_cell":
            start, end = _dates(period)
            data = await asyncio.to_thread(
                sb_get_school_cell_report, scope.org_filter, start, end, scope.visible_leader_ids
            )
            return school_cell_envelope(data, period)
        if report_type == "service_target":
            return service_target_envelope(
                await _service_target_data(scope, period, session_id, actuals_service),
                period,
            )
        # Cells Graph report: scope attendance/trends to cells only (not all
        # services/events) so the numbers reflect cell activity specifically.
        data = await _dashboard_data(scope, period, campus, event_type_filter="cells")
        return cells_graph_envelope(data, period, campus)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to calculate report %s", report_type)
        raise HTTPException(status_code=500, detail=f"Unable to calculate report '{report_type}'") from exc


@router.get(
    "/catalog",
    response_model=list[ReportCatalogItem],
    responses=COMMON_ERROR_RESPONSES,
)
async def get_report_catalog(scope: ReportScope = Depends(get_report_scope)):
    return REPORT_CATALOG


@router.get("/dashboard", response_model=DashboardEnvelope, responses=COMMON_ERROR_RESPONSES)
async def get_reporting_dashboard(
    period: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    campus: str | None = Query(None, min_length=1, max_length=120),
    organization: str | None = Query(None, min_length=1, max_length=120),
    view: str | None = Query(None, pattern="^(all|personal|my|disciples|downline|self)$"),
    current_user: dict = Depends(get_current_user),
    scope: ReportScope = Depends(get_report_scope),
):
    scope = _organization_scope(scope, organization)
    scope = await _apply_scope_view(scope, view, current_user)
    resolved = _resolved_period(period, start_date, end_date)
    cache_key = _report_cache_key(scope, "dashboard", resolved, campus)
    cached = _report_cache.get(cache_key)
    if cached and (time.monotonic() - cached[0]) < _REPORT_CACHE_TTL_SECONDS:
        return cached[1]
    try:
        data, service_data, twelve_data, staff_intern_data = await asyncio.gather(
            _dashboard_data(scope, resolved, campus),
            _optional_dashboard_data("Service Target", _service_target_data(scope, resolved)),
            _optional_dashboard_data("Twelve Tasks", _twelve_tasks_data(scope, resolved)),
            _optional_dashboard_data("Staff/Interns", _staff_intern_data(scope, resolved)),
        )
        result = dashboard_envelope(data, resolved, campus, service_data, twelve_data)
        _report_cache[cache_key] = (time.monotonic(), result)
        return result
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to calculate reporting dashboard")
        raise HTTPException(status_code=500, detail="Unable to calculate reporting dashboard") from exc


@router.get("/reports/{report_type}", response_model=ReportEnvelope, responses=REPORT_ERROR_RESPONSES)
async def get_report(
    report_type: str,
    period: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    campus: str | None = Query(None, min_length=1, max_length=120),
    organization: str | None = Query(None, min_length=1, max_length=120),
    session_id: UUID | None = Query(None),
    actuals_service: str | None = Query(None, pattern="^(friday|sunday)$"),
    view: str | None = Query(None, pattern="^(all|personal|my|disciples|downline|self)$"),
    current_user: dict = Depends(get_current_user),
    scope: ReportScope = Depends(get_report_scope),
):
    scope = _organization_scope(scope, organization)
    scope = await _apply_scope_view(scope, view, current_user)
    resolved = _resolved_period(period, start_date, end_date)
    # The selected global event changes the actuals, so it must be part of the
    # cache key; otherwise a report cached without an event is reused for one.
    variant = f"{session_id or ''}|{actuals_service or ''}"
    cache_key = _report_cache_key(scope, report_type, resolved, campus, variant)
    cached = _report_cache.get(cache_key)
    if cached and (time.monotonic() - cached[0]) < _REPORT_CACHE_TTL_SECONDS:
        return cached[1]
    result = await _report_envelope(
        report_type, scope, resolved, campus, session_id, actuals_service
    )
    _report_cache[cache_key] = (time.monotonic(), result)
    return result


@router.get("/reports/cells_graph/leader/{leader_id}", responses=REPORT_ERROR_RESPONSES)
async def get_cells_leader_drilldown(
    leader_id: str,
    period: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    view: str = Query("downline", alias="scope", pattern="^(downline|direct)$"),
    report_view: str | None = Query(None, alias="view", pattern="^(all|personal|my|disciples|downline|self)$"),
    current_user: dict = Depends(get_current_user),
    scope: ReportScope = Depends(get_report_scope),
):
    scope = await _apply_scope_view(scope, report_view, current_user)
    """A leader's cells plus those of every disciple beneath them (or direct disciples only)."""
    resolved = _resolved_period(period, start_date, end_date)
    ensure_visible(scope, leader_id)
    try:
        people = await asyncio.to_thread(load_scope_people, scope)
        ids = downline_ids(leader_id, people, direct_only=(view == "direct"))
        if not ids:
            raise HTTPException(status_code=404, detail="Leader not found")
        start, end = _dates(resolved)
        sessions = await asyncio.to_thread(fetch_cell_sessions, scope.org_filter, start, end)
        return leader_payload(leader_id, ids, people, sessions, view, resolved)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to build cells leader drill-down")
        raise HTTPException(status_code=500, detail="Unable to build leader drill-down") from exc


@router.get("/reports/cells_graph/cell/{event_id}", responses=REPORT_ERROR_RESPONSES)
async def get_cells_cell_drilldown(
    event_id: str,
    period: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    view: str | None = Query(None, pattern="^(all|personal|my|disciples|downline|self)$"),
    current_user: dict = Depends(get_current_user),
    scope: ReportScope = Depends(get_report_scope),
):
    scope = await _apply_scope_view(scope, view, current_user)
    """Stats for a single cell."""
    resolved = _resolved_period(period, start_date, end_date)
    try:
        people = await asyncio.to_thread(load_scope_people, scope)
        history = await asyncio.to_thread(fetch_cell_sessions, scope.org_filter, None, None, event_id)
        if not history:
            raise HTTPException(status_code=404, detail="Cell not found")
        payload = cell_payload(event_id, history, people, *_dates(resolved), resolved)
        # Leaders only see cells whose leader is uniquely resolved inside their downline.
        # Unresolved or ambiguous leaders are denied rather than guessed.
        if scope.visible_leader_ids is not None:
            leader_id = payload["meta"]["leader_id"]
            if not leader_id or leader_id not in scope.visible_leader_ids:
                raise HTTPException(status_code=403, detail="You do not have access to this cell")
        return payload
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to build cell drill-down")
        raise HTTPException(status_code=500, detail="Unable to build cell drill-down") from exc


def _csv_content(envelope: ReportEnvelope) -> str:
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    for index, table in enumerate(envelope.tables):
        if index:
            writer.writerow([])
        writer.writerow([table.title])
        writer.writerow([column.label for column in table.columns])
        for row in table.rows:
            writer.writerow([row.get(column.key) for column in table.columns])
    return output.getvalue()


def _generic_xlsx(envelope: ReportEnvelope) -> bytes:
    from openpyxl import Workbook

    workbook = Workbook()
    workbook.remove(workbook.active)
    for table in envelope.tables:
        sheet = workbook.create_sheet(title=table.key[:31] or "Report")
        sheet.append([table.title])
        sheet.append([column.label for column in table.columns])
        for row in table.rows:
            sheet.append([row.get(column.key) for column in table.columns])
    stream = io.BytesIO()
    workbook.save(stream)
    return stream.getvalue()


async def _xlsx_for_report(
    report_type: str,
    scope: ReportScope,
    period: ResolvedPeriod,
    campus: str | None,
    envelope: ReportEnvelope,
) -> bytes:
    start, end = _dates(period)
    if report_type == "cells_graph":
        return await asyncio.to_thread(
            build_cells_excel, scope.org_filter, start, end, scope.visible_leader_ids, campus
        )
    if report_type == "school_cell":
        return await asyncio.to_thread(
            build_school_cell_excel, scope.org_filter, start, end, scope.visible_leader_ids
        )
    if report_type == "twelve_tasks":
        handle = tempfile.NamedTemporaryFile(suffix=".xlsx", delete=False)
        path = handle.name
        handle.close()
        try:
            report = await _twelve_tasks_data(scope, period, nullable_targets=False)
            await asyncio.to_thread(export_twelve_tasks_xlsx, report, path)
            return await asyncio.to_thread(lambda: open(path, "rb").read())
        finally:
            if os.path.exists(path):
                os.unlink(path)
    return await asyncio.to_thread(_generic_xlsx, envelope)


@router.get("/reports/{report_type}/export", response_class=Response, responses=EXPORT_RESPONSES)
async def export_report(
    report_type: str,
    format: str = Query(..., pattern="^(csv|xlsx|pdf)$"),
    period: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    campus: str | None = Query(None, min_length=1, max_length=120),
    organization: str | None = Query(None, min_length=1, max_length=120),
    session_id: UUID | None = Query(None),
    actuals_service: str | None = Query(None, pattern="^(friday|sunday)$"),
    view: str | None = Query(None, pattern="^(all|personal|my|disciples|downline|self)$"),
    current_user: dict = Depends(get_current_user),
    scope: ReportScope = Depends(get_report_scope),
):
    scope = _organization_scope(scope, organization)
    scope = await _apply_scope_view(scope, view, current_user)
    resolved = _resolved_period(period, start_date, end_date)
    if report_type not in CATALOG_BY_TYPE:
        raise HTTPException(status_code=404, detail=f"Unknown report_type '{report_type}'")
    # Life Class / School of Leaders / Plan 40: XLSX in the admin team's exact workbook layout.
    # The on-screen envelope for these is added separately, so the export does not depend on it.
    if report_type in TRAINING_REPORT_TYPES and format == "xlsx":
        start, end = _dates(resolved)
        try:
            content = await asyncio.to_thread(
                build_training_xlsx, report_type, scope.org_filter, start, end, scope.visible_leader_ids
            )
        except Exception as exc:
            logger.exception("Unable to export report %s", report_type)
            raise HTTPException(status_code=500, detail=f"Unable to export report '{report_type}'") from exc
        return Response(
            content=content,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{report_type}_{start}_{end}.xlsx"'},
        )
    if report_type == "staff_interns_youth" and format == "xlsx":
        start, end = _dates(resolved)
        payload = await asyncio.to_thread(
            fetch_staff_report, scope.org_filter, start, end, scope.visible_leader_ids
        )
        content = await asyncio.to_thread(build_export_report, report_type, payload)
        return Response(
            content=content,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{report_type}_{start}_{end}.xlsx"'},
        )
    if not CATALOG_BY_TYPE[report_type].implemented:
        raise _not_implemented(report_type, f"The {report_type} report is not implemented.")
    if format == "pdf":
        raise _not_implemented(report_type, "PDF export is not implemented.")
    envelope = await _report_envelope(
        report_type, scope, resolved, campus, session_id, actuals_service
    )
    filename = f"{report_type}_{resolved.start.isoformat()}_{resolved.end.isoformat()}.{format}"
    try:
        if format == "csv":
            return Response(
                content=_csv_content(envelope), media_type="text/csv; charset=utf-8",
                headers={"Content-Disposition": f'attachment; filename="{filename}"'},
            )
        content = await _xlsx_for_report(report_type, scope, resolved, campus, envelope)
        return Response(
            content=content,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to export report %s", report_type)
        raise HTTPException(status_code=500, detail=f"Unable to export report '{report_type}'") from exc


def _history_organization(scope: ReportScope, requested_organization: str | None) -> str:
    own_organization = (scope.org_filter or {}).get("Organization")
    if scope.is_super:
        if not requested_organization:
            raise HTTPException(status_code=422, detail="organization is required for super-admin history access")
        return requested_organization
    if requested_organization and requested_organization != own_organization:
        raise HTTPException(status_code=403, detail="Cannot access report history for another organization")
    if not own_organization:
        raise HTTPException(status_code=403, detail="Organization not associated with user")
    return own_organization


def _history_query(scope: ReportScope, organization: str):
    query = supabase_admin.table("report_runs").select("*")
    query = query.eq("org", organization)
    if scope.visible_leader_ids is not None and scope.scope_owner_person_id:
        query = query.eq("scope_owner_person_id", scope.scope_owner_person_id)
    return query


@router.post(
    "/reports/{report_type}/generate",
    response_model=ReportRunRecord,
    responses=REPORT_ERROR_RESPONSES,
)
async def generate_report(
    report_type: str,
    period: str | None = Query(None),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    campus: str | None = Query(None, min_length=1, max_length=120),
    organization: str | None = Query(None, min_length=1),
    session_id: UUID | None = Query(None),
    actuals_service: str | None = Query(None, pattern="^(friday|sunday)$"),
    scope: ReportScope = Depends(get_report_scope),
):
    scope = _organization_scope(scope, organization)
    resolved = _resolved_period(period, start_date, end_date)
    envelope = await _report_envelope(
        report_type, scope, resolved, campus, session_id, actuals_service
    )
    payload = envelope.model_dump(mode="json")
    params = {"period": resolved.token, "start_date": resolved.start.isoformat(), "end_date": resolved.end.isoformat(), "campus": campus}
    if session_id and actuals_service:
        params.update({
            "session_id": str(session_id),
            "actuals_service": actuals_service,
        })
    org = _history_organization(scope, organization)
    run = {
        "org": org,
        "report_type": report_type,
        "params": params,
        "payload": payload,
        "generated_by": scope.user_id,
        "scope_owner_person_id": scope.scope_owner_person_id,
    }
    try:
        result = await asyncio.to_thread(
            lambda: supabase_admin.table("report_runs").insert(run).execute()
        )
    except Exception as exc:
        logger.exception("Unable to persist report run")
        raise HTTPException(status_code=500, detail="Unable to persist report run; apply the reporting migration") from exc
    rows = result.data or []
    if not rows:
        raise HTTPException(status_code=500, detail="Report run was not returned after persistence")
    return rows[0]


@router.get("/history", response_model=list[ReportRunRecord], responses=COMMON_ERROR_RESPONSES)
async def get_reporting_history(
    limit: int = Query(50, ge=1, le=200),
    organization: str | None = Query(None, min_length=1),
    scope: ReportScope = Depends(get_report_scope),
):
    try:
        org = _history_organization(scope, organization)
        if scope.visible_leader_ids is not None and not scope.scope_owner_person_id:
            return []
        result = await asyncio.to_thread(lambda: _history_query(scope, org).order("created_at", desc=True).limit(limit).execute())
        return result.data or []
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to load report history")
        raise HTTPException(status_code=500, detail="Unable to load report history") from exc


@router.get("/history/{run_id}", response_model=ReportRunRecord, responses=REPORT_ERROR_RESPONSES)
async def get_reporting_history_item(
    run_id: str,
    organization: str | None = Query(None, min_length=1),
    scope: ReportScope = Depends(get_report_scope),
):
    try:
        org = _history_organization(scope, organization)
        if scope.visible_leader_ids is not None and not scope.scope_owner_person_id:
            raise HTTPException(status_code=404, detail="Report run not found")
        query = _history_query(scope, org).eq("id", run_id).limit(1)
        result = await asyncio.to_thread(lambda: query.execute())
        row = (result.data or [None])[0]
        if not row:
            raise HTTPException(status_code=404, detail="Report run not found")
        return row
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Unable to load report run %s", run_id)
        raise HTTPException(status_code=500, detail="Unable to load report run") from exc