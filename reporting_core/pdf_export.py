from __future__ import annotations

from datetime import date, datetime
import io
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_RIGHT
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from .schemas import ReportEnvelope


def _cell_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, (date, datetime)):
        text = value.isoformat()
    elif isinstance(value, (dict, list, tuple)):
        text = str(value)
    else:
        text = str(value)
    return escape(text.encode("cp1252", errors="replace").decode("cp1252")).replace(
        "\n", "<br/>"
    )


def _paragraph(value: object, style: ParagraphStyle) -> Paragraph:
    return Paragraph(_cell_text(value), style)


def _table_style() -> TableStyle:
    return TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1F4E78")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, -1), 7),
        ("LEADING", (0, 0), (-1, -1), 9),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#C8D1DA")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F2F5F8")]),
        ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ])


def _render_data_table(
    title: str,
    columns: list[str],
    rows: list[list[object]],
    width: float,
    heading_style: ParagraphStyle,
    cell_style: ParagraphStyle,
    header_style: ParagraphStyle,
) -> list[object]:
    story: list[object] = [
        Spacer(1, 4 * mm),
        Paragraph(_cell_text(title), heading_style),
    ]
    if not columns:
        story.append(Paragraph("No tabular data available.", cell_style))
        return story
    data = [[_paragraph(label, header_style) for label in columns]]
    data.extend([_paragraph(value, cell_style) for value in row] for row in rows)
    table = Table(
        data,
        colWidths=[width / len(columns)] * len(columns),
        repeatRows=1,
        hAlign="LEFT",
    )
    table.setStyle(_table_style())
    story.append(table)
    return story


def build_report_pdf(envelope: ReportEnvelope) -> bytes:
    """Render a report envelope as a paginated PDF attachment."""
    buffer = io.BytesIO()
    document = SimpleDocTemplate(
        buffer,
        pagesize=landscape(A4),
        leftMargin=12 * mm,
        rightMargin=12 * mm,
        topMargin=14 * mm,
        bottomMargin=14 * mm,
        title=envelope.meta.title,
        author="Active Teams",
    )
    styles = getSampleStyleSheet()
    title_style = styles["Title"]
    heading_style = styles["Heading2"]
    body_style = ParagraphStyle("ReportBody", parent=styles["BodyText"], fontSize=8, leading=10)
    right_style = ParagraphStyle("ReportValue", parent=body_style, alignment=TA_RIGHT)
    header_style = ParagraphStyle(
        "ReportTableHeader", parent=body_style, textColor=colors.white, fontName="Helvetica-Bold"
    )

    period = envelope.meta.period
    subtitle = f"{period.label} ({period.start} to {period.end})"
    if envelope.meta.campus:
        subtitle += f" | Campus: {envelope.meta.campus}"
    subtitle += f" | Generated: {envelope.meta.generated_at.isoformat()}"
    story: list[object] = [
        Paragraph(_cell_text(envelope.meta.title), title_style),
        Paragraph(_cell_text(subtitle), body_style),
        Spacer(1, 3 * mm),
    ]

    if envelope.kpis:
        story.extend([
            Paragraph("Summary", heading_style),
        ])
        kpi_rows = [[
            _paragraph("Metric", header_style),
            _paragraph("Value", header_style),
            _paragraph("Change", header_style),
            _paragraph("Notes", header_style),
        ]]
        for kpi in envelope.kpis:
            change = str(kpi.delta) if kpi.delta is not None else ""
            if kpi.delta_label:
                change = f"{change} ({kpi.delta_label})" if change else kpi.delta_label
            kpi_rows.append([
                _paragraph(kpi.label, body_style),
                _paragraph(kpi.value, right_style),
                _paragraph(change, right_style),
                _paragraph(kpi.hint, body_style),
            ])
        kpi_table = Table(kpi_rows, colWidths=[
            document.width * 0.28,
            document.width * 0.16,
            document.width * 0.2,
            document.width * 0.36,
        ], repeatRows=1)
        kpi_table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1F4E78")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 8),
            ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#C8D1DA")),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F2F5F8")]),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("LEFTPADDING", (0, 0), (-1, -1), 5),
            ("RIGHTPADDING", (0, 0), (-1, -1), 5),
            ("TOPPADDING", (0, 0), (-1, -1), 4),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
        ]))
        story.extend([kpi_table, Spacer(1, 3 * mm)])

    for report_table in envelope.tables:
        rows = [
            [row.get(column.key) for column in report_table.columns]
            for row in report_table.rows
        ]
        story.extend(_render_data_table(
            report_table.title,
            [column.label for column in report_table.columns],
            rows,
            document.width,
            heading_style,
            body_style,
            header_style,
        ))

    for series in envelope.series:
        rows = [[point.group, point.x, point.y] for point in series.points]
        story.extend(_render_data_table(
            series.title,
            ["Group", "X", "Y"],
            rows,
            document.width,
            heading_style,
            body_style,
            header_style,
        ))

    if not envelope.kpis and not envelope.tables and not envelope.series:
        story.append(Paragraph("No report data available.", body_style))

    def draw_page_number(canvas, _document):
        canvas.saveState()
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(colors.HexColor("#666666"))
        canvas.drawRightString(
            document.pagesize[0] - document.rightMargin,
            7 * mm,
            f"Page {canvas.getPageNumber()}",
        )
        canvas.restoreState()

    document.build(story, onFirstPage=draw_page_number, onLaterPages=draw_page_number)
    return buffer.getvalue()
