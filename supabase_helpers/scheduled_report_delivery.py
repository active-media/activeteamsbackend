from __future__ import annotations

from datetime import datetime, timezone
import logging
from pathlib import PurePosixPath
from urllib.parse import unquote, urlparse
from uuid import uuid4
from zoneinfo import ZoneInfo

from auth.email_utils import send_report_email
from supabase_helpers.supabase_connection import SUPABASE_URL, supabase_admin


logger = logging.getLogger(__name__)
BUCKET_NAME = "scheduled_reports"
PUBLIC_OBJECT_PREFIX = f"/storage/v1/object/public/{BUCKET_NAME}/"
SIGNED_OBJECT_PREFIX = f"/storage/v1/object/sign/{BUCKET_NAME}/"
SIGNED_URL_EXPIRES_IN_SECONDS = 7 * 24 * 60 * 60
REPORT_CONTENT_TYPES = {
    "csv": "text/csv",
    "pdf": "application/pdf",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
}
SCHEDULE_TIMEZONE = ZoneInfo("Africa/Johannesburg")


def _format_next_run(next_run_at: str) -> str:
    if not isinstance(next_run_at, str) or not next_run_at:
        raise ValueError("A valid next_run_at is required for scheduled report email")

    try:
        next_run = datetime.fromisoformat(next_run_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"Invalid next_run_at for scheduled report email: {next_run_at!r}") from exc

    if next_run.tzinfo is None:
        next_run = next_run.replace(tzinfo=timezone.utc)
    return next_run.astimezone(SCHEDULE_TIMEZONE).strftime("%A, %d %B %Y at %H:%M SAST")


def _report_name(schedule: dict) -> str:
    from reporting_core.router import CATALOG_BY_TYPE, LEGACY_SCHEDULE_TYPES

    report_type = schedule.get("report_type", "")
    canonical_type = LEGACY_SCHEDULE_TYPES.get(report_type, report_type)
    catalog_item = CATALOG_BY_TYPE.get(canonical_type)
    if catalog_item is None:
        raise ValueError(f"Unsupported report_type: '{report_type}'")
    return catalog_item.title


def _report_path_from_public_url(report_link: str, schedule_id: str) -> str:
    parsed_link = urlparse(report_link)
    supabase_url = urlparse(SUPABASE_URL)
    if (
        parsed_link.scheme != supabase_url.scheme
        or parsed_link.netloc != supabase_url.netloc
        or not (
            parsed_link.path.startswith(PUBLIC_OBJECT_PREFIX)
            or parsed_link.path.startswith(SIGNED_OBJECT_PREFIX)
        )
    ):
        raise ValueError("Stored report link is not a Storage URL for the scheduled_reports bucket")

    prefix = SIGNED_OBJECT_PREFIX if parsed_link.path.startswith(SIGNED_OBJECT_PREFIX) else PUBLIC_OBJECT_PREFIX
    path = unquote(parsed_link.path[len(prefix):])
    parts = path.split("/")
    if (
        not path
        or not path.startswith(f"{schedule_id}/")
        or "\\" in path
        or any(part in {"", ".", ".."} for part in parts)
    ):
        raise ValueError("Stored report link contains an invalid Storage path")
    return path


def _remove_new_report(bucket, path: str, schedule_id: str) -> None:
    try:
        bucket.remove([path])
    except Exception:
        logger.exception(
            "Unable to remove newly uploaded report %s after delivery failure for schedule %s",
            path,
            schedule_id,
        )


def _delete_previous_report(bucket, report_link: str | None, schedule_id: str) -> None:
    if not report_link:
        return
    try:
        path = _report_path_from_public_url(report_link, schedule_id)
    except ValueError:
        logger.warning(
            "Cannot resolve previous report link for schedule %s; skipping Storage cleanup",
            schedule_id,
        )
        return

    try:
        removed = bucket.remove([path])
        if isinstance(removed, list) and not removed:
            logger.info("Previous report file %s was already absent", path)
    except Exception:
        logger.exception(
            "Unable to remove previous report file %s for schedule %s",
            path,
            schedule_id,
        )


def deliver_scheduled_report(schedule: dict) -> str:
    """Generate, upload, email, and rotate a scheduled report's expiring link."""
    schedule_id = str(schedule.get("id") or "").strip()
    if not schedule_id or PurePosixPath(schedule_id).name != schedule_id or "\\" in schedule_id:
        raise ValueError("A valid schedule id is required to store a scheduled report")

    recipient_values = schedule.get("recipients")
    if not isinstance(recipient_values, list) or any(
        not isinstance(recipient, str) for recipient in recipient_values
    ):
        raise ValueError(f"Schedule {schedule_id} recipients must be a list of email addresses")
    recipients = list(dict.fromkeys(
        recipient.strip() for recipient in recipient_values if recipient.strip()
    ))
    if not recipients:
        raise ValueError(f"Schedule {schedule_id} has no recipients")

    report_name = _report_name(schedule)
    next_run = _format_next_run(schedule.get("next_run_at"))
    report_format = str(schedule.get("format") or "pdf").lower()
    content_type = REPORT_CONTENT_TYPES.get(report_format)
    if content_type is None:
        raise ValueError(f"Unsupported report format: '{report_format}'")

    from supabase_helpers.report_schedule_runner import _generate_report

    report_bytes = _generate_report(schedule)
    if not report_bytes:
        raise ValueError(f"Report generation returned no data for schedule {schedule_id}")

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    path = f"{schedule_id}/{timestamp}-{uuid4().hex}.{report_format}"
    bucket = supabase_admin.storage.from_(BUCKET_NAME)
    bucket.upload(
        path,
        report_bytes,
        {"content-type": content_type, "upsert": "false"},
    )

    try:
        signed_result = bucket.create_signed_url(path, SIGNED_URL_EXPIRES_IN_SECONDS)
        if isinstance(signed_result, dict):
            signed_url = signed_result.get("signedURL") or signed_result.get("signedUrl")
        else:
            signed_url = signed_result
        if not isinstance(signed_url, str) or not signed_url:
            raise RuntimeError("Supabase Storage did not return a signed report URL")
        if not urlparse(signed_url).scheme:
            if signed_url.startswith("/storage/v1/"):
                signed_url = f"{SUPABASE_URL.rstrip('/')}{signed_url}"
            else:
                signed_path = signed_url if signed_url.startswith("/") else f"/{signed_url}"
                signed_url = f"{SUPABASE_URL.rstrip('/')}/storage/v1{signed_path}"
        _report_path_from_public_url(signed_url, schedule_id)
    except Exception:
        _remove_new_report(bucket, path, schedule_id)
        raise

    successful_sends = 0
    send_errors = []
    for recipient_index, recipient in enumerate(recipients, start=1):
        try:
            result = send_report_email(
                to_email=recipient,
                report_link=signed_url,
                report_name=report_name,
                next_run=next_run,
            )
            if result is False:
                raise RuntimeError("EmailJS reported that the message was not sent")
            successful_sends += 1
        except Exception as exc:
            logger.exception(
                "EmailJS delivery failed for recipient %d of schedule %s",
                recipient_index,
                schedule_id,
            )
            send_errors.append(str(exc))

    if send_errors:
        if successful_sends == 0:
            _remove_new_report(bucket, path, schedule_id)
        raise RuntimeError(
            f"EmailJS delivery failed for {len(send_errors)} of {len(recipients)} "
            f"recipients: {'; '.join(send_errors)[:1500]}"
        )

    _delete_previous_report(bucket, schedule.get("report_link"), schedule_id)
    update = (
        supabase_admin.table("report_schedules")
        .update({"report_link": signed_url})
        .eq("id", schedule_id)
        .select("id")
        .execute()
    )
    if not update.data:
        raise RuntimeError(
            f"Email was sent, but report_link could not be saved for schedule {schedule_id}"
        )
    return signed_url
