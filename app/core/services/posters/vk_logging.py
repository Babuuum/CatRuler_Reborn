"""Small, allowlisted lifecycle diagnostics. Provider payloads are not log fields."""

import re
from contextlib import contextmanager
from contextvars import ContextVar

import httpx
import structlog

logger = structlog.get_logger(__name__)
_SCOPE = ContextVar("vk_pipeline_scope", default=(None, None))
_QUEUE_CHILD_NO_IO = ContextVar("vk_queue_child_no_io", default=False)
_STAGES = {
    "generation",
    "redis",
    "job",
    "upload_address",
    "upload",
    "save",
    "wall",
    "authorization",
    "model_preflight",
}
_OUTCOMES = {
    "start",
    "finish",
    "dispatch",
    "stored",
    "reused",
    "pending",
    "blocked",
    "response",
    "transport_error",
    "api_rejected",
    "malformed",
    "retry",
    "exhausted",
    "claim_rejected",
    "receipt_saved",
    "cache_backfilled",
    "invalid_gallery",
    "gallery_pending",
    "duplicate_attachments",
    "gallery_already_claimed",
    "slot_already_claimed",
    "gallery_busy",
    "publication_outcome_unknown",
    "publication_failed",
    "published",
    "gallery_progress_unavailable",
    "gallery_progress_lost",
    "gallery_progress_mismatch",
    "generation_result_unresolved",
    "preflight_unavailable",
    "vk_authorization_required",
    "target_or_state_not_authorized",
}
_TERMINAL_WARNINGS = {
    "invalid_gallery",
    "invalid_caption",
    "invalid_or_duplicate_photo",
    "duplicate_attachments",
    "publication_outcome_unknown",
    "publication_failed",
    "gallery_progress_unavailable",
    "gallery_progress_lost",
    "gallery_progress_mismatch",
    "generation_result_unresolved",
    "preflight_unavailable",
    "pipeline_failed",
    "vk_authorization_required",
    "channel_not_authorized",
    "target_or_state_not_authorized",
    "model_configuration_required",
    "ranked_route_verification_unknown",
    "ranked_routes_unavailable",
    "generation_deadline_reached",
    "invalid_trial_date",
    "workers_free_not_authorized",
}
_OUTCOMES |= _TERMINAL_WARNINGS | {
    "disabled",
    "outside_trial_schedule",
    "unclassified_outcome",
}
_WARNINGS = _TERMINAL_WARNINGS | {
    "retry",
    "exhausted",
    "transport_error",
    "api_rejected",
    "malformed",
    "pending",
    "blocked",
    "gallery_pending",
    "unclassified_outcome",
}
_ASSETS = {
    "caption",
    "prompt",
    "profile",
    "image_route",
    "frame",
    "attachment",
    "post_url",
}
_TRANSPORT_NAMES = {
    "ConnectTimeout",
    "ReadTimeout",
    "WriteTimeout",
    "PoolTimeout",
    "ConnectError",
    "ReadError",
    "WriteError",
    "RemoteProtocolError",
    "LocalProtocolError",
    "ProxyError",
    "TimeoutError",
    "other",
}
_PARAMETERS = {
    "photo",
    "server",
    "hash",
    "group_id",
    "user_id",
    "owner_id",
    "attachments",
    "message",
    "guid",
}
_REASONS = {"missing", "invalid", "expired", "not_classified"}


@contextmanager
def queue_child_no_io():
    """Only the fixed CLI's private status pipe is reserved for output.

    The queue persists the externally significant stages in its own DB
    ledger. Never touch, format or reconfigure generic VK event loggers in
    that child: their default sink may be the parent's strict status pipe.
    """
    token = _QUEUE_CHILD_NO_IO.set(True)
    try:
        yield
    finally:
        _QUEUE_CHILD_NO_IO.reset(token)


@contextmanager
def vk_scope(*, guid=None, frame=None):
    old_guid, old_frame = _SCOPE.get()
    if not isinstance(guid, str) or not re.fullmatch(r"[a-f0-9]{32}", guid):
        guid = old_guid
    if not isinstance(frame, int) or isinstance(frame, bool) or not 1 <= frame <= 4:
        frame = old_frame
    token = _SCOPE.set((guid, frame))
    try:
        yield
    finally:
        _SCOPE.reset(token)


def vk_event(
    stage,
    outcome,
    *,
    asset=None,
    http_status=None,
    vk_code=None,
    error_type=None,
    parameter=None,
    reason=None,
    attempt=None,
):
    if _QUEUE_CHILD_NO_IO.get():
        return
    if stage not in _STAGES or outcome not in _OUTCOMES:
        return
    guid, frame = _SCOPE.get()
    fields = {"stage": stage, "outcome": outcome}
    for key, value in (("job_guid", guid), ("frame", frame)):
        if value is not None:
            fields[key] = value
    for key, value, allowed in (
        ("asset", asset, _ASSETS),
        ("error_type", error_type, _TRANSPORT_NAMES),
        ("parameter", parameter, _PARAMETERS),
        ("reason", reason, _REASONS),
    ):
        if isinstance(value, str) and value in allowed:
            fields[key] = value
    for key, value, lo, hi in (
        ("http_status", http_status, 100, 599),
        ("vk_code", vk_code, 1, 100000),
        ("attempt", attempt, 1, 3),
    ):
        if isinstance(value, int) and not isinstance(value, bool) and lo <= value <= hi:
            fields[key] = value
    try:
        warning = outcome in _WARNINGS or (
            isinstance(http_status, int)
            and not isinstance(http_status, bool)
            and http_status >= 400
        )
        log = logger.warning if warning else logger.info
        log("catruler_vk_pipeline", **fields)
    except Exception:
        # Diagnostics must not change provider dispatch/receipt semantics.
        pass


def classify_vk_parameter(message):
    """Emit constants from common VK validation syntax, never a message or value."""
    if not isinstance(message, str):
        return None, "not_classified"
    text = message[:384].lower()
    params = "|".join(sorted(_PARAMETERS, key=len, reverse=True))
    for regex in (
        rf"\b(?P<param>{params})\s+is\s+(?P<reason>missing|invalid|expired)\b",
        rf"\b(?P<reason>missing|invalid|expired)\s+(?:parameter\s+)?['\"]?(?P<param>{params})['\"]?(?![\w/])",
        rf"\bparameter\s+['\"]?(?P<param>{params})['\"]?\s*(?::|is)\s*(?P<reason>missing|invalid|expired)\b",
    ):
        match = re.search(regex, text)
        if match:
            return match.group("param"), match.group("reason")
    return None, "not_classified"


async def vk_http_post(client, stage, url, *, attempt=None, **kwargs):
    # URL, kwargs, body and exception messages are intentionally never logged.
    vk_event(stage, "dispatch", attempt=attempt)
    try:
        response = await client.post(url, **kwargs)
    except httpx.HTTPError as exc:
        error_type = type(exc).__name__
        vk_event(
            stage,
            "transport_error",
            attempt=attempt,
            error_type=error_type if error_type in _TRANSPORT_NAMES else "other",
        )
        raise
    if not isinstance(response, httpx.Response):
        return response
    vk_event(stage, "response", http_status=response.status_code, attempt=attempt)
    if (
        stage in {"upload_address", "save", "wall"}
        and 200 <= response.status_code < 300
    ):
        try:
            if len(response.content) > 16 * 1024:
                return response
            body = response.json()
        except (ValueError, RecursionError, httpx.ResponseNotRead):
            vk_event(
                stage, "malformed", http_status=response.status_code, attempt=attempt
            )
        else:
            error = body.get("error") if isinstance(body, dict) else None
            if isinstance(error, dict):
                code = error.get("error_code")
                parameter, reason = (
                    classify_vk_parameter(error.get("error_msg"))
                    if code == 100
                    else (None, None)
                )
                vk_event(
                    stage,
                    "api_rejected",
                    http_status=response.status_code,
                    vk_code=code,
                    parameter=parameter,
                    reason=reason,
                    attempt=attempt,
                )
    return response


def suppress_http_client_logs():
    import logging

    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)
