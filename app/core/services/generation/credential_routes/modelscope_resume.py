"""ModelScope read-only resume for a previously recorded authoritative task."""

import asyncio
import hashlib
import json
import re
import warnings
from dataclasses import dataclass
from io import BytesIO
from urllib.parse import urlsplit

import httpx
from PIL import Image, ImageFile

from ..observation import (
    Method,
    Reason,
    Signal,
    Stage,
    bind,
    emit,
    model_for,
    observed_transport,
    transport_mode,
)
from .expansion import _route
from .text import CredentialRouteError, _credential

TASK_API = "https://api-inference.modelscope.ai/v1/tasks/"
SUBMIT_API_CONTRACT = "https://api-inference.modelscope.ai/v1/images/generations"
MAX_IMAGE = 16 * 1024 * 1024
_MAX_JSON = 256 * 1024
_SUFFIXES = {"aliyuncs.com", "modelscope.ai", "modelscope.cn", "modelscope.com"}
_TASK_ID = re.compile(r"[A-Za-z0-9_-]{1,200}")


@dataclass(frozen=True)
class RecordedTask:
    """Return only from a protected authoritative ACK store, never from input."""

    identity: str
    model: str
    task_id: str


async def _bounded_body(response, limit, *, exact_full_response=False):
    length = None
    if exact_full_response:
        lengths = response.headers.get_list("content-length")
        if (
            response.status_code != 200
            or "content-range" in response.headers
            or "transfer-encoding" in response.headers
            or len(lengths) != 1
            or not re.fullmatch(r"[1-9][0-9]{0,8}", lengths[0])
        ):
            raise CredentialRouteError("unverified_full_transfer")
        length = int(lengths[0])
        if length > limit:
            raise CredentialRouteError("response_too_large")
    body = bytearray()
    async for chunk in response.aiter_raw(chunk_size=16384):
        if len(body) + len(chunk) > limit:
            raise CredentialRouteError("response_too_large")
        body.extend(chunk)
        if length is not None and len(body) > length:
            raise CredentialRouteError("unverified_full_transfer")
    if length is not None and len(body) != length:
        raise CredentialRouteError("unverified_full_transfer")
    return bytes(body)


async def _get(
    url, transport, headers, limit, *, exact_full_response=False, _obs=None, _stage=None
):
    _obs = bind(_obs, mode=transport_mode(transport))
    try:
        async with (
            httpx.AsyncClient(
                timeout=httpx.Timeout(30, connect=5),
                transport=observed_transport(transport, _obs, _stage, Method.GET),
                trust_env=False,
                follow_redirects=False,
            ) as client,
            client.stream(
                "GET",
                url,
                headers={**headers, "Accept-Encoding": "identity"},
            ) as response,
        ):
            if not response.is_success:
                raise CredentialRouteError("upstream_http_error")
            if (
                response.headers.get("content-encoding", "identity").lower()
                != "identity"
            ):
                raise CredentialRouteError("unexpected_content_encoding")
            body = await _bounded_body(
                response, limit, exact_full_response=exact_full_response
            )
            emit(_obs, _stage, Signal.BODY_COMPLETE)
            return (
                body,
                response.headers.get("content-type", "").split(";", 1)[0].lower(),
            )
    except asyncio.CancelledError:
        emit(_obs, _stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
        raise
    except CredentialRouteError:
        raise
    except Exception:
        emit(_obs, _stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
        raise CredentialRouteError("upstream_transport_error") from None


def _unique_pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def _download_url(value, allowed_hosts):
    try:
        if (
            type(value) in (str,)
            and 8 <= len(value) <= 8192
            and all(32 < ord(c) < 127 and c != "\\" for c in value)
        ):
            parts = urlsplit(value)
            host = parts.hostname
            if (
                parts.scheme == "https"
                and host in allowed_hosts
                and re.fullmatch(r"[a-z0-9.-]+", host)
                and any(
                    host == suffix or host.endswith("." + suffix)
                    for suffix in _SUFFIXES
                )
                and host != "api-inference.modelscope.ai"
                and parts.netloc == host
                and not parts.fragment
                and parts.path.startswith("/")
            ):
                return value
    except (ValueError, TypeError):
        pass
    raise CredentialRouteError("unapproved_image_url")


def _decoded_image(data, media, *, digest=False):
    expected = {"image/png": "PNG", "image/jpeg": "JPEG", "image/webp": "WEBP"}.get(
        media
    )
    if expected is None or ImageFile.LOAD_TRUNCATED_IMAGES:
        return None
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            for verify in (True, False):
                with Image.open(BytesIO(data), formats=[expected]) as image:
                    w, h = image.size
                    if (
                        image.format != expected
                        or not 1 <= w <= 4096
                        or not 1 <= h <= 4096
                        or w * h > 4_000_000
                        or getattr(image, "n_frames", 1) != 1
                    ):
                        return None
                    if verify:
                        image.verify()
                    else:
                        image.load()
                        if digest:
                            with image.convert("RGBA") as pixels:
                                return hashlib.sha256(
                                    w.to_bytes(4, "big")
                                    + h.to_bytes(4, "big")
                                    + pixels.tobytes()
                                ).hexdigest()
        return True
    except Exception:
        return None


def _image_matches(data, media):
    return _decoded_image(data, media) is True


async def resume_known_task(
    model,
    account,
    job_key,
    *,
    policy=None,
    audience="private",
    load_record=None,
    approved_hosts=frozenset(),
    transport_factory=None,
    _obs=None,
):
    """One bounded status poll and optional credential-free fetch, no submission."""
    route = _route("modelscope", model, account, policy, audience, "poll")
    try:
        record = load_record(job_key) if load_record is not None else None
        if not (
            type(record) is RecordedTask
            and record.identity == account.identity
            and record.model == model
            and _TASK_ID.fullmatch(record.task_id)
        ):
            raise ValueError
    except Exception:
        raise CredentialRouteError("no_authoritative_task") from None
    _obs = bind(_obs, model=model_for(model), mode=None)
    bearer = _credential(account.key, "invalid_api_token")
    new_transport = transport_factory or (lambda: None)
    active_stage = Stage.POLL
    try:
        async with asyncio.timeout(60):
            raw, _ = await _get(
                TASK_API + record.task_id,
                new_transport(),
                {
                    "Authorization": f"Bearer {bearer}",
                    "X-ModelScope-Task-Type": "image_generation",
                },
                _MAX_JSON,
                _obs=_obs,
                _stage=Stage.POLL,
            )
            try:
                payload = json.loads(raw, object_pairs_hook=_unique_pairs)
                if "task_id" in payload and payload["task_id"] != record.task_id:
                    raise ValueError
                state = payload["task_status"]
                emit(_obs, Stage.POLL, Signal.PARSED)
                if state in ("PENDING", "RUNNING", "QUEUED"):
                    return None
                if state not in ("SUCCEED", "SUCCEEDED", "SUCCESS"):
                    raise CredentialRouteError("task_not_successful")
                urls = payload["output_images"]
                if type(urls) not in (list,) or len(urls) != 1:
                    raise ValueError
            except CredentialRouteError:
                raise
            except (TypeError, KeyError, ValueError, RecursionError):
                raise CredentialRouteError("invalid_task_result") from None
            url = _download_url(urls[0], approved_hosts)
            policy.require(account, route, "download", audience)
            active_stage = Stage.DOWNLOAD
            image, media = await _get(
                url,
                new_transport(),
                {"Accept": "image/*"},
                MAX_IMAGE,
                _obs=_obs,
                _stage=Stage.DOWNLOAD,
            )
            if not _image_matches(image, media):
                raise CredentialRouteError("invalid_image_result")
            emit(_obs, Stage.FORMAT, Signal.PROOF_CHECKED)
            return image
    except TimeoutError:
        emit(_obs, active_stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
        raise CredentialRouteError("upstream_transport_error") from None
