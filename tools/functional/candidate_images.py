"""Explicitly offline image-candidate HTTP contracts; no credentials or live I/O."""

import asyncio
import base64
import binascii
import json
from dataclasses import dataclass, field
from types import MappingProxyType
from urllib.parse import quote, urlsplit

import httpx

from tools.functional.image_validation import InvalidImage, image_extension

MAX_IMAGE = 8 * 1024 * 1024
MAX_JSON = 4 * ((MAX_IMAGE + 2) // 3) + 8192
FAKE_TOKEN = "catruler-offline-fixture-token"
FAKE_ACCOUNT = "0" * 32
TIMEOUT = httpx.Timeout(30.0, connect=5.0)


@dataclass(frozen=True)
class Candidate:
    provider: str
    model: str
    method: str | None
    url: str | None
    response: str
    sources: tuple[str, ...]
    blocked_reason: str | None = None
    manual_diagnostics_only: bool = False


CANDIDATES = MappingProxyType(
    {
        "cf_phoenix_1": Candidate(
            "Cloudflare Workers AI",
            "@cf/leonardo/phoenix-1.0",
            "POST",
            f"https://api.cloudflare.com/client/v4/accounts/{FAKE_ACCOUNT}/ai/run/@cf/leonardo/phoenix-1.0",
            "jpeg",
            (
                "https://developers.cloudflare.com/workers-ai/models/phoenix-1.0/",
                "https://developers.cloudflare.com/workers-ai/models/phoenix-1.0/schema-output.json",
            ),
        ),
        "bigmodel_cogview3_flash": Candidate(
            "BigModel",
            "cogview-3-flash",
            "POST",
            "https://open.bigmodel.cn/api/paas/v4/images/generations",
            "url",
            (
                "https://docs.bigmodel.cn/cn/guide/models/free/cogview-3-flash",
                "https://docs.bigmodel.cn/api-reference/模型-api/图像生成.md",
            ),
            manual_diagnostics_only=True,
        ),
        "agnes_image_21_flash": Candidate(
            "Agnes AI",
            "agnes-image-2.1-flash",
            "POST",
            "https://apihub.agnes-ai.com/v1/images/generations",
            "base64",
            ("https://wiki.agnes-ai.com/en/docs/agnes-image-21-flash.md",),
        ),
        "pollinations_classic_sana": Candidate(
            "Pollinations Classic",
            "sana",
            "GET",
            "https://image.pollinations.ai/prompt/",
            "image",
            (
                "https://github.com/pollinations/pollinations/blob/main/gen.pollinations.ai/src/docs/quick-start.md",
            ),
        ),
        "z_image_base": Candidate(
            "fal (paid route, not invoked)",
            "fal-ai/z-image/base",
            None,
            None,
            "none",
            (
                "https://fal.ai/models/fal-ai/z-image/base/api",
                "https://huggingface.co/Tongyi-MAI/Z-Image",
            ),
            "blocked_no_verified_free_route",
        ),
    }
)


@dataclass(frozen=True)
class CandidateImage:
    body: bytes = field(repr=False)
    extension: str


class CandidateError(RuntimeError):
    """Safe codes only; never include URL, credentials, prompts or response body."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _fixture_request(candidate: Candidate, prompt: str):
    if candidate.blocked_reason or candidate.method is None or candidate.url is None:
        raise CandidateError(candidate.blocked_reason or "blocked_unverified_contract")
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 1000:
        raise CandidateError("invalid_prompt")
    if candidate.method == "GET":
        return (
            candidate.method,
            candidate.url + quote(prompt, safe=""),
            {
                "params": {"model": "sana", "width": 768, "height": 768},
            },
        )
    headers = {"Authorization": f"Bearer {FAKE_TOKEN}"}
    if candidate.response == "jpeg":
        payload = {"prompt": prompt, "width": 1024, "height": 1024, "num_steps": 25}
    elif candidate.response == "url":
        payload = {"model": candidate.model, "prompt": prompt, "size": "1024x1024"}
    else:
        payload = {
            "model": candidate.model,
            "prompt": prompt,
            "size": "1K",
            "ratio": "1:1",
            "return_base64": True,
        }
    return candidate.method, candidate.url, {"headers": headers, "json": payload}


async def _bounded_response(client, method, url, limit, **kwargs):
    try:
        async with client.stream(method, url, **kwargs) as response:
            status = response.status_code
            if status == 429:
                raise CandidateError("provider_rate_limited")
            if status in {401, 403}:
                raise CandidateError("provider_authorization_denied")
            if status == 402:
                raise CandidateError("provider_payment_or_quota_required")
            if not 200 <= status < 300:
                raise CandidateError("provider_http_error")
            if (
                response.headers.get("content-encoding", "identity").lower()
                != "identity"
            ):
                raise CandidateError("unexpected_content_encoding")
            declared = response.headers.get("content-length")
            if declared is not None and (
                not declared.isdigit() or int(declared) > limit
            ):
                raise CandidateError("response_too_large")
            content = bytearray()
            async for chunk in response.aiter_bytes():
                if len(content) + len(chunk) > limit:
                    raise CandidateError("response_too_large")
                content.extend(chunk)
            mime = (
                response.headers.get("content-type", "")
                .split(";", 1)[0]
                .strip()
                .lower()
            )
            return bytes(content), mime
    except httpx.TimeoutException:
        raise CandidateError("provider_timeout") from None
    except httpx.HTTPError:
        raise CandidateError("provider_transport_unknown") from None


def _url_for_cogview(value: object) -> str:
    # Official visual examples use this exact first-party host. The API does
    # not promise a response origin, so this is a conservative fixture profile
    # and not a claim that all genuine CogView image links have this origin.
    if (
        not isinstance(value, str)
        or len(value) > 4096
        or any(c.isspace() for c in value)
    ):
        raise CandidateError("unverified_image_origin")
    try:
        url = urlsplit(value)
        if (
            url.scheme != "https"
            or url.netloc != "cdn.bigmodel.cn"
            or not url.path.startswith("/")
            or url.fragment
            or "\\" in value
        ):
            raise ValueError
    except ValueError:
        raise CandidateError("unverified_image_origin") from None
    return value


def _validate_image(body: bytes, mime: str | None = None) -> CandidateImage:
    if len(body) > MAX_IMAGE:
        raise CandidateError("response_too_large")
    try:
        extension = image_extension(body)
    except InvalidImage:
        raise CandidateError("invalid_image_response") from None
    expected = {"png": "image/png", "jpg": "image/jpeg", "webp": "image/webp"}[
        extension
    ]
    if mime is not None and mime != expected:
        raise CandidateError("invalid_image_response")
    return CandidateImage(body, extension)


def _single_result(body: bytes, mime: str) -> dict:
    if mime != "application/json":
        raise CandidateError("invalid_json_response")
    try:
        value = json.loads(body)
        data = value["data"]
        if (
            not isinstance(data, list)
            or len(data) != 1
            or not isinstance(data[0], dict)
        ):
            raise ValueError
        return data[0]
    except (ValueError, TypeError, KeyError):
        raise CandidateError("invalid_json_response") from None


class OfflineCandidateRegistry:
    """Intentionally accepts only the exact stock no-network test transport."""

    def __init__(self, transport: httpx.MockTransport):
        if type(transport) is not httpx.MockTransport:
            raise TypeError("Only HTTPX MockTransport is allowed")
        self._transport = transport

    async def generate(self, key: str, prompt: str) -> CandidateImage:
        candidate = CANDIDATES.get(key)
        if candidate is None:
            raise CandidateError("unknown_candidate")
        method, url, options = _fixture_request(candidate, prompt)
        try:
            async with (
                asyncio.timeout(30),
                httpx.AsyncClient(
                    transport=self._transport,
                    timeout=TIMEOUT,
                    trust_env=False,
                    follow_redirects=False,
                    headers={"Accept-Encoding": "identity"},
                ) as client,
            ):
                cap = MAX_IMAGE if candidate.response in {"image", "jpeg"} else MAX_JSON
                body, mime = await _bounded_response(
                    client, method, url, cap, **options
                )
                if candidate.response == "jpeg":
                    if mime != "image/jpeg":
                        raise CandidateError("invalid_image_response")
                    return _validate_image(body, mime)
                if candidate.response == "image":
                    return _validate_image(body, mime)
                item = _single_result(body, mime)
                if candidate.response == "url":
                    image_url = _url_for_cogview(item.get("url"))
                    # Do not send the provider Authorization header to the CDN.
                    result, image_mime = await _bounded_response(
                        client, "GET", image_url, MAX_IMAGE
                    )
                    return _validate_image(result, image_mime)
                value = item.get("b64_json")
                if not isinstance(value, str) or len(value) > 4 * (
                    (MAX_IMAGE + 2) // 3
                ):
                    raise CandidateError("invalid_base64_response")
                try:
                    decoded = base64.b64decode(value, validate=True)
                except (ValueError, binascii.Error):
                    raise CandidateError("invalid_base64_response") from None
                return _validate_image(decoded)
        except TimeoutError:
            raise CandidateError("provider_timeout") from None


FIXTURE_JPEG = base64.b64decode(
    "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAMCAgICAgMCAgIDAwMDBAYEBAQEBAgGBgUGCQgKCgkICQkKDA8MCgsOCwkJDRENDg8QEBEQCgwSExIQEw8QEBD/2wBDAQMDAwQDBAgEBAgQCwkLEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBD/wAARCAABAAEDAREAAhEBAxEB/8QAFAABAAAAAAAAAAAAAAAAAAAACP/EABQQAQAAAAAAAAAAAAAAAAAAAAD/xAAVAQEBAAAAAAAAAAAAAAAAAAAHCf/EABQRAQAAAAAAAAAAAAAAAAAAAAD/2gAMAwEAAhEDEQA/ADoDFU3/2Q=="
)


def fixture_responder(request: httpx.Request) -> httpx.Response:
    """Supply the same small synthetic fixture for every style, never an inference."""
    host = request.url.host
    if host == "open.bigmodel.cn":
        return httpx.Response(
            200, json={"data": [{"url": "https://cdn.bigmodel.cn/fixtures/cat.jpg"}]}
        )
    if host == "apihub.agnes-ai.com":
        return httpx.Response(
            200,
            json={
                "data": [{"b64_json": base64.b64encode(FIXTURE_JPEG).decode("ascii")}]
            },
        )
    if host in {"api.cloudflare.com", "cdn.bigmodel.cn", "image.pollinations.ai"}:
        return httpx.Response(
            200, content=FIXTURE_JPEG, headers={"Content-Type": "image/jpeg"}
        )
    raise AssertionError("Unexpected mock host")
