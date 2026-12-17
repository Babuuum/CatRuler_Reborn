"""One explicitly authorized, anonymous, non-retrying Pollinations Classic call."""

import argparse
import asyncio
import json
from pathlib import Path
from time import monotonic
from urllib.parse import quote

import httpx

from tools.functional.candidate_images import (
    MAX_IMAGE,
    CandidateError,
    CandidateImage,
    _bounded_response,
    _validate_image,
)

ORIGIN = "https://image.pollinations.ai"
CLASSIC_PARAMS = {"model": "sana", "width": 768, "height": 768}
MAX_ERROR_BODY = 4096


class ClassicLimitError(CandidateError):
    def __init__(self, retry_after_seconds: int | None):
        super().__init__("classic_free_ip_limit")
        self.retry_after_seconds = retry_after_seconds


def _request_url(prompt: str) -> str:
    if (
        not 1 <= len(prompt) <= 500
        or not prompt.strip()
        or prompt.strip() in {".", ".."}
    ):
        raise CandidateError("invalid_prompt")
    return f"{ORIGIN}/prompt/{quote(prompt, safe='')}"


async def generate_one(
    prompt: str, *, transport: httpx.MockTransport | None = None
) -> CandidateImage:
    """Use exactly one fixed-origin GET; injection is reserved for stock mock transport."""
    if transport is not None and type(transport) is not httpx.MockTransport:
        raise TypeError("Only HTTPX MockTransport may override live defaults")
    url = _request_url(prompt)
    try:
        async with (
            asyncio.timeout(60),
            httpx.AsyncClient(
                transport=transport,
                verify=True,
                timeout=httpx.Timeout(55, connect=10),
                follow_redirects=False,
                trust_env=False,
                headers={"Accept-Encoding": "identity"},
                event_hooks={"response": [], "request": []},
            ) as client,
        ):

            async def classify_limit(response: httpx.Response) -> None:
                if response.status_code != 402:
                    return
                if (
                    response.headers.get("content-encoding", "identity").lower()
                    != "identity"
                ):
                    return
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(body) + len(chunk) > MAX_ERROR_BODY:
                        return
                    body.extend(chunk)
                try:
                    payload = json.loads(body)
                except (ValueError, UnicodeError):
                    return
                if not isinstance(payload, dict) or payload.get("code") != "FREE_LIMIT":
                    return
                raw_delay = response.headers.get("retry-after", "")
                seconds = (
                    int(raw_delay)
                    if raw_delay.isascii()
                    and raw_delay.isdigit()
                    and len(raw_delay) <= 6
                    else None
                )
                raise ClassicLimitError(seconds)

            client.event_hooks["response"].append(classify_limit)
            content, mime = await _bounded_response(
                client, "GET", url, MAX_IMAGE, params=CLASSIC_PARAMS
            )
            return _validate_image(content, mime)
    except TimeoutError:
        raise CandidateError("provider_timeout") from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--prompt", required=True)
    parser.add_argument(
        "--output", required=True, type=Path, help="New private output directory"
    )
    parser.add_argument(
        "--live", action="store_true", help="Send one real anonymous GET"
    )
    args = parser.parse_args(argv)
    try:
        _request_url(args.prompt)
    except CandidateError:
        parser.error("Provide a non-empty prompt of at most 500 characters")
    if not args.live:
        print(
            json.dumps({"model": "sana", "status": "planned", "provider_requests": 0})
        )
        return 0
    try:
        args.output.mkdir(mode=0o700)
    except OSError:
        print(json.dumps({"status": "output_unavailable", "provider_requests": 0}))
        return 2
    started = monotonic()
    result = {"model": "sana", "status": "unknown", "requests_allowed": 1}
    try:
        image = asyncio.run(generate_one(args.prompt))
        artifact = f"result.{image.extension}"
        with (args.output / artifact).open("xb") as file:
            file.write(image.body)
        result.update(status="image_received", artifact=artifact, provider_calls=1)
    except ClassicLimitError as exc:
        result.update(status=exc.code, retry_after_seconds=exc.retry_after_seconds)
    except CandidateError as exc:
        result.update(status=exc.code)
    except OSError:
        result.update(status="output_unavailable_after_request")
    result["elapsed_seconds"] = round(monotonic() - started, 3)
    print(json.dumps(result))
    return 0 if result["status"] == "image_received" else 2


if __name__ == "__main__":
    raise SystemExit(main())
