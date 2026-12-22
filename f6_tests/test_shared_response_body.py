"""The production Provider Foundation transport, without network or credentials."""

import asyncio
import base64
import gzip
import json
import zlib

import httpx
import pytest

from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    ProviderError,
    ProviderRegistry,
)
from app.core.services.generation.provider_foundation.response_body import (
    BodyError,
    BodyProfile,
    Encoding,
    read_provider_reply,
)
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from f6_tests.test_caption_body_v3 import CAPTION, SENTINEL, Raw
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN, image, provider_image


class Allowed:
    async def authorize(self, route):
        pass


def packed(value, encoding):
    if not isinstance(value, bytes):
        value = json.dumps(value).encode()
    return (
        gzip.compress(value)
        if encoding == "gzip"
        else zlib.compress(value) if encoding == "deflate" else value
    )


def streamed(value, encoding, *, mime="application/json", status=200, fault=None):
    raw = Raw(packed(value, encoding), fault=fault)
    return (
        httpx.Response(
            status,
            headers={
                "Content-Encoding": encoding,
                "Content-Type": mime,
            },
            stream=raw,
        ),
        raw,
    )


@pytest.mark.parametrize(
    "route",
    [
        "cf_flux_klein",
        "cf_flux_schnell",
        "cf_glm_flash",
        "zveno_gemma4",
        "kandinsky_k6",
    ],
)
@pytest.mark.parametrize("encoding", ["identity", "gzip", "deflate"])
def test_all_shared_routes_one_raw_read(route, encoding):
    async def run():
        bodies = []
        calls = []
        output = image(2)

        def physical(req):
            calls.append(req)
            assert req.headers["Accept-Encoding"] == "identity"
            method, path = req.method, req.url.path
            mime = "application/json"
            if route == "kandinsky_k6":
                if method == "POST":
                    assert path.endswith("/k6-image-t2i")
                    assert (
                        json.loads(req.content)["params"]["query"] == "synthetic prompt"
                    )
                    body = {"task_id": "fixture-task"}
                elif path.endswith("/result"):
                    body = output
                    mime = "image/png; fixture=yes"
                else:
                    body = {"status": "SUCCESS"}
            elif route.startswith("cf_flux"):
                assert method == "POST"
                if route == "cf_flux_klein":
                    assert req.headers["content-type"].startswith(
                        "multipart/form-data;"
                    )
                    assert (
                        b'name="prompt"' in req.content
                        and b"synthetic prompt" in req.content
                    )
                    assert (
                        b'name="seed"' in req.content and b"\r\n123\r\n" in req.content
                    )
                else:
                    assert json.loads(req.content) == {"prompt": "synthetic prompt"}
                body = {
                    "success": True,
                    "result": {"image": base64.b64encode(output).decode()},
                }
            elif route == "cf_glm_flash":
                assert json.loads(req.content)["max_completion_tokens"] == 160
                body = {"success": True, "result": {"response": CAPTION}}
            else:
                assert req.url.host == "api.zveno.ai"
                body = {"choices": [{"message": {"content": CAPTION}}]}
            response, raw = streamed(body, encoding, mime=mime)
            bodies.append(raw)
            return response

        registry = ProviderRegistry(
            transport=httpx.MockTransport(physical),
            policy=Allowed(),
            status_decoder=lambda obj: (
                "succeeded" if obj["status"] == "SUCCESS" else "failed"
            ),
        )
        result = await registry.generate(
            route,
            "synthetic prompt",
            Credentials(TOKEN, ACCOUNT),
            seed=123 if route == "cf_flux_klein" else None,
        )
        if route.startswith("cf_flux") or route == "kandinsky_k6":
            assert result.data == output and result.mime == "image/png"
        else:
            assert result == CAPTION
        assert len(calls) == (3 if route == "kandinsky_k6" else 1)
        assert all(r.closes == 1 for r in bodies)

    asyncio.run(run())


def test_gzip_cf_png_old_red_shared_green():
    async def run():
        original = image(5)
        body = {
            "success": True,
            "result": {"image": base64.b64encode(original).decode()},
        }

        def physical(_):
            return streamed(body, "gzip")[0]

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(physical), trust_env=False
        ) as client:
            async with client.stream("POST", "https://fixture.invalid") as response:
                decoded = b"".join([part async for part in response.aiter_bytes()])
                with pytest.raises(httpx.DecodingError):
                    httpx.Response(200, headers=response.headers, content=decoded)
        registry = ProviderRegistry(
            transport=httpx.MockTransport(physical), policy=Allowed()
        )
        result = await registry.generate(
            "cf_flux_klein", "fixture", Credentials(TOKEN, ACCOUNT), seed=1
        )
        assert result.data == original

    asyncio.run(run())


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("wire_over", "body_wire_cap"),
        ("decoded_over", "body_decoded_cap"),
        ("wire_equal", None),
        ("decoded_equal", None),
        ("crc", "body_decode"),
        ("truncate", "body_decode"),
        ("tail", "body_decode"),
        ("multi", "body_decode"),
        ("raw_deflate", "body_decode"),
        ("mixed", "body_encoding"),
        ("duplicate", "body_encoding"),
        ("unsupported", "body_encoding"),
        ("body_read", "body_read"),
        ("body_close", "body_close"),
        ("first_read", "body_read"),
        ("first_timeout", httpx.ReadTimeout),
        ("first_cancel", asyncio.CancelledError),
        ("buffered_identity_over", "body_decoded_cap"),
        ("buffered_gzip", "body_decode"),
    ],
)
def test_shared_bounded_response_and_first_failure(case, expected):
    async def run():
        value = gzip.compress(b"x" * 128)
        headers = [("Content-Encoding", "gzip")]
        cap = 2048
        fault = None
        if case in ("wire_over", "wire_equal"):
            cap = len(value) - (1 if case == "wire_over" else 0)
            value = gzip.compress(b"x")
            cap = len(value) - (1 if case == "wire_over" else 0)
        if case in ("decoded_equal", "decoded_over"):
            cap = 128
            if case == "decoded_over":
                # Highly compressible payload breaches decoded bound well before wire bound.
                value = gzip.compress(b"x" * 65000)
        if case == "crc":
            value = value[:-8] + bytes(8)
        if case == "truncate":
            value = value[:-1]
        if case == "tail":
            value += b"trailing"
        if case == "multi":
            value += gzip.compress(b"x")
        if case == "raw_deflate":
            value = zlib.compress(b"x")[2:-4]
            headers = [("Content-Encoding", "deflate")]
        if case == "duplicate":
            headers *= 2
        if case in ("mixed", "unsupported"):
            headers = [
                ("Content-Encoding", "gzip, deflate" if case == "mixed" else "br")
            ]
        fault = {
            "body_read": "read",
            "body_close": "close",
            "first_read": "read",
            "first_timeout": "timeout",
            "first_cancel": "cancel",
        }.get(case)

        class CloseAfterFirst(Raw):
            async def aclose(self):
                await super().aclose()
                if case.startswith("first_"):
                    raise httpx.ReadError(SENTINEL)

        stream = CloseAfterFirst(value, fault=fault)

        def physical(req):
            assert req.headers["Accept-Encoding"] == "identity"
            if case == "buffered_identity_over":
                return httpx.Response(200, content=b"y" * 2049)
            if case == "buffered_gzip":
                return httpx.Response(200, headers=headers, content=value)
            return httpx.Response(200, headers=headers, stream=stream)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(physical), trust_env=False
        ) as client:
            pending = read_provider_reply(
                client,
                "GET",
                "https://fixture.invalid",
                profile=BodyProfile.SUCCESS,
                cap=cap,
            )
            if isinstance(expected, str):
                with pytest.raises(BodyError, match=f"^{expected}$"):
                    await pending
            elif expected is None:
                result = await pending
                assert result.encoding is Encoding.GZIP and result.data in (
                    b"x",
                    b"x" * 128,
                )
            else:
                with pytest.raises(expected):
                    await pending
        assert stream.closes == int(not case.startswith("buffered_"))

    asyncio.run(run())


@pytest.mark.parametrize(
    ("body", "status", "expected"),
    [
        (
            {"success": False, "errors": [{"code": 3036}]},
            429,
            DefinitiveQuotaDeniedError,
        ),
        (
            {"success": False, "errors": [{"code": 3036.0}]},
            429,
            "provider_envelope_invalid",
        ),
        (
            {"success": False, "errors": [{"code": 3036, "accepted": True}]},
            429,
            "provider_envelope_invalid",
        ),
        (
            b'{"success":false,"errors":[{"code":3036,"code":3036}]}',
            429,
            "provider_json_invalid",
        ),
        (
            {"success": False, "errors": [{"code": 3036}]},
            200,
            "provider_envelope_invalid",
        ),
        (
            {"success": True, "errors": [{"code": 3036}], "result": {"image": "AA=="}},
            200,
            "provider_envelope_invalid",
        ),
        ({"success": True, "result": {"image": "bad!"}}, 200, "image_base64_invalid"),
        (
            {"success": True, "result": {"image": "AA=="}},
            200,
            "image_signature_or_mime_invalid",
        ),
        (
            {
                "success": True,
                "result": {"image": base64.b64encode(provider_image(1)).decode()},
            },
            200,
            None,
        ),
        (image(2), 200, "provider_json_invalid"),
        (b"malformed", 503, ProviderError),
    ],
)
def test_cf_shared_contract_exact_429_and_json_base64(body, status, expected):
    async def run():
        notes = []
        wire = []

        def physical(_):
            response, raw = streamed(body, "gzip", status=status)
            wire.append(raw)
            return response

        registry = ProviderRegistry(
            transport=httpx.MockTransport(physical),
            policy=Allowed(),
            generation_rejected=notes.append,
        )
        pending = registry.generate(
            "cf_flux_klein", "fixture", Credentials(TOKEN, ACCOUNT), seed=1
        )
        if isinstance(expected, str):
            with pytest.raises(ProviderError, match=f"^{expected}$"):
                await pending
        elif expected is None:
            result = await pending
            assert result.mime == "image/jpeg" and result.data == provider_image(1)
        else:
            with pytest.raises(expected):
                await pending
        assert notes == ([expected] if isinstance(expected, str) else [])
        assert len(wire) == 1 and wire[0].closes == 1

    asyncio.run(run())


def test_kandinsky_result_mime_must_match_signature():
    async def run():
        wire = []
        responses = iter(
            [
                ({"task_id": "one"}, "application/json"),
                ({"status": "SUCCESS"}, "application/json"),
                (image(2), "image/jpeg"),
            ]
        )

        def physical(_):
            body, mime = next(responses)
            response, raw = streamed(body, "deflate", mime=mime)
            wire.append(raw)
            return response

        registry = ProviderRegistry(
            transport=httpx.MockTransport(physical),
            policy=Allowed(),
            status_decoder=lambda _: "succeeded",
        )
        with pytest.raises(ProviderError, match="^image_signature_or_mime_invalid$"):
            await registry.generate(
                "kandinsky_k6", "fixture", Credentials(TOKEN, ACCOUNT)
            )
        assert len(wire) == 3 and all(raw.closes == 1 for raw in wire)

    asyncio.run(run())


def test_unexpected_error_is_not_an_envelope_observation():
    async def run():
        rejected = []
        calls = []

        def physical(req):
            calls.append(req)
            raise TypeError(SENTINEL)

        registry = ProviderRegistry(
            transport=httpx.MockTransport(physical),
            policy=Allowed(),
            generation_rejected=rejected.append,
        )
        with pytest.raises(
            ProviderError, match="^Provider request or response failed$"
        ):
            await registry.generate(
                "cf_flux_klein", "fixture", Credentials(TOKEN, ACCOUNT), seed=1
            )
        assert len(calls) == 1 and not rejected

    asyncio.run(run())
