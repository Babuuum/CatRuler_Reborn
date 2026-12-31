"""Actual streamed response framing and exact bounded reader oracles."""

import asyncio
import gzip
import json
import zlib

import httpx
import pytest

from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    ProviderRegistry,
)
from app.core.services.generation.provider_foundation.caption_body import (
    Encoding,
    read_caption_body,
)
from app.core.services.generation.provider_foundation.caption_contract import (
    CaptionContractError,
    cloudflare_quota,
)
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN

CAPTION = "Кот и дебют."
PAYLOAD = json.dumps(
    {
        "success": True,
        "result": {
            "choices": [{"finish_reason": "stop", "message": {"content": CAPTION}}]
        },
    }
).encode()
SENTINEL = "SYNTHETIC-upstream-sentinel"


class Raw(httpx.AsyncByteStream):
    def __init__(self, value, *, fault=None, chunk=7):
        self.value = value
        self.fault = fault
        self.chunk = chunk
        self.closes = 0

    async def __aiter__(self):
        if self.fault == "cancel":
            raise asyncio.CancelledError
        for offset in range(0, len(self.value), self.chunk):
            yield self.value[offset : offset + self.chunk]
        if self.fault == "read":
            raise httpx.ReadError(SENTINEL)
        if self.fault == "timeout":
            raise httpx.ReadTimeout(SENTINEL)

    async def aclose(self):
        self.closes += 1
        if self.fault == "close":
            raise httpx.ReadError(SENTINEL)


@pytest.mark.parametrize(
    ("case", "headers", "data", "cap", "fault", "expected"),
    [
        ("identity", [], PAYLOAD, len(PAYLOAD), None, Encoding.IDENTITY),
        (
            "gzip",
            [("Content-Encoding", "GZIP")],
            gzip.compress(PAYLOAD, mtime=0),
            2048,
            None,
            Encoding.GZIP,
        ),
        (
            "deflate",
            [("Content-Encoding", "deflate")],
            zlib.compress(PAYLOAD),
            2048,
            None,
            Encoding.DEFLATE,
        ),
        (
            "bad_crc",
            [("Content-Encoding", "gzip")],
            gzip.compress(PAYLOAD, mtime=0)[:-8] + bytes(8),
            2048,
            None,
            "caption_decode",
        ),
        (
            "truncated",
            [("Content-Encoding", "gzip")],
            gzip.compress(PAYLOAD, mtime=0)[:-1],
            2048,
            None,
            "caption_decode",
        ),
        (
            "junk",
            [("Content-Encoding", "gzip")],
            gzip.compress(PAYLOAD, mtime=0) + b"x",
            2048,
            None,
            "caption_decode",
        ),
        (
            "two_members",
            [("Content-Encoding", "gzip")],
            gzip.compress(PAYLOAD, mtime=0) * 2,
            2048,
            None,
            "caption_decode",
        ),
        (
            "unsupported",
            [("Content-Encoding", "br")],
            b"x",
            2048,
            None,
            "caption_encoding",
        ),
        (
            "stacked",
            [("Content-Encoding", "gzip, deflate")],
            b"x",
            2048,
            None,
            "caption_encoding",
        ),
        (
            "duplicate",
            [("Content-Encoding", "gzip"), ("Content-Encoding", "gzip")],
            b"x",
            2048,
            None,
            "caption_encoding",
        ),
        (
            "raw_deflate",
            [("Content-Encoding", "deflate")],
            zlib.compress(PAYLOAD)[2:-4],
            2048,
            None,
            "caption_decode",
        ),
        (
            "wire_exact",
            [("Content-Encoding", "gzip")],
            gzip.compress(b"x", mtime=0),
            len(gzip.compress(b"x", mtime=0)),
            None,
            Encoding.GZIP,
        ),
        (
            "wire_plus_one",
            [("Content-Encoding", "gzip")],
            gzip.compress(b"x", mtime=0),
            len(gzip.compress(b"x", mtime=0)) - 1,
            None,
            "caption_wire_cap",
        ),
        (
            "decode_exact",
            [("Content-Encoding", "gzip")],
            gzip.compress(b"x" * 128, mtime=0),
            128,
            None,
            Encoding.GZIP,
        ),
        (
            "decode_plus_one",
            [("Content-Encoding", "gzip")],
            gzip.compress(b"x" * 129, mtime=0),
            128,
            None,
            "caption_decoded_cap",
        ),
        ("read", [], PAYLOAD, 2048, "read", "caption_body_read"),
        ("read_timeout", [], PAYLOAD, 2048, "timeout", httpx.ReadTimeout),
        ("cancel", [], PAYLOAD, 2048, "cancel", asyncio.CancelledError),
        ("close", [], PAYLOAD, 2048, "close", "caption_body_close"),
    ],
)
def test_raw_caption_response(case, headers, data, cap, fault, expected):
    async def run():
        raw = Raw(data, fault=fault)
        calls = []

        def physical(req):
            calls.append(req)
            assert req.headers["Accept-Encoding"] == "identity"
            return httpx.Response(200, headers=headers, stream=raw)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(physical), trust_env=False
        ) as client:
            coro = read_caption_body(client, "https://fixture.invalid/", cap=cap)
            if isinstance(expected, Encoding):
                body = await coro
                assert body.status == 200 and body.encoding is expected
                orig = (
                    data
                    if expected is Encoding.IDENTITY
                    else zlib.decompress(data, 31 if expected is Encoding.GZIP else 15)
                )
                assert body.data == orig and repr(body).find(CAPTION) == -1
            elif isinstance(expected, type):
                with pytest.raises(expected):
                    await coro
            else:
                with pytest.raises(CaptionContractError, match=f"^{expected}$"):
                    await coro
        assert len(calls) == 1 and raw.closes == 1, case

    asyncio.run(run())


def test_old_double_decoder_reproduced_and_new_registry_reads_real_stream():
    class Allowed:
        async def authorize(self, route):
            assert route.key == "cf_glm_flash"

    async def run():
        calls = []

        def physical(req):
            calls.append(req)
            return httpx.Response(
                200,
                headers={"Content-Encoding": "gzip"},
                stream=Raw(gzip.compress(PAYLOAD)),
            )

        transport = httpx.MockTransport(physical)
        async with httpx.AsyncClient(transport=transport, trust_env=False) as client:
            async with client.stream("POST", "https://fixture.invalid/") as upstream:
                decoded = b"".join([chunk async for chunk in upstream.aiter_bytes()])
                with pytest.raises(httpx.DecodingError):
                    httpx.Response(
                        upstream.status_code, headers=upstream.headers, content=decoded
                    )
        rejected = []
        registry = ProviderRegistry(
            transport=httpx.MockTransport(physical),
            policy=Allowed(),
            caption_rejected=rejected.append,
        )
        assert (
            await registry.generate("cf_glm_flash", "Кот", Credentials(TOKEN, ACCOUNT))
            == CAPTION
        )
        assert len(calls) == 2 and not rejected
        assert calls[-1].headers["Accept-Encoding"] == "identity"

    asyncio.run(run())


@pytest.mark.parametrize(
    "body",
    [
        b'{"success":false,"errors":[{"code":3036}]}',
        b'{"success":false,"errors":[{"code":3036,"message":"synthetic"}],"result":null}',
    ],
)
def test_exact_quota_is_accepted(body):
    assert cloudflare_quota(body) is None


@pytest.mark.parametrize(
    "body",
    [
        b'{"success":false,"success":false,"errors":[{"code":3036}]}',
        b'{"success":false,"errors":[{"code":3036.0}]}',
        b'{"success":true,"errors":[{"code":3036}]}',
        b'{"success":false,"errors":[{"code":3036}],"messages":["contradiction"]}',
        b'{"success":false,"errors":[{"code":3036}],"result":{"text":"contradiction"}}',
        b'{"success":false,"errors":[{"code":3036,"code":3036}]}',
        b'{"success":false,"errors":[{"code":3036,"message":NaN}]}',
        b'{"success":false,"errors":[{"code":3036,"accepted":true}]}',
    ],
)
def test_ambiguous_quota_stays_unknown(body):
    with pytest.raises(CaptionContractError, match="^caption_quota_unconfirmed$"):
        cloudflare_quota(body)
