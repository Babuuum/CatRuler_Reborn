"""T24–T28 active provider wire parity with explicit private synthetic sink."""

import asyncio
import json
import re
import socket
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from time import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest

from app.core.services.generation.credential_routes import text as credential_text
from app.publication_queue import caption_fallback as cf
from app.publication_queue.domain import Claim, digest
from app.publication_queue.generation_adapter import (
    DailyGeneration,
    GenerationObservation,
    Recipe,
)
from app.publication_queue.provider_wire_trace import (
    AuthorityOutcome,
    Phase,
    Terminal,
    WireScope,
    _packet_valid,
    make_trace,
)
from app.services.catruler_workers_free import DailyWorkersFreePolicy
from app.services.cloudflare_billing_evidence import (
    BillingFreeProof,
    SubscriptionEvidence,
)
from f6_tests.test_generation_adapter import (
    ACCOUNT,
    NOW,
    TOKEN,
    provider_image,
    runtime_response,
)

SECRET = "SYNTHETIC-only-private-canary"
TEXT = "Кот и дебют."


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def deny(*args, **kwargs):
        pytest.fail("Physical network is forbidden in provider trace fixtures")

    monkeypatch.setattr(socket.socket, "connect", deny)
    monkeypatch.setattr(socket.socket, "connect_ex", deny)
    monkeypatch.setattr(socket, "getaddrinfo", deny)


class Stream(httpx.AsyncByteStream):
    def __init__(self, body, events, fault=None):
        self.body, self.events, self.fault = body, events, fault

    async def __aiter__(self):
        self.events.append("body")
        yield self.body[:3]
        if self.fault == "partial":
            raise httpx.ReadError(SECRET)
        if self.fault == "cancel":
            raise asyncio.CancelledError
        yield self.body[3:]
        self.events.append("body_complete")

    async def aclose(self):
        self.events.append("response_close")
        if self.fault == "response_close":
            raise httpx.CloseError(SECRET)


def stable_multipart(headers, body):
    content_type = headers.get("content-type", "")
    if not content_type.startswith("multipart/form-data;"):
        return headers, body
    match = re.fullmatch(r"multipart/form-data; boundary=([0-9a-f]{32})", content_type)
    assert match is not None
    boundary = match[1].encode()
    marker = b"--" + boundary
    assert body.startswith(marker + b"\r\n")
    assert body.endswith(marker + b"--\r\n")
    assert int(headers["content-length"]) == len(body)
    # The stock CF image contract has exactly prompt then seed. Preserve all bytes
    # except the three actual delimiter tokens, never replace bytes inside fields.
    parts = body.split(marker)
    assert len(parts) == 4 and parts[0] == b"" and parts[-1] == b"--\r\n"
    for name, part in zip((b"prompt", b"seed"), parts[1:-1], strict=True):
        prefix = b'\r\nContent-Disposition: form-data; name="' + name + b'"\r\n\r\n'
        assert part.startswith(prefix) and part.endswith(b"\r\n")
        assert part[len(prefix) : -2] and b"\r\n--" not in part[len(prefix) : -2]
    headers = dict(headers)
    headers["content-type"] = content_type.replace(match[1], "0" * 32)
    return headers, (b"--" + b"0" * 32).join(parts)


@pytest.mark.parametrize(
    "fault", ["header", "close", "length", "extra_part", "wrong_name"]
)
def test_t24_multipart_boundary_normalization_rejects_malformed(fault):
    boundary = b"a" * 32
    marker = b"--" + boundary
    body = (
        marker
        + b'\r\nContent-Disposition: form-data; name="prompt"\r\n\r\ncat\r\n'
        + marker
        + b'\r\nContent-Disposition: form-data; name="seed"\r\n\r\n1\r\n'
        + marker
        + b"--\r\n"
    )
    headers = {
        "content-type": "multipart/form-data; boundary=" + boundary.decode(),
        "content-length": str(len(body)),
    }
    stable_multipart(headers, body)
    if fault == "header":
        headers["content-type"] = "multipart/form-data; boundary=" + "b" * 32
    elif fault == "close":
        body = body[:-4] + b"?\r\n"
        headers["content-length"] = str(len(body))
    elif fault == "length":
        headers["content-length"] = str(len(body) + 1)
    elif fault == "extra_part":
        body = body.replace(b"cat", b"cat\r\n" + marker + b"\r\nextra")
        headers["content-length"] = str(len(body))
    else:
        body = body.replace(b'"seed"', b'"fake"')
    with pytest.raises(AssertionError):
        stable_multipart(headers, body)


class Leaf(httpx.AsyncBaseTransport):
    def __init__(self, answer, events, calls, fault=None):
        self.answer, self.events, self.calls, self.fault = answer, events, calls, fault

    async def handle_async_request(self, request):
        self.events.append("inner")
        body = await request.aread()
        headers = dict(request.headers)
        headers, body = stable_multipart(headers, body)
        if "rquid" in headers:
            assert UUID(headers["rquid"]).version == 4
            headers["rquid"] = "validated-random-uuid4"
        self.calls.append((request.method, str(request.url), headers, body))
        status, body = self.answer(request)
        return httpx.Response(
            status,
            headers={
                "Content-Type": "application/json",
                "Content-Length": str(len(body)),
                "Date": format_datetime(datetime.now(UTC), usegmt=True),
            },
            stream=Stream(body, self.events, self.fault),
        )

    async def aclose(self):
        self.events.append("transport_close")
        if self.fault == "transport_close":
            raise httpx.CloseError(SECRET)


def encoded(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def scope(now=NOW):
    return WireScope(uuid4(), now + timedelta(hours=1), 1, "a" * 64, uuid4())


class Sink:
    def __init__(self, events):
        self.events, self.records, self.allowed = events, [], False

    def __call__(self, packet):
        assert self.allowed and _packet_valid(packet) and len(packet) <= 8192
        assert all(
            x not in packet
            for x in (
                SECRET.encode(),
                TOKEN.encode(),
                TEXT.encode(),
                b"https://",
                b"Authorization",
                b"access_token",
                b"response_body",
            )
        )
        self.events.append("sink")
        self.records.append(json.loads(packet.split(b"\n", 1)[0][len(b"MESSAGE=") :]))
        return True


def assert_record(record, phase, base, claim=None, ordinal=None, rank=None):
    assert record["phase"] == phase.value
    assert record["scope"]["occurrence"] == base.occurrence.hex
    assert record["scope"]["invocation"] == base.invocation.hex
    assert record["scope"]["due"] == base.due.isoformat(timespec="microseconds")
    assert record["scope"]["claim_owner"] == (claim.owner.hex if claim else None)
    assert record["scope"]["ordinal"] == ordinal and record["scope"]["rank"] == rank
    assert record["milestones"][-1] == "terminal"


def incomplete_http_denial(record, status):
    assert (
        record["entry"],
        record["http_status"],
        record["wire_evidence"],
        record["parser"],
        record["authority"],
        record["business_decision"],
        record["terminal"],
        record["reason"],
    ) == (
        "entered",
        status,
        "incomplete",
        "unknown",
        "unknown",
        "unknown",
        "unknown",
        "unresolved",
    )
    assert record["body_bytes"] is None
    assert record["milestones"] == [
        "entered",
        "headers",
        "response_closed",
        "transport_closed",
        "terminal",
    ]


def complete(record):
    assert record["wire_evidence"] == "complete" and record["milestones"] == [
        "entered",
        "headers",
        "body_complete",
        "response_closed",
        "transport_closed",
        "terminal",
    ]
    assert record["http_status"] == 200 and record["body_bytes"] > 0


@pytest.mark.parametrize(
    "mode", ["valid", "bad_json", "http_denied", "timeout", "prewire"]
)
@pytest.mark.asyncio
async def test_t24_t25_actual_billing_trace_parity(monkeypatch, mode):
    assert await billing_case(monkeypatch, mode, True) == await billing_case(
        monkeypatch, mode, False
    )


async def billing_case(monkeypatch, mode, traced):
    events, calls = [], []
    base = scope()
    sink = Sink(events)

    def answer(request):
        assert (
            request.method == "GET"
            and request.headers["Authorization"] == f"Bearer {SECRET}"
        )
        if mode == "timeout":
            raise httpx.ReadTimeout(SECRET)
        if mode == "http_denied":
            return 401, b"private invalid payload"
        if mode == "bad_json":
            return 200, b"{"
        return 200, encoded(
            dict(
                success=True,
                errors=[],
                result=[],
                result_info=dict(page=1, per_page=25),
            )
        )

    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **kw: Leaf(answer, events, calls)
    )

    async def admit():
        return NOW if mode == "prewire" else NOW + timedelta(minutes=1)

    # Billing emits only after its own actual terminal admission decision.
    sink.allowed = True
    evidence = SubscriptionEvidence(
        ACCOUNT,
        "a" * 64,
        admit,
        lambda: SECRET,
        clock=lambda: NOW,
        trace_factory=(
            (lambda: make_trace(base, Phase.CF_BILLING_SUBSCRIPTIONS, sink=sink))
            if traced
            else None
        ),
    )
    first = await evidence.get()
    assert (type(first) is BillingFreeProof) == (mode == "valid")
    assert await evidence.get() is first
    assert len(calls) == (0 if mode == "prewire" else 1)
    parity = (type(first), calls, [e for e in events if e != "sink"])
    if not traced:
        assert not sink.records and await evidence.cached() is first
        return parity
    assert len(sink.records) == 1
    rec = sink.records[0]
    assert_record(rec, Phase.CF_BILLING_SUBSCRIPTIONS, base)
    assert events[-1] == "sink"
    if mode == "valid":
        complete(rec)
        assert (rec["parser"], rec["authority"], rec["terminal"]) == (
            "accepted",
            "accepted",
            "accepted",
        )
    elif mode == "prewire":
        assert (
            rec["entry"] == "prewire_denied"
            and rec["http_status"] is None
            and rec["reason"] == "pre_wire_denied"
        )
    elif mode == "timeout":
        assert (
            rec["entry"] == "entered"
            and rec["reason"] == "read_timeout"
            and rec["wire_evidence"] == "incomplete"
        )
    else:
        assert (
            rec["http_status"] == (401 if mode == "http_denied" else 200)
            and rec["authority"] == "denied"
        )
    assert await evidence.cached() is first
    return parity


@pytest.mark.parametrize("ordinal", [0, 1])
@pytest.mark.parametrize("mode", ["valid", "bad_json", "timeout", "prewire"])
@pytest.mark.asyncio
async def test_t24_t25_actual_cf_generation_trace_parity(ordinal, mode):
    base, owner = scope(), uuid4()
    assert await generation_case(
        ordinal, mode, base, owner, True
    ) == await generation_case(ordinal, mode, base, owner, False)


async def generation_case(
    ordinal, mode, base, owner, traced, *, bad_owner=False, fault=None
):
    events, calls = [], []
    sink = Sink(events)
    claim = Claim("one", base.due, owner, 1, 7)

    def answer(request):
        assert request.method == "POST" and request.url.host == "api.cloudflare.com"
        if mode == "timeout":
            raise httpx.ReadTimeout(SECRET)
        if mode == "bad_json":
            return 200, b"{"
        if mode == "caption_length":
            return 200, encoded(
                dict(
                    success=True,
                    result=dict(
                        choices=[
                            dict(finish_reason="length", message=dict(content=SECRET))
                        ]
                    ),
                )
            )
        if mode == "caption_format":
            return 200, encoded(
                dict(
                    success=True,
                    result=dict(
                        choices=[
                            dict(
                                finish_reason="stop",
                                message=dict(content="Кот." + SECRET),
                            )
                        ]
                    ),
                )
            )
        raw = runtime_response(ordinal)
        return raw.status_code, raw.content

    settings = SimpleNamespace(
        CLOUDFLARE_API_TOKEN=TOKEN,
        CLOUDFLARE_ACCOUNT_ID=ACCOUNT,
        OPEN_ROUTER_API_KEY="",
        HUGGING_FACE_API_KEY="",
        POLLEN_API_KEY="",
    )
    row = SimpleNamespace(
        provider="cloudflare",
        account_id=ACCOUNT,
        dashboard_status="free",
        machine_status="unverified",
        dashboard_observed_at=NOW,
    )
    policy = DailyWorkersFreePolicy(
        ACCOUNT, AsyncMock(return_value=row), clock=lambda: NOW
    )
    generator = DailyGeneration(
        settings,
        policy,
        transport_factory=lambda: Leaf(answer, events, calls, fault),
        trace_scope=base if traced else None,
        trace_sink=sink if traced else None,
    )
    generator.bind_trace_claim(claim)
    if bad_owner:
        generator.bind_trace_claim(Claim("one", base.due, uuid4(), 1, 7))

    async def admit():
        return mode != "prewire"

    recipe = Recipe.from_due(ACCOUNT, base.due, caption_version=2)
    if fault == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await generator.generate(recipe, ordinal, admit)
        result = asyncio.CancelledError
    elif mode == "valid" and fault is None:
        result = await generator.generate(recipe, ordinal, admit)
        assert result == (TEXT.encode() if not ordinal else provider_image(ordinal))
    else:
        with pytest.raises(Exception) as caught:
            await generator.generate(recipe, ordinal, admit)
        result = type(caught.value)
    assert not sink.records and len(calls) == (0 if mode == "prewire" else 1)
    sink.allowed = True
    generator.finish_wire_trace(
        (
            AuthorityOutcome.ACCEPTED
            if mode == "valid" and fault is None
            else AuthorityOutcome.UNKNOWN
        ),
        Terminal.ACCEPTED if mode == "valid" and fault is None else Terminal.UNKNOWN,
    )
    generator.finish_wire_trace(AuthorityOutcome.ACCEPTED, Terminal.ACCEPTED)
    parity = (result, calls, [e for e in events if e != "sink"])
    if not traced or bad_owner:
        assert not sink.records
        return parity
    assert len(sink.records) == 1 and events[-1] == "sink"
    rec = sink.records[0]
    assert_record(
        rec,
        Phase.CF_CAPTION if ordinal == 0 else Phase.CF_IMAGE,
        base,
        claim,
        ordinal,
        0 if ordinal == 0 else None,
    )
    if fault is not None:
        assert rec["terminal"] == "unknown" and rec["wire_evidence"] == "incomplete"
        assert rec["business_decision"] == "unknown"
        missing = {
            "partial": "body_complete",
            "cancel": "body_complete",
            "response_close": "response_closed",
            "transport_close": "transport_closed",
        }[fault]
        assert missing not in rec["milestones"]
    elif mode == "valid":
        complete(rec)
        assert rec["parser"] == "accepted" and rec["authority"] == "accepted"
    elif mode == "prewire":
        assert rec["entry"] == "prewire_denied" and rec["http_status"] is None
    elif mode == "timeout":
        assert rec["reason"] == "read_timeout" and rec["wire_evidence"] == "incomplete"
    else:
        assert rec["http_status"] == 200 and rec["authority"] == "unknown"
        if ordinal == 0:
            assert rec["parser"] == "denied"
            assert (
                rec["reason"]
                == {
                    "bad_json": "caption_shape",
                    "caption_length": "caption_finish_length",
                    "caption_format": "caption_format",
                }[mode]
            )
    return parity


@pytest.mark.parametrize("mode", ["caption_length", "caption_format"])
@pytest.mark.asyncio
async def test_caption_parser_exact_safe_reason_and_unchanged_failure(mode):
    base, owner = scope(), uuid4()
    assert await generation_case(0, mode, base, owner, True) == await generation_case(
        0, mode, base, owner, False
    )


@pytest.mark.asyncio
async def test_t27_mismatched_claim_drops_trace_not_generation():
    base, owner = scope(), uuid4()
    assert await generation_case(
        1, "valid", base, owner, True, bad_owner=True
    ) == await generation_case(1, "valid", base, owner, False)


@pytest.mark.parametrize(
    "mode",
    [
        "giga_valid",
        "giga_auth_denied",
        "giga_chat_denied",
        "or_valid",
        "or_key_empty",
        "or_model_denied",
        "or_chat_denied",
    ],
)
@pytest.mark.asyncio
async def test_t24_t27_actual_caption_phases_and_shared_close(mode):
    now, owner = datetime.now(UTC), uuid4()
    base = scope(now)
    assert await caption_case(mode, now, base, owner, True) == await caption_case(
        mode, now, base, owner, False
    )


async def caption_case(mode, now, base, owner, traced, *, no_trace_metadata=False):
    claim = Claim("one", base.due, owner, 1, 7)
    events, calls = [], []
    sink = Sink(events)

    def answer(request):
        url = str(request.url)
        if url == credential_text.GIGACHAT_OAUTH_URL:
            assert request.headers["Authorization"] == f"Basic {SECRET}"
            if mode == "giga_auth_denied":
                return 401, b"bad auth"
            return 200, encoded(
                dict(
                    access_token="SYNTHETIC-temp-token",
                    expires_at=int(time() + 1000) * 1000,
                )
            )
        if url == credential_text.GIGACHAT_CHAT_URL:
            assert request.headers["Authorization"] == "Bearer SYNTHETIC-temp-token"
            if mode == "giga_chat_denied":
                return 500, b"bad chat"
            return 200, encoded(
                dict(choices=[dict(finish_reason="stop", message=dict(content=TEXT))])
            )
        assert request.headers["Authorization"] == f"Bearer {SECRET}"
        if url == cf.KEY_URL:
            empty = mode == "or_key_empty"
            return 200, encoded(
                dict(
                    data=dict(
                        label="test-scope",
                        limit=0,
                        limit_remaining=0,
                        is_free_tier=True,
                        free_model_daily_requests=dict(
                            remaining=0 if empty else 2, used=2 if empty else 0, limit=2
                        ),
                    )
                )
            )
        if url == cf.MODEL_URL:
            return 200, encoded(
                dict(
                    data=dict(
                        id=cf.OPEN_MODEL,
                        pricing=dict(
                            prompt="0",
                            completion="0.01" if mode == "or_model_denied" else "0",
                        ),
                    )
                )
            )
        assert url == cf.CHAT_URL and request.method == "POST"
        assert json.loads(request.content)["provider"]["max_price"] == dict(
            prompt=0, completion=0
        )
        if mode == "or_chat_denied":
            return 500, b"bad chat"
        return 200, encoded(
            dict(
                model=cf.OPEN_MODEL,
                choices=[dict(finish_reason="stop", message=dict(content=TEXT))],
            )
        )

    def role(name, role_scope):
        return cf.CaptionRole(
            name,
            digest(SECRET.encode()),
            lambda: SECRET,
            now,
            now + timedelta(minutes=4),
            True,
            True,
            True,
            role_scope,
            "approved-provider",
            True,
            True,
            "test-scope",
        )

    async def before():
        pass

    chain = cf.CaptionFallback(
        ACCOUNT,
        role("giga", "GIGACHAT_API_B2B"),
        role("or", "openrouter_zero_cap"),
        lambda: Leaf(answer, events, calls),
        before,
        clock=lambda: now,
        trace_scope=base if traced else None,
        trace_sink=sink if traced else None,
    )
    chain.bind_trace_claim(claim)
    rank = 1 if mode.startswith("giga") else 2
    admission = await chain.admission(rank)
    assert not sink.records
    denied = mode in ("or_key_empty", "or_model_denied")
    assert (admission.authorization is None) == denied
    sink.allowed = True
    chain.finish_admission_trace(
        AuthorityOutcome.DENIED if denied else AuthorityOutcome.ACCEPTED,
        Terminal.DENIED if denied else Terminal.ACCEPTED,
    )
    if rank == 2 and traced and not no_trace_metadata:
        assert [x["phase"] for x in sink.records] == ["or_key", "or_model"]
        key, model = sink.records
        assert (
            key["client_nonce"] == model["client_nonce"]
            and key["nonce"] != model["nonce"]
        )
        assert_record(key, Phase.OR_KEY, base, claim, 0, 2)
        assert_record(model, Phase.OR_MODEL, base, claim, 0, 2)
        complete(key)
        outcome = "denied" if denied else "accepted"
        assert (
            key["parser"],
            key["authority"],
            key["business_decision"],
            key["terminal"],
        ) == ("accepted", outcome, outcome, outcome)
        if mode == "or_key_empty":
            assert (
                model["entry"],
                model["http_status"],
                model["body_bytes"],
                model["parser"],
                model["authority"],
                model["business_decision"],
                model["terminal"],
                model["reason"],
                model["wire_evidence"],
            ) == (
                "prewire_denied",
                None,
                None,
                "not_run",
                "denied",
                "denied",
                "denied",
                "pre_wire_denied",
                "incomplete",
            )
            assert model["milestones"] == ["terminal"]
        else:
            complete(model)
            assert (
                model["parser"],
                model["authority"],
                model["business_decision"],
                model["terminal"],
            ) == ("accepted", outcome, outcome, outcome)
    if denied:
        assert len(calls) == (1 if mode == "or_key_empty" else 2)
        return (admission.reason, calls, [e for e in events if e != "sink"])
    sink.allowed = False
    count = len(sink.records)
    observed = GenerationObservation()
    if mode.endswith("denied"):
        with pytest.raises(Exception) as caught:
            await chain.infer(
                chain.choices[rank],
                "synthetic-prompt",
                admission.authorization,
                now + timedelta(seconds=30),
                observed,
                caption_version=2,
            )
        result = type(caught.value)
    else:
        assert (
            await chain.infer(
                chain.choices[rank],
                "synthetic-prompt",
                admission.authorization,
                now + timedelta(seconds=30),
                observed,
                caption_version=2,
            )
            == TEXT.encode()
        )
        result = TEXT.encode()
    assert len(sink.records) == count
    sink.allowed = True
    chain.finish_inference_trace(
        (
            AuthorityOutcome.UNKNOWN
            if mode.endswith("denied")
            else AuthorityOutcome.ACCEPTED
        ),
        Terminal.UNKNOWN if mode.endswith("denied") else Terminal.ACCEPTED,
    )
    parity = (admission.reason, result, calls, [e for e in events if e != "sink"])
    if not traced:
        assert not sink.records
        return parity
    recs = {x["phase"]: x for x in sink.records[count:]}
    if rank == 1:
        assert set(recs) == {"giga_oauth", "giga_completion"}
        assert_record(recs["giga_oauth"], Phase.GIGA_OAUTH, base, claim, 0, 1)
        assert_record(recs["giga_completion"], Phase.GIGA_COMPLETION, base, claim, 0, 1)
        oauth, completion = recs["giga_oauth"], recs["giga_completion"]
        assert oauth["nonce"] != completion["nonce"]
        if mode == "giga_auth_denied":
            assert len(calls) == 1 and completion["entry"] == "unknown"
            incomplete_http_denial(oauth, 401)
            assert (
                completion["http_status"],
                completion["body_bytes"],
                completion["parser"],
                completion["authority"],
                completion["business_decision"],
                completion["terminal"],
                completion["reason"],
                completion["wire_evidence"],
            ) == (
                None,
                None,
                "unknown",
                "unknown",
                "unknown",
                "unknown",
                "unresolved",
                "incomplete",
            )
            assert completion["milestones"] == ["terminal"]
        else:
            assert len(calls) == 2 and oauth["parser"] == "accepted"
            complete(oauth)
            outcome = "accepted" if mode == "giga_valid" else "unknown"
            assert (
                oauth["authority"],
                oauth["business_decision"],
                oauth["terminal"],
            ) == (outcome,) * 3
            if mode == "giga_valid":
                complete(completion)
                assert (
                    completion["parser"],
                    completion["authority"],
                    completion["business_decision"],
                    completion["terminal"],
                ) == ("accepted",) * 4
            else:
                incomplete_http_denial(completion, 500)
    else:
        assert set(recs) == {"or_completion"} and len(calls) == 3
        assert_record(recs["or_completion"], Phase.OR_COMPLETION, base, claim, 0, 2)
        completion = recs["or_completion"]
        if mode == "or_valid":
            complete(completion)
            assert (
                completion["parser"],
                completion["authority"],
                completion["business_decision"],
                completion["terminal"],
            ) == ("accepted",) * 4
        else:
            incomplete_http_denial(completion, 500)
    assert events[-1] == "sink"

    return parity


@pytest.mark.asyncio
async def test_t24_metadata_rng_failure_is_advisory_only(monkeypatch):
    now, owner = datetime.now(UTC), uuid4()
    base = scope(now)
    expected = await caption_case("or_valid", now, base, owner, False)

    def no_rng():
        raise OSError("synthetic telemetry-only nonce failure")

    monkeypatch.setattr(cf, "uuid4", no_rng)
    assert (
        await caption_case("or_valid", now, base, owner, True, no_trace_metadata=True)
        == expected
    )


@pytest.mark.parametrize(
    "fault", ["partial", "cancel", "response_close", "transport_close"]
)
@pytest.mark.asyncio
async def test_t26_real_stream_failure_does_not_change_operation(fault):
    base, owner = scope(), uuid4()
    assert await generation_case(
        0, "valid", base, owner, True, fault=fault
    ) == await generation_case(0, "valid", base, owner, False, fault=fault)
