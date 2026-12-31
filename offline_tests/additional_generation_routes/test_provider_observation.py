"""Provider branch closed telemetry contract and physical PERS request census."""

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest

from app.core.services.generation.credential_routes.expansion import (
    Admission,
    CredentialRouteError,
    ExperimentPolicy,
    ProtectedAccount,
    gigachat_pers,
)
from app.core.services.generation.observation import (
    Channel,
    Method,
    Mode,
    Model,
    Observer,
    Reason,
    Route,
    Scope,
    Signal,
    Stage,
    bind_scope,
)

_RELEASE = "a" * 40
_OCI = "sha256:" + "b" * 64
_SENSITIVE = "do-not-export-this-fixture-secret"
_MODELS = ("GigaChat-2", "GigaChat-2-Pro", "GigaChat-2-Max", "GigaChat-3-Ultra")
_FIELDS = frozenset(
    {
        "v",
        "seq",
        "session",
        "release_sha",
        "installed_oci",
        "utc_epoch_ms",
        "elapsed_ms_same_process",
        "operation",
        "occurrence",
        "epoch",
        "attempt",
        "frame",
        "rank",
        "route",
        "model",
        "stage",
        "signal",
        "mode",
        "reason",
        "method",
        "http_status",
    }
)


def records(channel):
    rows, drops = channel.drain()
    assert _SENSITIVE not in "".join(rows)
    parsed = [json.loads(row) for row in rows]
    assert all(row.keys() == _FIELDS for row in parsed)
    return parsed, drops


def test_closed_encoder_rejects_noncanonical_values_and_unknown_fields():
    channel = Channel(_RELEASE)
    scope = Scope(uuid4(), 1)
    obs = Observer(channel, scope, Route.MODELSCOPE_RANKED)
    for false_value in (_SENSITIVE, {}, b"x", 401, True, None):
        obs.emit(Stage.SUBMIT, false_value)
        obs.emit(
            Stage.SUBMIT,
            Signal.UNKNOWN,
            reason=false_value if false_value is not None else "unknown",
        )
    with pytest.raises(TypeError):
        obs.emit(Stage.SUBMIT, Signal.UNKNOWN, sensitive=_SENSITIVE)
    obs.emit(Stage.SUBMIT, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
    parsed, drops = records(channel)
    assert len(parsed) == 1 and drops == 0 and parsed[0]["installed_oci"] is None


def test_bounded_drop_preserves_previous_and_serial_correlation():
    channel = Channel(_RELEASE, installed_oci=_OCI, capacity=2)
    scope = Scope(uuid4(), 3, occurrence=uuid4(), attempt=uuid4())
    obs = Observer(channel, scope, Route.MODELSCOPE_RANKED)
    assert bind_scope(obs, uuid4(), 3) is None
    assert bind_scope(obs, scope.operation, 4) is None
    rank = bind_scope(obs, scope.operation, 3, frame=2, rank=1, model=Model.QWEN_TURBO)
    rank.emit(Stage.HANDOFF, Signal.DURABLE_COMMIT_ACK)
    rank.emit(Stage.RECEIPT, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
    rank.emit(Stage.RECEIPT, Signal.KNOWN_DURABLE_RECEIPT)
    rows, drops = records(channel)
    assert [r["signal"] for r in rows] == ["durable_commit_ack", "unknown"]
    assert drops == 1 and all(r["installed_oci"] == _OCI for r in rows)
    first, second = rows
    assert first["session"] == second["session"] and (first["seq"], second["seq"]) == (
        1,
        2,
    )
    assert first["elapsed_ms_same_process"] <= second["elapsed_ms_same_process"]
    assert (
        first["occurrence"] == scope.occurrence.hex
        and first["attempt"] == scope.attempt.hex
    )
    rank.emit(Stage.RECEIPT, Signal.KNOWN_DURABLE_RECEIPT)
    rows, drops = records(channel)
    assert rows[0]["seq"] == 3 and drops == 0


def test_definitive_pre_wire_mode_never_claims_handler_entered():
    obs = Observer(
        Channel(_RELEASE),
        Scope(uuid4(), 1),
        Route.GIGACHAT_PERS,
        Model.GIGA_LITE,
        Mode.PRE_WIRE_DENIED,
    )
    obs.emit(Stage.OAUTH, Signal.HANDLER_ENTERED, method=Method.POST)
    obs.emit(Stage.OAUTH, Signal.DENIED, reason=Reason.AUTHORITY)
    rows, drops = records(obs.channel)
    assert drops == 0 and [r["signal"] for r in rows] == ["denied"]


@pytest.mark.asyncio
@pytest.mark.parametrize("model", _MODELS)
@pytest.mark.parametrize(
    "case", ["good", "oauth_invalid", "stale", "completion_invalid", "bad_ca", "denied"]
)
async def test_exact_pers_observation_vs_physical_requests(model, case):
    wire = []
    account = ProtectedAccount("gigachat", "synthetic-account", _SENSITIVE)
    obs = Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.GIGACHAT_PERS)
    expiry = datetime.now(UTC) + timedelta(seconds=30)

    def authority(a, route, phase):
        if case == "denied" or (case == "stale" and phase == "completion"):
            return None
        return Admission(
            "gigachat",
            a.identity,
            route.model,
            phase,
            "private",
            True,
            True,
            True,
            True,
            expiry.timestamp(),
        )

    async def actual(req):
        wire.append(req)
        if len(wire) == 1:
            json_payload = {
                "access_token": (
                    _SENSITIVE if case != "oauth_invalid" else {"malformed": _SENSITIVE}
                ),
                "expires_at": int(expiry.timestamp()),
            }
        else:
            assert json.loads(req.content)["model"] == model
            assert req.headers["authorization"] == "Bearer " + _SENSITIVE
            json_payload = {
                "choices": [
                    {
                        "message": {"content": _SENSITIVE},
                        "finish_reason": "stop" if case == "good" else "length",
                    }
                ],
            }
        return httpx.Response(
            200, stream=httpx.ByteStream(json.dumps(json_payload).encode())
        )

    options = dict(policy=ExperimentPolicy(authority), _obs=obs)
    if case != "bad_ca":
        options["transport_factory"] = lambda: httpx.MockTransport(actual)
    else:
        options["ca_path"] = "/dev/null"  # Non-regular; fail before any transport.
    if case == "good":
        assert await gigachat_pers(_SENSITIVE, model, account, **options) == _SENSITIVE
    else:
        with pytest.raises(CredentialRouteError):
            await gigachat_pers(_SENSITIVE, model, account, **options)
    rows, drops = records(obs.channel)
    handlers = [r for r in rows if r["signal"] == "handler_entered"]
    assert (
        len(wire)
        == len(handlers)
        == {
            "good": 2,
            "oauth_invalid": 1,
            "stale": 1,
            "completion_invalid": 2,
            "bad_ca": 0,
            "denied": 0,
        }[case]
    )
    assert not drops
    assert all(
        row["mode"] == "synthetic_fixture" and row["model"] == model for row in handlers
    )
    assert [row["stage"] for row in handlers] == ["oauth", "completion"][: len(wire)]
    if not wire:
        assert rows[-1]["signal"] == "denied"
    if case == "stale":
        assert rows[-1]["stage"] == "completion" and rows[-1]["signal"] == "denied"


@pytest.mark.asyncio
@pytest.mark.parametrize("with_observer", [False, True])
@pytest.mark.parametrize("failure", [False, True])
async def test_real_client_transport_lifecycle_unchanged(with_observer, failure):
    from app.core.services.generation.observation import observed_transport

    events = []
    obs = (
        Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.GIGACHAT_PERS)
        if with_observer
        else None
    )

    class EntryRequired(httpx.AsyncBaseTransport):
        async def __aenter__(self):
            events.append("enter")
            return self

        async def handle_async_request(self, request):
            assert events == ["enter"]
            events.append(request.method)
            return httpx.Response(200, stream=httpx.ByteStream(b"synthetic"))

        async def __aexit__(self, exc_type, exc_value, traceback):
            events.append((exc_type, exc_value, traceback is not None))
            await self.aclose()
            if failure:
                raise RuntimeError("close-error")
            return False

        async def aclose(self):
            events.append("close")

    inner = EntryRequired()
    body_error = ValueError("from-client-context")
    with pytest.raises(RuntimeError if failure else ValueError) as error:
        async with httpx.AsyncClient(
            transport=observed_transport(inner, obs, Stage.OAUTH, Method.GET)
        ) as client:
            response = await client.get("https://unused.invalid/")
            assert response.content == b"synthetic"
            raise body_error
    assert str(error.value) == ("close-error" if failure else "from-client-context")
    assert events == ["enter", "GET", (ValueError, body_error, True), "close"]
    if obs is not None:
        rows, _ = records(obs.channel)
        assert [r["signal"] for r in rows] == ["handler_entered", "headers_received"]


@pytest.mark.asyncio
async def test_hostile_metadata_never_invokes_comparison_or_changes_physical_call():
    from app.core.services.generation.observation import model_for, observed_transport

    evaluated, wires = [], []

    class HostileMeta(type):
        def __eq__(cls, other):
            evaluated.append("type-eq")
            raise RuntimeError("observer must never dispatch user equality")

    class Hostile(metaclass=HostileMeta):
        def __eq__(self, other):
            evaluated.append("instance-eq")
            raise RuntimeError("observer must never dispatch user equality")

        def __le__(self, other):
            evaluated.append("instance-lte")
            raise RuntimeError("observer must never dispatch user ordering")

    hostile = Hostile()
    scope = Scope(uuid4(), hostile)
    obs = Observer(Channel(_RELEASE), scope, Route.GIGACHAT_PERS)
    assert model_for(hostile) is None
    good = Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.GIGACHAT_PERS)
    assert bind_scope(good, good.scope.operation, hostile) is None
    good.emit(Stage.OAUTH, Signal.HEADERS_RECEIVED, method=Method.POST, status=hostile)
    assert records(good.channel)[0] == []

    async def handler(request):
        wires.append(request.method)
        return httpx.Response(200, stream=httpx.ByteStream(b"synthetic"))

    async with httpx.AsyncClient(
        transport=observed_transport(
            httpx.MockTransport(handler), obs, Stage.OAUTH, Method.POST
        )
    ) as client:
        response = await client.post("https://unused.invalid/")
    assert response.content == b"synthetic" and wires == ["POST"]
    assert records(obs.channel)[0] == [] and evaluated == []


@pytest.mark.asyncio
async def test_optional_encoding_exception_keeps_wire_and_records_loss(monkeypatch):
    from app.core.services.generation import observation

    obs = Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.GIGACHAT_PERS)
    calls = []

    async def handler(request):
        calls.append(request.method)
        return httpx.Response(200, stream=httpx.ByteStream(b"synthetic"))

    def fail(*args, **kwargs):
        raise ValueError("synthetic encoder failure")

    with monkeypatch.context() as scoped:
        scoped.setattr(observation.json, "dumps", fail)
        async with httpx.AsyncClient(
            transport=observation.observed_transport(
                httpx.MockTransport(handler), obs, Stage.OAUTH, Method.GET
            )
        ) as client:
            response = await client.get("https://unused.invalid/")
    assert response.content == b"synthetic" and calls == ["GET"]
    assert obs.channel.drain() == ((), 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("with_observer", [False, True])
@pytest.mark.parametrize(
    "entry",
    [
        "ranked_disabled",
        "legacy_policy_denied",
        "legacy_missing_store",
        "legacy_validate_once",
    ],
)
async def test_dispatch_short_circuit_observation_never_touches_timezone(
    with_observer, entry
):
    from datetime import tzinfo

    from app.core.services.generation.credential_routes.modelscope_ranked import (
        RankedModelScope,
    )
    from app.core.services.generation.credential_routes.modelscope_submit import (
        Dispatch,
        DurableSubmitStore,
        submit_once,
    )

    reads = []

    class Instrumented(tzinfo):
        def utcoffset(self, instant):
            reads.append("offset")
            if entry != "legacy_validate_once":
                raise RuntimeError("domain should have short-circuited")
            return None

    dispatch = Dispatch(
        uuid4(), 0, uuid4(), 1, datetime(2026, 12, 22, tzinfo=Instrumented()), "fixture"
    )
    obs = (
        Observer(
            Channel(_RELEASE),
            Scope(dispatch.operation, dispatch.epoch),
            Route.MODELSCOPE_RANKED,
        )
        if with_observer
        else None
    )
    account = ProtectedAccount("modelscope", "fixture-account", _SENSITIVE)
    model = Model.QWEN.value

    def trusted(a, route, phase):
        return Admission(
            "modelscope",
            a.identity,
            route.model,
            phase,
            "private",
            True,
            True,
            True,
            True,
            datetime.now(UTC).timestamp() + 30,
        )

    def never_transport():
        pytest.fail("no transport in prewire denial")

    policy = ExperimentPolicy(trusted)
    expected = (
        "durable_submit_unavailable"
        if entry == "legacy_missing_store"
        else "generation_not_authorized"
    )
    with pytest.raises(CredentialRouteError, match=expected):
        if entry == "ranked_disabled":
            adapter = RankedModelScope(
                DurableSubmitStore(None),
                account,
                policy,
                fixture_ack_contract=True,
                transport_factory=never_transport,
            )
            await adapter.generate("short-circuited", dispatch, _obs=obs)
        else:
            await submit_once(
                "short-circuited",
                model,
                account,
                dispatch,
                store=(
                    DurableSubmitStore(None)
                    if entry == "legacy_validate_once"
                    else None
                ),
                policy=None if entry == "legacy_policy_denied" else policy,
                transport_factory=never_transport,
                _obs=obs,
            )
    assert reads == (["offset"] if entry == "legacy_validate_once" else [])


@pytest.mark.asyncio
@pytest.mark.parametrize("with_observer", [False, True])
@pytest.mark.parametrize("boundary", ["factory", "wire"])
async def test_giga_keeps_native_exception_without_comparing_hostile_arguments(
    with_observer, boundary
):
    compared, wires = [], []

    class Hostile:
        def __eq__(self, value):
            compared.append("compared")
            raise RuntimeError("comparison changes domain failure")

    original = CredentialRouteError(Hostile())
    account = ProtectedAccount("gigachat", "fixture-account", _SENSITIVE)
    obs = (
        Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.GIGACHAT_PERS)
        if with_observer
        else None
    )

    def granted(a, model, phase):
        return Admission(
            "gigachat",
            a.identity,
            model.model,
            phase,
            "private",
            True,
            True,
            True,
            True,
            datetime.now(UTC).timestamp() + 30,
        )

    async def actual(request):
        wires.append(request.method)
        raise original

    def factory():
        if boundary == "factory":
            raise original
        return httpx.MockTransport(actual)

    try:
        await gigachat_pers(
            _SENSITIVE,
            "GigaChat-2",
            account,
            policy=ExperimentPolicy(granted),
            transport_factory=factory,
            _obs=obs,
        )
    except CredentialRouteError as received:
        assert received is original
    else:
        pytest.fail("the original domain error must propagate")
    assert compared == []
    assert wires == (["POST"] if boundary == "wire" else [])
    if obs:
        rows, _ = records(obs.channel)
        assert rows[-1]["signal"] == ("unknown" if wires else "denied")
        assert (
            not any(row["mode"] == "pre_wire_denied" for row in rows) if wires else True
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", [Stage.POLL, Stage.DOWNLOAD])
@pytest.mark.parametrize("failure", ["timeout", "cancel"])
async def test_known_task_timeout_and_cancellation_follow_actual_read_stage(
    stage, failure
):
    import asyncio

    from app.core.services.generation.credential_routes.modelscope_resume import (
        RecordedTask,
        resume_known_task,
    )

    wire = []
    account = ProtectedAccount("modelscope", "fixture-account", _SENSITIVE)
    model = Model.QWEN.value
    task_id, cdn = "known-task", "modelscope-studios.oss-cn-zhangjiakou.aliyuncs.com"
    record = RecordedTask(account.identity, model, task_id)
    obs = Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.MODELSCOPE_LEGACY)
    boundary = asyncio.Event()
    stalled = asyncio.Event()

    def granted(a, route, phase):
        return Admission(
            "modelscope",
            a.identity,
            route.model,
            phase,
            "private",
            True,
            True,
            True,
            True,
            datetime.now(UTC).timestamp() + 30,
        )

    class WaitBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            boundary.set()
            await stalled.wait()
            yield b"never emitted"

    async def handler(request):
        actual = (
            Stage.POLL
            if request.url.host == "api-inference.modelscope.ai"
            else Stage.DOWNLOAD
        )
        wire.append((request.method, actual))
        if actual is stage:
            if failure == "timeout":
                raise TimeoutError("synthetic transport deadline")
            return httpx.Response(200, stream=WaitBody())
        result = json.dumps(
            {
                "task_id": task_id,
                "task_status": "SUCCEED",
                "output_images": [f"https://{cdn}/signed-fixture"],
            }
        ).encode()
        return httpx.Response(200, stream=httpx.ByteStream(result))

    task = asyncio.create_task(
        resume_known_task(
            model,
            account,
            obs.scope.operation,
            policy=ExperimentPolicy(granted),
            load_record=lambda _: record,
            approved_hosts=frozenset({cdn}),
            transport_factory=lambda: httpx.MockTransport(handler),
            _obs=obs,
        )
    )
    if failure == "cancel":
        await asyncio.wait_for(boundary.wait(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        with pytest.raises(CredentialRouteError, match="upstream_transport_error"):
            await task
    expected_wire = [("GET", Stage.POLL)] + (
        [("GET", Stage.DOWNLOAD)] if stage is Stage.DOWNLOAD else []
    )
    assert wire == expected_wire
    rows, _ = records(obs.channel)
    assert [r["stage"] for r in rows if r["signal"] == "unknown"] == [stage]


@pytest.mark.asyncio
@pytest.mark.parametrize("with_observer", [False, True])
async def test_giga_oauth_entropy_failure_precedes_transport_construction(
    monkeypatch, with_observer
):
    from app.core.services.generation.credential_routes import expansion

    class EntropyUnavailableError(RuntimeError):
        pass

    original = EntropyUnavailableError("synthetic OAuth request ID entropy timeout")
    account = ProtectedAccount("gigachat", "fixture-account", _SENSITIVE)
    obs = (
        Observer(Channel(_RELEASE), Scope(uuid4(), 1), Route.GIGACHAT_PERS)
        if with_observer
        else None
    )
    factories, wire = [], []

    def granted(a, model, phase):
        return Admission(
            "gigachat",
            a.identity,
            model.model,
            phase,
            "private",
            True,
            True,
            True,
            True,
            datetime.now(UTC).timestamp() + 30,
        )

    def entropy_failure():
        raise original

    async def actual(request):
        wire.append(request.method)
        return httpx.Response(200, stream=httpx.ByteStream(b"{}"))

    def factory():
        factories.append("created")
        return httpx.MockTransport(actual)

    monkeypatch.setattr(expansion, "uuid4", entropy_failure)
    with pytest.raises(EntropyUnavailableError) as caught:
        await gigachat_pers(
            _SENSITIVE,
            "GigaChat-2",
            account,
            policy=ExperimentPolicy(granted),
            transport_factory=factory,
            _obs=obs,
        )
    assert caught.value is original and factories == [] and wire == []
    ifobs = records(obs.channel)[0] if obs is not None else []
    assert not any(row["signal"] == "handler_entered" for row in ifobs)


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["invalid_after_parse", "unknown_at_handler"])
async def test_custom_giga_transport_never_inherits_seed_real_mode(outcome):
    calls = []
    account = ProtectedAccount("gigachat", "fixture-account", _SENSITIVE)
    obs = Observer(
        Channel(_RELEASE),
        Scope(uuid4(), 1),
        Route.GIGACHAT_PERS,
        mode=Mode.RUNTIME_REAL,
    )

    def authority(a, model, phase):
        return Admission(
            "gigachat",
            a.identity,
            model.model,
            phase,
            "private",
            True,
            True,
            True,
            True,
            datetime.now(UTC).timestamp() + 30,
        )

    class UnclassifiedFixture(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            calls.append(request.method)
            if outcome == "unknown_at_handler":
                raise httpx.ReadError("synthetic transport failure", request=request)
            payload = json.dumps({"access_token": {"invalid": _SENSITIVE}}).encode()
            return httpx.Response(200, stream=httpx.ByteStream(payload))

    with pytest.raises(CredentialRouteError):
        await gigachat_pers(
            _SENSITIVE,
            "GigaChat-2",
            account,
            policy=ExperimentPolicy(authority),
            transport_factory=UnclassifiedFixture,
            _obs=obs,
        )
    rows, _ = records(obs.channel)
    assert calls == ["POST"]
    assert rows and all(row["mode"] is None for row in rows)
    signs = [row["signal"] for row in rows]
    if outcome == "invalid_after_parse":
        assert signs == [
            "handler_entered",
            "headers_received",
            "body_complete",
            "parsed",
            "definitive_reject",
        ]
    else:
        assert signs == ["handler_entered", "transport_interrupted", "unknown"]


@pytest.mark.asyncio
@pytest.mark.parametrize("with_observer", [False, True])
@pytest.mark.parametrize("outcome", ["failed", "winner", "partial", "invalid"])
async def test_ranked_read_modes_are_derived_from_exact_transport_for_each_stage(
    with_observer, outcome, monkeypatch
):
    from io import BytesIO

    from PIL import Image

    from app.core.services.generation.credential_routes.modelscope_ranked import (
        CDN,
        RankedModelScope,
    )
    from app.core.services.generation.credential_routes.modelscope_submit import (
        Dispatch,
    )

    calls, factories = [], []
    task, model = "approved_fixture_task", Model.QWEN.value
    account = ProtectedAccount("modelscope", "fixture-account", _SENSITIVE)
    d = Dispatch(
        uuid4(), 0, uuid4(), 1, datetime.now(UTC) + timedelta(seconds=20), "test"
    )
    obs = (
        Observer(
            Channel(_RELEASE),
            Scope(d.operation, d.epoch, frame=0, rank=0),
            Route.MODELSCOPE_RANKED,
            Model.QWEN,
            Mode.RUNTIME_REAL,
        )
        if with_observer
        else None
    )

    def full(data, media, *, partial=False):
        headers = {"content-type": media, "content-length": str(len(data))}
        if partial:
            headers["content-range"] = "bytes 0-7/16"
        return httpx.Response(
            206 if partial else 200, headers=headers, stream=httpx.ByteStream(data)
        )

    async def fake_wire(request):
        calls.append((request.method, request.url.host))
        if request.url.host == "api-inference.modelscope.ai":
            result = {
                "task_status": "FAILED" if outcome == "failed" else "SUCCEED",
                "task_id": task,
                "model": model,
            }
            if outcome == "failed":
                result["terminal_code"] = "fixture_job_failed_no_artifact"
            else:
                result["output_images"] = [f"https://{CDN}/fixture-image"]
            return full(json.dumps(result).encode(), "application/json")
        assert "authorization" not in request.headers
        if outcome in ("partial", "invalid"):
            return full(b"bad_file", "image/png", partial=outcome == "partial")
        png = BytesIO()
        with Image.new("RGB", (4, 5), (1, 2, 3)) as source:
            source.save(png, "PNG")
        return full(png.getvalue(), "image/png")

    def factory():
        factories.append(1)
        return httpx.MockTransport(fake_wire)

    async def already_admitted(*args):
        return True

    runtime = RankedModelScope(
        None,
        account,
        None,
        enabled=True,
        fixture_ack_contract=True,
        fixture_terminal_contract=True,
        transport_factory=factory,
    )
    monkeypatch.setattr(runtime, "_phase", already_admitted)
    result = await runtime._read(d, "fixture", 0, 0, task, _obs=obs)
    expected = {
        "failed": "failed",
        "winner": "winner",
        "partial": "uncertain",
        "invalid": "invalid",
    }
    assert result[0] == expected[outcome] and result[3] == (
        "poll" if outcome == "failed" else "download"
    )
    assert len(factories) == len(calls) == (1 if outcome == "failed" else 2)
    if obs:
        rows, drops = records(obs.channel)
        assert not drops
        assert rows and all(row["mode"] == "synthetic_fixture" for row in rows)
        assert [(row["stage"], row["signal"]) for row in rows[:4]] == [
            ("poll", "handler_entered"),
            ("poll", "headers_received"),
            ("poll", "body_complete"),
            ("poll", "parsed"),
        ]
        terminal = [(row["stage"], row["signal"]) for row in rows[4:]]
        assert ("format", "proof_checked") in terminal if outcome == "winner" else True
        assert (
            ("format", "definitive_reject") in terminal
            if outcome == "invalid"
            else True
        )
        assert (
            ("download", "body_complete") not in terminal
            if outcome == "partial"
            else True
        )
