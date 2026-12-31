"""Pure checks for the advisory capsule candidate."""

import socket
import ssl
import unittest
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest
from asyncpg.pgproto import pgproto

from app.publication_queue import vk_diagnostics as diag
from app.publication_queue.vk_diagnostics import (
    MAX_CAPSULE,
    Collector,
    Failure,
    Mark,
    Op,
    capsule,
    collect,
    failed,
    headers,
    mark,
    operation,
)


class VKDiagnosticCapsuleTest(unittest.TestCase):
    def setUp(self):
        self.target = "synthetic-private-target-label"
        self.due = datetime(2026, 12, 23, tzinfo=UTC)
        self.collector = Collector(self.target, self.due, UUID(int=1))
        self.lease = SimpleNamespace(
            target=self.target,
            due=self.due,
            attempt=SimpleNamespace(key=UUID(int=2)),
            owner=UUID(int=3),
            epoch=4,
        )

    def test_scopes_and_correlations(self):
        with operation(self.lease, Op.GRANT, 1):
            mark(Mark.CLIENT)
        self.assertIsNone(capsule(self.collector))
        with collect(self.collector):
            self.lease.due += timedelta(seconds=1)
            with operation(self.lease, Op.GRANT, 1):
                mark(Mark.CLIENT)
            self.lease.due = self.due
            for op in (Op.GRANT, Op.UPLOAD):
                with operation(self.lease, op, 1, 2):
                    mark(Mark.CLIENT)
            with operation(self.lease, Op.VERIFY):
                mark(Mark.MATCH)
        grant, upload, read = self.collector.records
        self.assertEqual(grant.association.seq, upload.association.seq)
        self.assertNotEqual(grant.association.op, upload.association.op)
        self.assertEqual(upload.association.attempt, self.lease.attempt.key)
        self.assertEqual(upload.association.owner, self.lease.owner)
        self.assertEqual(upload.association.epoch, self.lease.epoch)
        self.assertGreater(read.verification, 0)
        self.assertEqual(read.marks, Mark.MATCH)

    def test_bounds_and_no_raw_fields(self):
        with collect(self.collector):
            for ordinal in range(1, 5):
                for seq in range(1, 4):
                    for op in (Op.GRANT, Op.UPLOAD):
                        with operation(self.lease, op, ordinal, seq):
                            headers(502)
                with operation(self.lease, Op.SAVE, ordinal):
                    mark(Mark.OK)
            for op in (Op.WALL, Op.VERIFY, Op.VERIFY):
                with operation(self.lease, op):
                    mark(Mark.CLIENT)
        packet = capsule(self.collector)
        self.assertEqual(len(self.collector.records), 30)
        self.assertEqual(len(packet), MAX_CAPSULE)
        self.assertLessEqual(len(packet), 8192)
        self.assertNotIn(self.target.encode(), packet)

    def test_cause_type_preserves_exception_and_excludes_poison(self):
        poison = "https://synthetic.invalid/secret?photo=private"
        exc = RuntimeError(poison)
        exc.__cause__ = socket.gaierror(poison)
        with collect(self.collector):
            with self.assertRaises(RuntimeError) as raised:
                with operation(self.lease, Op.UPLOAD, 1):
                    mark(Mark.INNER)
                    failed(exc)
                    raise exc
        (record,) = self.collector.records
        self.assertIs(raised.exception, exc)
        self.assertEqual(record.status, 0)
        self.assertEqual(record.failure, Failure.DNS)
        self.assertNotIn(poison.encode(), capsule(self.collector))


@pytest.fixture
def diagnostic_scope():
    harness = VKDiagnosticCapsuleTest()
    harness.setUp()
    with collect(harness.collector):
        yield harness.lease, harness.collector


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["write", "read"])
@pytest.mark.parametrize("stop", ["gate", "factory", "timeout", "success"])
async def test_real_gate_leaf_chronology(diagnostic_scope, route, stop):
    from app.publication_queue import runtime, runtime_vk

    lease, collector = diagnostic_scope
    reached = []

    async def preflight():
        runtime.require(stop != "gate")

    async def leaf(request):
        reached.append(request.method)
        assert evidence.marks & Mark.INNER
        assert evidence.status == 0
        if stop == "timeout":
            raise httpx.ReadTimeout("synthetic private timeout")
        return httpx.Response(
            200,
            json={
                "response": (
                    [{"owner_id": -42, "id": 43, "text": "synthetic"}]
                    if route == "read"
                    else {}
                )
            },
        )

    def factory():
        runtime.require(stop != "factory")
        return httpx.MockTransport(leaf)

    def gated():
        return runtime._GatedTransport(preflight, factory)

    bound = runtime_vk.BoundVKTransport(
        42, "photo-fixture", "wall-fixture", gated, lambda: True
    )
    reader = runtime_vk.WallRead(42, "read-fixture", gated, lambda: 0)

    async def run():
        if route == "read":
            await reader.probe(43)
        else:
            await bound.handle_async_request(
                httpx.Request(
                    "POST",
                    runtime_vk._endpoint(runtime_vk._WALL_HOST, "wall.post"),
                    data={
                        "access_token": "wall-fixture",
                        "v": runtime_vk._VERSION,
                        "owner_id": "-42",
                        "from_group": "1",
                    },
                )
            )

    op = Op.VERIFY if route == "read" else Op.WALL
    with operation(lease, op, known_post=43 if route == "read" else 0) as evidence:
        if stop == "success":
            await run()
        else:
            with pytest.raises(
                (runtime.RuntimeDeniedError, runtime_vk.VKRoleError, httpx.ReadTimeout)
            ):
                await run()
    await bound.aclose()
    (record,) = diag.decode_capsule(capsule(collector)).records
    assert len(reached) == (stop in {"success", "timeout"})
    assert bool(record.marks & Mark.INNER) == bool(reached)
    assert record.status == (200 if stop == "success" else 0)
    assert record.guard is (
        diag.Guard.SCOPE_DENIED if stop == "gate" else diag.Guard.NONE
    )
    if stop == "timeout":
        assert record.failure is Failure.READ_TIMEOUT


@pytest.mark.asyncio
async def test_bound_upload_guards_and_grant_arming(diagnostic_scope):
    from app.publication_queue import runtime_vk

    lease, collector = diagnostic_scope
    current = False
    url = "https://pu.vk.com/synthetic-upload"
    calls = []

    async def leaf(request):
        calls.append(request)
        return httpx.Response(200, json={"response": {"upload_url": url}})

    bound = runtime_vk.BoundVKTransport(
        42,
        "photo-fixture",
        "wall-fixture",
        lambda: httpx.MockTransport(leaf),
        lambda: current,
    )
    for seq, guard in enumerate(
        (
            diag.Guard.STALE_CURRENT,
            diag.Guard.UPLOAD_CAPABILITY,
            diag.Guard.NON_MULTIPART,
        ),
        1,
    ):
        if seq == 3:
            with operation(lease, Op.GRANT, 1):
                await bound.handle_async_request(
                    httpx.Request(
                        "POST",
                        runtime_vk._endpoint(
                            runtime_vk._PHOTO_HOST, "photos.getWallUploadServer"
                        ),
                        data={
                            "access_token": "photo-fixture",
                            "v": runtime_vk._VERSION,
                            "group_id": "42",
                        },
                    )
                )
        with operation(lease, Op.UPLOAD, 1, seq) as evidence:
            with pytest.raises(runtime_vk.VKRoleError):
                await bound.handle_async_request(httpx.Request("POST", url))
            assert evidence.guard is guard
            assert not evidence.marks & (Mark.INNER | Mark.DELEGATE)
            assert evidence.status == 0
        current = True
    assert len(calls) == 1
    records = diag.decode_capsule(capsule(collector)).records
    grant = records[2]
    assert grant.marks & Mark.GRANT_ARMED
    assert not grant.marks & (Mark.OK | Mark.INNER)
    assert grant.status == 0
    await bound.aclose()


@pytest.mark.parametrize(
    ("kind", "category"),
    [
        (httpx.ConnectTimeout, Failure.CONNECT_TIMEOUT),
        (httpx.ReadTimeout, Failure.READ_TIMEOUT),
        (httpx.WriteTimeout, Failure.WRITE_TIMEOUT),
        (httpx.PoolTimeout, Failure.POOL_TIMEOUT),
    ],
)
def test_typed_timeout_with_bounded_causes(diagnostic_scope, kind, category):
    lease, collector = diagnostic_scope
    root = RuntimeError()
    root.__cause__ = kind("synthetic private error")
    with operation(lease, Op.UPLOAD, 1, 1):
        failed(root)
    root.__cause__ = root
    with operation(lease, Op.UPLOAD, 1, 2):
        failed(root)
    for _ in range(4):
        wrapper = RuntimeError()
        wrapper.__cause__ = root
        root = wrapper
    with operation(lease, Op.UPLOAD, 1, 3):
        failed(root)
    assert [r.failure for r in diag.decode_capsule(capsule(collector)).records] == [
        category,
        Failure.OTHER,
        Failure.OTHER,
    ]


@pytest.mark.parametrize(
    ("cause", "expected"),
    [
        (socket.gaierror, Failure.DNS),
        (ssl.SSLError, Failure.TLS),
        (OSError, Failure.CONNECT),
        (None, Failure.CONNECT),
    ],
)
def test_connect_error_uses_only_typed_causes(diagnostic_scope, cause, expected):
    lease, collector = diagnostic_scope
    poison = "synthetic-private-exception-detail"
    exc = httpx.ConnectError(poison)
    if cause is not None:
        exc.__cause__ = RuntimeError(poison)
        exc.__cause__.__cause__ = cause(poison)
    with operation(lease, Op.WALL):
        failed(exc)
    raw = capsule(collector)
    assert poison.encode() not in raw
    assert diag.decode_capsule(raw).records[0].failure is expected


@pytest.mark.asyncio
@pytest.mark.parametrize("matches", [False, True])
async def test_driver_uuid_known_post_worker_correlation(
    diagnostic_scope, monkeypatch, matches
):
    from app.publication_queue import vk_worker
    from app.publication_queue.domain import Material
    from app.publication_queue.vk_contract import (
        Attempt,
        KnownPost,
        Observation,
        PhotoRef,
    )

    lease, collector = diagnostic_scope
    owner = lease.owner
    lease.owner = pgproto.UUID(str(owner))
    frames = tuple(b"\xff\xd8\xff" + bytes([i]) * 12 for i in range(1, 5))
    lease.attempt = Attempt(lease.attempt.key, 71, Material(frames, "caption"))
    refs = tuple(PhotoRef(-71, i) for i in range(1, 5))
    known = KnownPost(lease.attempt, 43, refs)
    snapshot = lease, known
    calls = []

    async def lookup(due, confirm=None):
        assert due == lease.due
        assert confirm is None or confirm is snapshot
        calls.append(confirm)
        return snapshot

    async def read(group, post, invocation):
        assert (group, post) == (-71, 43)
        return Observation(
            group, post, 100, True, refs, "caption" if matches else "", invocation
        )

    monkeypatch.setattr(vk_worker, "time", lambda: 100)
    worker = vk_worker.VKWorker(SimpleNamespace(known=lookup), None, None, read)
    assert await worker.verify_known(lease.due, lease.target) == (
        "confirmed" if matches else "accepted_unverified"
    )
    assert calls == ([None, snapshot] if matches else [None])
    packet = diag.decode_capsule(capsule(collector))
    (record,) = packet.records
    assert (
        record.association.attempt,
        record.association.owner,
        record.association.epoch,
        record.known_post,
        record.verification,
    ) == (UUID(int=2), UUID(int=3), 4, 43, 1)
    assert type(record.association.owner) is UUID and type(lease.owner) is pgproto.UUID
    assert bool(record.marks & Mark.MATCH) is matches
    assert bool(record.marks & Mark.CONFIRMED) is matches
    stock = diag.StockScope(
        collector.occurrence, lease.due, UUID(int=2), owner, 4, "wall", 0, 1, 43
    )
    assert diag.correlate(packet, stock) == (record,)


def test_diagnostic_owner_rejects_spoofs(diagnostic_scope):
    lease, collector = diagnostic_scope

    class Spoof:
        bytes = lease.owner.bytes

        def __str__(self):
            pytest.fail("diagnostics must not stringify arbitrary owners")

    for owner in (str(lease.owner), Spoof()):
        lease.owner = owner
        with operation(lease, Op.WALL) as evidence:
            assert evidence is None
    assert capsule(collector) is None


@pytest.mark.parametrize(
    ("code", "expected"), [(5, diag.VKCode.AUTH), (987654321, diag.VKCode.OTHER)]
)
def test_vk_rejection_exports_only_allowlisted_code(diagnostic_scope, code, expected):
    from app.core.services.posters.poster import _payload

    lease, collector = diagnostic_scope
    poison = "synthetic-private-VK-error-message"
    with operation(lease, Op.WALL):
        reply = _payload(
            httpx.Response(
                200,
                json={
                    "error": {
                        "error_code": code,
                        "error_msg": poison,
                    }
                },
            ),
            strict=True,
            wall=True,
        )
    assert reply.code == code
    raw = capsule(collector)
    assert poison.encode() not in raw
    assert code == 5 or code.to_bytes(4, "big") not in raw
    assert diag.decode_capsule(raw).records[0].vk_code is expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            {"error_code": 15, "error_msg": "synthetic-private-VK-error"},
            diag.VKCode.ACCESS,
        ),
        ({"error_code": 987654321}, diag.VKCode.OTHER),
        ({"error_code": "15"}, diag.VKCode.NONE),
        ({"error_code": 15, "unexpected": True}, diag.VKCode.NONE),
    ],
)
async def test_read_error_envelope_is_advisory(diagnostic_scope, error, expected):
    from app.publication_queue import runtime_vk

    lease, collector = diagnostic_scope

    async def leaf(request):
        return httpx.Response(200, json={"error": error})

    reader = runtime_vk.WallRead(
        42, "read-fixture", lambda: httpx.MockTransport(leaf), lambda: 0
    )
    with operation(lease, Op.VERIFY, known_post=43):
        with pytest.raises(
            runtime_vk.VKRoleError, match="independent_wall_read_unverified"
        ):
            await reader.probe(43)
    raw = capsule(collector)
    assert b"synthetic-private-VK-error" not in raw
    (record,) = diag.decode_capsule(raw).records
    assert record.vk_code is expected
    assert not record.marks & (Mark.INNER | Mark.QUALIFIED)
    assert record.status == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("read_fails", "close_fails"),
    [(False, False), (False, True), (True, False), (True, True)],
)
async def test_httpx_stream_and_leaf_close(diagnostic_scope, read_fails, close_fails):
    from app.publication_queue import runtime_vk

    lease, collector = diagnostic_scope
    events = []
    read_error = httpx.ReadError("synthetic read detail")
    close_error = httpx.WriteError("synthetic close detail")

    class Stream(httpx.AsyncByteStream):
        def __aiter__(self):
            events.append("iterate")
            return self

        async def __anext__(self):
            if events[-1] == "iterate":
                events.append("chunk")
                return b"{}"
            events.append("read_end")
            if read_fails:
                raise read_error
            raise StopAsyncIteration

        async def aclose(self):
            events.append("leaf_close")
            if close_fails:
                raise close_error

    stream = Stream()
    response = httpx.Response(200, stream=stream)
    with operation(lease, Op.WALL):
        mark(Mark.DELEGATE)
        if read_fails or close_fails:
            with pytest.raises(httpx.NetworkError) as raised:
                await runtime_vk._bounded_response(response)
            assert raised.value is (close_error if close_fails else read_error)
        else:
            assert (await runtime_vk._bounded_response(response)).content == b"{}"
    assert events == ["iterate", "chunk", "read_end", "leaf_close"]
    assert response.stream is stream and response.is_closed
    (record,) = diag.decode_capsule(capsule(collector)).records
    assert bool(record.marks & Mark.STREAM_FAILED) is read_fails
    assert bool(record.marks & Mark.CLOSE_FAILED) is close_fails
    assert bool(record.marks & Mark.CLOSE_OK) is not close_fails
    assert bool(record.marks & Mark.BODY_OK) is not (read_fails or close_fails)
    assert record.failure is (
        Failure.READ if read_fails else Failure.WRITE if close_fails else Failure.NONE
    )


@pytest.mark.asyncio
async def test_cached_httpx_response_has_no_new_leaf_close(diagnostic_scope):
    from app.publication_queue import runtime_vk

    lease, collector = diagnostic_scope
    response = httpx.Response(200, content=b"{}")
    stream = response.stream
    assert response.is_closed
    with operation(lease, Op.WALL):
        mark(Mark.DELEGATE)
        assert (await runtime_vk._bounded_response(response)).content == b"{}"
    assert response.stream is stream
    (record,) = diag.decode_capsule(capsule(collector)).records
    assert record.marks & Mark.BODY_OK
    assert not record.marks & (Mark.CLOSE_OK | Mark.CLOSE_FAILED | Mark.STREAM_FAILED)


@pytest.mark.asyncio
@pytest.mark.parametrize("close_fails", [False, True])
async def test_size_refusal_and_close_precedence(
    diagnostic_scope, monkeypatch, close_fails
):
    from app.publication_queue import runtime_vk

    lease, collector = diagnostic_scope

    class Stream(httpx.AsyncByteStream):
        def __aiter__(self):
            self.iterator = self.chunks()
            return self.iterator

        async def chunks(self):
            yield b"oversized"

        async def aclose(self):
            if close_fails:
                raise httpx.ReadError("synthetic-close-failure")

    class Response(httpx.Response):
        def aiter_raw(self):
            self.raw_iterator = super().aiter_raw()
            return self.raw_iterator

    stream = Stream()
    response = Response(200, stream=stream)

    async def leaf(request):
        return response

    monkeypatch.setattr(runtime_vk, "_MAX_RESPONSE", 2)
    url = "https://pu.vk.com/synthetic-upload"
    bound = runtime_vk.BoundVKTransport(
        42,
        "photo-fixture",
        "wall-fixture",
        lambda: httpx.MockTransport(leaf),
        lambda: True,
    )
    bound._upload = httpx.URL(url)
    with operation(lease, Op.UPLOAD, 1):
        with pytest.raises(httpx.ReadError if close_fails else runtime_vk.VKRoleError):
            await bound.handle_async_request(
                httpx.Request(
                    "POST",
                    url,
                    files={"photo": b"fixture"},
                )
            )
    await response.raw_iterator.aclose()
    await stream.iterator.aclose()
    await bound.aclose()
    (record,) = diag.decode_capsule(capsule(collector)).records
    assert record.marks & Mark.SIZE_DENIED
    assert not record.marks & Mark.STREAM_FAILED
    assert record.marks & (Mark.CLOSE_FAILED if close_fails else Mark.CLOSE_OK)
    assert record.failure is (Failure.READ if close_fails else Failure.NONE)


@pytest.mark.asyncio
async def test_poster_acceptance_does_not_arm_api_host_grant(diagnostic_scope):
    from app.core.services.posters.poster import Platform, VKAdapter
    from app.publication_queue import runtime, runtime_vk

    lease, collector = diagnostic_scope
    base = f"https://{runtime_vk._PHOTO_HOST}/method/{{method}}"
    calls = []

    async def preflight():
        pass

    async def leaf(request):
        calls.append(request)
        return httpx.Response(
            200,
            json={
                "response": {"upload_url": base.format(method="synthetic-upload")},
            },
        )

    def gated():
        return runtime._GatedTransport(preflight, lambda: httpx.MockTransport(leaf))

    bound = runtime_vk.BoundVKTransport(
        42, "photo-fixture", "wall-fixture", gated, lambda: True
    )
    poster = VKAdapter(Platform("vk", "42", "wall-fixture", "photo-fixture", True))
    async with httpx.AsyncClient(transport=bound, trust_env=False) as client:
        with pytest.raises(runtime_vk.VKRoleError):
            await poster._temp_once(
                client,
                base,
                {
                    "access_token": "photo-fixture",
                    "v": runtime_vk._VERSION,
                    "group_id": "42",
                },
                b"\xff\xd8\xff" + b"fixture",
                1,
                strict=True,
                diagnostic_scope=lambda op: operation(lease, op, 1),
            )
    grant, upload = diag.decode_capsule(capsule(collector)).records
    assert len(calls) == 1
    assert grant.marks & Mark.OK and grant.status == 200
    assert not grant.marks & Mark.GRANT_ARMED
    assert upload.guard is diag.Guard.UPLOAD_CAPABILITY
    assert not upload.marks & Mark.INNER
    assert upload.status == 0
