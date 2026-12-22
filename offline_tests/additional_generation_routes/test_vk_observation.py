"""Actual guarded VK delegates; synthetic transport never reaches network."""

import json
from threading import get_ident
from uuid import uuid4

import httpx
import pytest

from app.core.services.generation.cloudflare_observation import capture
from app.core.services.generation.observation import (
    Channel,
    Observer,
    PhysicalSource,
    Route,
    Scope,
)
from app.publication_queue.photo_grant_candidate import Scope as PhotoScope
from app.publication_queue.runtime import _GatedTransport
from app.publication_queue.runtime_vk import (
    BoundVKTransport,
    VKPhotoVerifier,
    VKRoleError,
    WallRead,
)
from app.publication_queue.vk_observation import scoped
from f6_tests.test_vk_adapter import ATTEMPT, REFS, SECRET, Recorder

PHOTO = "photos"
WALL = "community"


def observer(capacity=256):
    return scoped(
        Observer(Channel("a" * 40, capacity=capacity), Scope(uuid4(), 1), Route.QUEUE)
    )


def receipt(obs):
    raw, drops = obs.channel.drain()
    assert all(SECRET not in row and "https://" not in row for row in raw)
    return [json.loads(row) for row in raw], drops


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["match", "wrong", "unknown", "grant-denied"])
async def test_probe_events_cross_from_thread_only_after_return(case):
    obs = observer()
    physical = []
    loop_thread = get_ident()

    def wire(request):
        physical.append((request.method, request.url.path))
        assert get_ident() != loop_thread
        assert request.method == "POST"
        if request.url.path.endswith("users.get"):
            if case == "unknown":
                raise httpx.ReadTimeout(SECRET)
            return httpx.Response(
                200, json={"response": [{"id": 99 if case == "wrong" else 42}]}
            )
        if case == "grant-denied":
            return httpx.Response(200, json={"error": {"error_code": 5}})
        return httpx.Response(
            200, json={"response": {"upload_url": "https://upload.vk.com/image"}}
        )

    probe = VKPhotoVerifier(
        lambda: httpx.MockTransport(wire), _observation=obs, _fixture=True
    )
    scope = PhotoScope("42", 7, str(uuid4()), "photo")
    if case == "match":
        assert await probe(scope, SECRET) is scope
    else:
        with pytest.raises(Exception) as failed:
            await probe(scope, SECRET)
        assert SECRET not in str(failed.value)
    events, drops = receipt(obs)
    assert not drops
    mapping = [("vk_user", "POST")] + (
        [("vk_capability", "POST")] if case in {"match", "grant-denied"} else []
    )
    assert [
        (r["stage"], r["method"]) for r in events if r["signal"] == "handler_entered"
    ] == mapping
    assert len(physical) == len(mapping)
    assert (
        sum(r["signal"] == "proof_checked" for r in events)
        == {"match": 2, "wrong": 0, "unknown": 0, "grant-denied": 1}[case]
    )
    assert all(r["mode"] != "runtime_real" for r in events)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["ok", "temp-unknown", "save-fenced"])
async def test_gallery_selected_delegate_counts_and_scope(fault):
    async def run(capacity, enabled):
        obs = observer(capacity)
        record = Recorder()
        calls = []
        gate = [True]

        async def physical(request):
            calls.append(request.url.path)
            result = record.serve(request)
            if fault == "save-fenced" and request.url.host == "upload.vk.com":
                gate[0] = False
            return result

        async def admitted():
            return None

        transport = BoundVKTransport(
            7,
            PHOTO,
            WALL,
            lambda: _GatedTransport(
                admitted,
                lambda: httpx.MockTransport(physical),
                _vk=enabled,
                _source=PhysicalSource.FIXTURE,
            ),
            lambda: gate[0],
        )
        record.transport = transport
        if fault == "temp-unknown":
            record.faults["upload"] = httpx.ReadTimeout(SECRET)
        adapter = record.new_queue()
        try:
            with capture(
                scoped(obs, attempt=ATTEMPT.key, ordinal=1) if enabled else None
            ):
                item = await adapter.save(1)
        finally:
            await transport.aclose()
        return item, calls, *receipt(obs)

    absent, normal, full = await run(16, False), await run(16, True), await run(1, True)
    assert type(normal[0]) is type(absent[0])  # noqa: E721
    assert (
        (normal[0].stage, normal[0].outcome, normal[0].wire)
        == (absent[0].stage, absent[0].outcome, absent[0].wire)
        == (full[0].stage, full[0].outcome, full[0].wire)
    )
    assert absent[1] == full[1] == normal[1]
    assert absent[2] == [] and full[3] > 0
    expected = ["vk_grant", "vk_temp"] + (["vk_save"] if fault == "ok" else [])
    wire = [r for r in normal[2] if r["signal"] == "handler_entered"]
    assert [r["stage"] for r in wire] == expected
    assert {(r["frame"], r["attempt"], r["method"], r["mode"]) for r in wire} == {
        (0, ATTEMPT.key.hex, "POST", "synthetic_fixture")
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["matched", "mismatch", "stale"])
async def test_wall_read_is_post_only_after_exact_role_and_scope(case):
    obs = observer()
    calls = []

    async def wire(request):
        calls.append(request.method)
        assert request.url.path == "/method/wall.getById"
        return httpx.Response(
            200,
            json={
                "response": [
                    {
                        "owner_id": -7,
                        "id": 9 if case == "mismatch" else 91,
                        "text": "caption",
                        "attachments": [
                            {
                                "type": "photo",
                                "photo": {"owner_id": p.owner, "id": p.photo},
                            }
                            for p in REFS
                        ],
                    }
                ]
            },
        )

    reader = WallRead(
        7,
        SECRET,
        lambda: httpx.MockTransport(wire),
        lambda: 10,
        current=lambda: case != "stale",
        _direct_source=PhysicalSource.FIXTURE,
    )
    with capture(obs):
        if case == "matched":
            proof = await reader(-7, 91)
            assert proof.refs == REFS
        else:
            with pytest.raises(VKRoleError):
                await reader(-7, 91)
    data, dropped = receipt(obs)
    assert not dropped
    assert calls == ([] if case == "stale" else ["POST"])
    assert [e["method"] for e in data if e["signal"] == "handler_entered"] == calls
    assert any(e["signal"] == "parsed" for e in data) is (case == "matched")


def _fault_reply(case):
    if case == "body-interrupt":
        raise httpx.ReadError(SECRET)
    if case == "transport-timeout":
        raise httpx.ReadTimeout(SECRET)
    if case == "non200":
        return httpx.Response(502, json={"error": {"error_code": 5}})
    if case == "invalid-json":
        return httpx.Response(200, content=b"not JSON")
    bodies = {
        "valid5": {"error": {"error_code": 5}},
        "valid5-msg": {"error": {"error_code": 5, "error_msg": SECRET}},
        "bool": {"error": {"error_code": True}},
        "string": {"error": {"error_code": "5"}},
        "null": {"error": {"error_code": None}},
        "unknown": {"error": {"error_code": 99}},
        "empty": {"error": {}},
        "extra": {"error": {"error_code": 5, "other": SECRET}},
        "overlong": {"error": {"error_code": 5, "error_msg": SECRET * 100}},
        "conflict": {"error": {"error_code": 5}, "response": {}},
    }
    return httpx.Response(200, json=bodies[case])


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["vk_user", "vk_capability"])
@pytest.mark.parametrize(
    "case",
    [
        "valid5",
        "valid5-msg",
        "bool",
        "string",
        "null",
        "unknown",
        "empty",
        "extra",
        "overlong",
        "conflict",
        "non200",
        "invalid-json",
        "body-interrupt",
        "transport-timeout",
    ],
)
async def test_probe_terminal_denial_is_envelope_qualified(stage, case):
    from app.core.services.posters.vk_auth import VKAuthError

    scope = PhotoScope("42", 7, str(uuid4()), "photo")

    async def once(obs):
        calls = []

        def physical(req):
            step = "vk_user" if req.url.path.endswith("users.get") else "vk_capability"
            calls.append(step)
            if step == stage:
                return _fault_reply(case)
            return httpx.Response(200, json={"response": [{"id": 42}]})

        verifier = VKPhotoVerifier(
            lambda: httpx.MockTransport(physical), _observation=obs, _fixture=True
        )
        with pytest.raises(VKAuthError) as original:
            await verifier(scope, SECRET)
        return calls, str(original.value)

    obs = observer()
    assert await once(None) == await once(obs)
    data, dropped = receipt(obs)
    assert not dropped
    assert [r["stage"] for r in data if r["signal"] == "handler_entered"] == (
        ["vk_user"] if stage == "vk_user" else ["vk_user", "vk_capability"]
    )
    terminal = [
        (r["stage"], r["signal"])
        for r in data
        if r["signal"]
        in {
            "unknown",
            "definitive_reject",
            "denied",
            "proof_checked",
        }
    ]
    fail = "definitive_reject" if case.startswith("valid5") else "unknown"
    assert terminal == (
        [("vk_user", "proof_checked")] if stage == "vk_capability" else []
    ) + [(stage, fail)]


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["wrong-user", "bad-url"])
async def test_identity_and_capability_mismatch_each_only_one_denial(fault):
    from app.core.services.posters.vk_auth import VKAuthError

    obs = observer()
    calls = []

    def physical(req):
        calls.append(req.url.path)
        if req.url.path.endswith("users.get"):
            return httpx.Response(
                200, json={"response": [{"id": 99 if fault == "wrong-user" else 42}]}
            )
        return httpx.Response(
            200, json={"response": {"upload_url": "https://synthetic.invalid/invalid"}}
        )

    probe = VKPhotoVerifier(
        lambda: httpx.MockTransport(physical), _observation=obs, _fixture=True
    )
    with pytest.raises(VKAuthError):
        await probe(PhotoScope("42", 7, str(uuid4()), "photo"), SECRET)
    rows, _ = receipt(obs)
    assert not any(r["signal"] == "unknown" for r in rows)
    stage = "vk_user" if fault == "wrong-user" else "vk_capability"
    assert [(r["stage"], r["reason"]) for r in rows if r["signal"] == "denied"] == [
        (stage, "authority")
    ]
    assert len(calls) == (1 if fault == "wrong-user" else 2)


@pytest.mark.asyncio
async def test_cancelled_photo_thread_cannot_late_publish_receipt():
    import asyncio
    import threading

    loop = asyncio.get_running_loop()
    started, exited = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    obs = observer(capacity=1)
    calls = []

    def physical(req):
        calls.append(req.method)
        loop.call_soon_threadsafe(started.set)
        if not release.wait(5):
            raise RuntimeError("fixture barrier timed out")
        loop.call_soon_threadsafe(exited.set)
        return httpx.Response(200, json={"response": [{"id": 99}]})

    probe = VKPhotoVerifier(
        lambda: httpx.MockTransport(physical), _observation=obs, _fixture=True
    )
    task = asyncio.create_task(
        probe(PhotoScope("42", 7, str(uuid4()), "photo"), SECRET)
    )
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert receipt(obs) == ([], 0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
    await asyncio.wait_for(exited.wait(), 2)
    assert calls == ["POST"] and receipt(obs) == ([], 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("anchor", ["no_attachments", "wrong_attachments", "wrong_id"])
async def test_anchor_read_never_carries_publication_proof(anchor):
    obs = observer()
    calls = []

    async def physical(req):
        calls.append(req.method)
        item = {"owner_id": -7, "id": 92 if anchor == "wrong_id" else 91, "text": "old"}
        if anchor == "wrong_attachments":
            item["attachments"] = [{"type": "document"}]
        return httpx.Response(200, json={"response": [item]})

    read = WallRead(
        7,
        SECRET,
        lambda: httpx.MockTransport(physical),
        lambda: 10,
        _observation=obs,
        _direct_source=PhysicalSource.FIXTURE,
    )
    if anchor == "wrong_id":
        with pytest.raises(VKRoleError):
            await read.probe(91)
    else:
        await read.probe(91)
    data, dropped = receipt(obs)
    assert not dropped and calls == ["POST"]
    assert {r["stage"] for r in data} == {"vk_read"}
    assert not any(r["signal"] == "proof_checked" for r in data)
    assert any(r["signal"] == "parsed" for r in data) is (anchor != "wrong_id")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "exact",
        "order",
        "duplicate",
        "caption",
        "invisible",
        "late",
        "future",
        "lost-ack",
    ],
)
async def test_only_exact_independent_four_attachment_read_creates_reconcile_proof(
    case, monkeypatch
):
    from datetime import UTC, datetime, timedelta

    from app.publication_queue import vk_worker
    from app.publication_queue.vk_contract import KnownPost
    from app.publication_queue.vk_queue import Lease

    obs = observer()
    calls = []
    ticks = [1_000]
    monkeypatch.setattr(vk_worker, "time", lambda: ticks[0])
    now = datetime.now(UTC)
    lease = Lease("one", now, uuid4(), 1, now + timedelta(minutes=1), ATTEMPT)
    known = KnownPost(ATTEMPT, 91, REFS)
    confirms = []

    class Queue:
        async def known(self, due, confirm=None):
            assert due == now
            if confirm is not None:
                confirms.append(confirm)
                assert confirm == (lease, known)
                if case == "lost-ack":
                    raise TimeoutError(SECRET)
            return lease, known

    async def physical(req):
        calls.append((req.method, req.url.path))
        refs = (
            REFS[::-1]
            if case == "order"
            else (REFS[0],) * 4 if case == "duplicate" else REFS
        )
        return httpx.Response(
            200,
            json={
                "response": [
                    {
                        "owner_id": -7,
                        "id": 91,
                        "text": "bad" if case == "caption" else "caption",
                        "is_archived": case == "invisible",
                        "attachments": [
                            {
                                "type": "photo",
                                "photo": {"owner_id": p.owner, "id": p.photo},
                            }
                            for p in refs
                        ],
                    }
                ]
            },
        )

    reader = WallRead(
        7,
        SECRET,
        lambda: httpx.MockTransport(physical),
        lambda: 999 if case == "late" else 1001 if case == "future" else 1000,
        _direct_source=PhysicalSource.FIXTURE,
    )
    w = vk_worker.VKWorker(Queue(), None, None, reader, _observation=obs)
    if case == "lost-ack":
        with pytest.raises(TimeoutError):
            await w.verify_known(now, "one")
    else:
        assert await w.verify_known(now, "one") == (
            "confirmed" if case == "exact" else "accepted_unverified"
        )
    data, dropped = receipt(obs)
    assert not dropped and calls == [("POST", "/method/wall.getById")]
    assert len(confirms) == int(case in {"exact", "lost-ack"})
    assert [r["stage"] for r in data if r["signal"] == "proof_checked"] == (
        ["vk_reconcile"] if confirms else []
    )
    assert [r["stage"] for r in data if r["signal"] == "durable_commit_ack"] == (
        ["vk_reconcile"] if case == "exact" else []
    )


@pytest.mark.asyncio
async def test_probe_successful_wire_same_with_unobserved_normal_and_full_buffers():
    scope = PhotoScope("42", 7, str(uuid4()), "photo")

    async def once(obs):
        calls = []

        def physical(req):
            calls.append((req.method, req.url.path))
            value = (
                {"upload_url": "https://upload.vk.com/image"}
                if req.url.path.endswith("photos.getWallUploadServer")
                else [{"id": 42}]
            )
            return httpx.Response(200, json={"response": value})

        proof = await VKPhotoVerifier(
            lambda: httpx.MockTransport(physical), _observation=obs, _fixture=True
        )(scope, SECRET)
        return proof, calls

    normal, full = observer(), observer(capacity=1)
    assert await once(None) == await once(normal) == await once(full)
    data, drops = receipt(normal)
    only, loss = receipt(full)
    assert sum(r["signal"] == "handler_entered" for r in data) == 2 and drops == 0
    assert len(only) == 1 and loss == len(data) - len(only)


def _raw_probe_envelopes():
    clean = b'{"error":{"error_code":5}}'
    return (
        ("simple", clean, [], True),
        ("escaped-single", rb'{"err\u006fr":{"error_co\u0064e":5}}', [], True),
        ("duplicate-same", b'{"error":{"error_code":5,"error_code":5}}', [], False),
        (
            "duplicate-other-first",
            b'{"error":{"error_code":99,"error_code":5}}',
            [],
            False,
        ),
        (
            "duplicate-other-last",
            b'{"error":{"error_code":5,"error_code":99}}',
            [],
            False,
        ),
        (
            "duplicate-escaped",
            rb'{"error":{"error_code":5,"error_co\u0064e":5}}',
            [],
            False,
        ),
        ("duplicate-top", b'{"error":{},"error":{"error_code":5}}', [], False),
        (
            "duplicate-message",
            b'{"error":{"error_code":5,"error_msg":"x","error_msg":"x"}}',
            [],
            False,
        ),
        ("nested", b'{"error":{"error_code":5,"error_msg":{"a":1,"a":2}}}', [], False),
        ("conflict", b'{"error":{"error_code":5},"response":{}}', [], False),
        ("bool", b'{"error":{"error_code":true}}', [], False),
        ("float", b'{"error":{"error_code":5.0}}', [], False),
        ("string", b'{"error":{"error_code":"5"}}', [], False),
        ("unknown", b'{"error":{"error_code":99}}', [], False),
        ("nonfinite", b'{"error":{"error_code":NaN}}', [], False),
        (
            "nonfinite-nested",
            b'{"error":{"error_code":5,"error_msg":Infinity}}',
            [],
            False,
        ),
        ("invalid-utf8", b'{"error":{"error_code":5,"error_msg":"\xff"}}', [], False),
        ("bom", b"\xef\xbb\xbf" + clean, [], False),
        ("deep", b"[" * 1024 + clean + b"]" * 1024, [], False),
        ("trailing", clean + b"{}", [], False),
        ("cap", clean + b" " * (4096 - len(clean)), [], True),
        ("overflow", clean + b" " * (4097 - len(clean)), [], False),
        (
            "overlong-message",
            b'{"error":{"error_code":5,"error_msg":"' + b"x" * 257 + b'"}}',
            [],
            False,
        ),
        ("identity", clean, [("Content-Encoding", "identity")], True),
        ("empty-encoding", clean, [("Content-Encoding", "")], False),
        (
            "ambiguous",
            clean,
            [("Content-Encoding", "identity"), ("Content-Encoding", "identity")],
            False,
        ),
        ("stacked", clean, [("Content-Encoding", "identity, identity")], False),
        ("nonidentity", clean, [("Content-Encoding", "synthetic-unsupported")], False),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["vk_user", "vk_capability"])
@pytest.mark.parametrize(
    "name,raw,headers,definite",
    _raw_probe_envelopes(),
    ids=[item[0] for item in _raw_probe_envelopes()],
)
async def test_exact_vetted_raw_probe_evidence_and_unobserved_parity(
    stage, name, raw, headers, definite
):
    scope = PhotoScope("42", 7, str(uuid4()), "photo")

    async def once(obs):
        calls = []

        def physical(req):
            step = "vk_user" if req.url.path.endswith("users.get") else "vk_capability"
            calls.append(step)
            if step == stage:
                return httpx.Response(200, content=raw, headers=headers)
            return httpx.Response(200, json={"response": [{"id": 42}]})

        p = VKPhotoVerifier(
            lambda: httpx.MockTransport(physical), _observation=obs, _fixture=True
        )
        with pytest.raises(Exception) as failed:
            await p(scope, SECRET)
        return calls, type(failed.value), str(failed.value)

    obs, saturated = observer(), observer(capacity=1)
    assert await once(None) == await once(obs) == await once(saturated)
    rows, dropped = receipt(obs)
    assert not dropped
    result = [
        (r["stage"], r["signal"])
        for r in rows
        if r["signal"] in {"unknown", "definitive_reject"}
    ]
    assert result == [(stage, "definitive_reject" if definite else "unknown")]
    assert receipt(saturated)[1] > 0


def test_bounded_corroboration_never_reads_an_unbuffered_body(monkeypatch):
    from app.core.services.posters.vk_auth import _corroborate_probe_denial

    def unexpected(*args, **kwargs):
        pytest.fail("corroboration attempted transport/read/iteration")

    response = httpx.Response(
        200, stream=httpx.ByteStream(b'{"error":{"error_code":5}}')
    )
    monkeypatch.setattr(httpx.Response, "read", unexpected)
    monkeypatch.setattr(httpx.Response, "iter_bytes", unexpected)
    monkeypatch.setattr(httpx.Response, "iter_raw", unexpected)
    assert not _corroborate_probe_denial(response, {"error_code": 5})


def test_bounded_corroboration_rejects_nonbytes_response_cache():
    from app.core.services.posters.vk_auth import _corroborate_probe_denial

    response = httpx.Response(200, content=b"")
    response._content = memoryview(b'{"error":{"error_code":5}}')
    assert not _corroborate_probe_denial(response, {"error_code": 5})


@pytest.mark.asyncio
async def test_unobserved_path_never_invokes_extra_raw_parser(monkeypatch):
    from app.core.services.posters import vk_auth

    scope = PhotoScope("42", 7, str(uuid4()), "photo")
    costs = []
    original = vk_auth._corroborate_probe_denial

    def counted(response, error):
        costs.append("checked")
        return original(response, error)

    monkeypatch.setattr(vk_auth, "_corroborate_probe_denial", counted)

    def wire(req):
        return httpx.Response(200, content=b'{"error":{"error_code":5}}')

    for obs, expected in ((None, []), (observer(), ["checked"])):
        probe = VKPhotoVerifier(
            lambda: httpx.MockTransport(wire), _observation=obs, _fixture=True
        )
        with pytest.raises(vk_auth.VKAuthError):
            await probe(scope, SECRET)
        assert costs == expected
