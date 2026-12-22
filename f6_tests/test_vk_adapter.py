"""Offline cross-entry wire, dispatch and proof oracles."""

import asyncio
import socket
from dataclasses import asdict, replace
from urllib.parse import parse_qs
from uuid import UUID

import httpx
import pytest

from app.core.services.posters.poster import Platform, VKAdapter, VKPhoto
from app.publication_queue.domain import Material
from app.publication_queue.vk_adapter import QueueVK, verify
from app.publication_queue.vk_contract import (
    Attempt,
    Committed,
    KnownPost,
    Observation,
    Outcome,
    PhotoRef,
    Reason,
    Saved,
    Stage,
    StageResult,
    Wire,
)

SECRET = "SYNTHETIC_opaque-7"
IMAGES = tuple(b"\xff\xd8\xff" + bytes([i]) * 12 for i in range(1, 5))
ATTEMPT = Attempt(UUID(int=3), 7, Material(IMAGES, "caption"))
REFS = tuple(PhotoRef(owner, i) for i, owner in enumerate((8, -7, 8, -9), 1))
run = asyncio.run
COMPLETED = tuple(
    StageResult(stage, Wire.STARTED, Outcome.OK, Reason.SUCCESS)
    for stage in (Stage.GRANT, Stage.TEMP)
)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unmocked dispatch or nested retry")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", forbidden)
    monkeypatch.setattr(asyncio, "sleep", forbidden)


class Recorder:
    def __init__(self):
        self.events = []
        self.urls = []
        self.pending = False
        self.faults = {}
        self.posts = []
        self.intents = []
        self.count = 0
        self.key = SECRET
        self.wire = VKAdapter(Platform("vk", "7", "community", "photos", True), 30)
        self.transport = httpx.MockTransport(self.serve)
        self.queue = self.new_queue()

    def new_queue(self):
        return QueueVK(
            ATTEMPT,
            self.wire,
            self.transport,
            self.commit,
            qualified=frozenset((stage.value, 100) for stage in Stage),
        )

    async def commit(self, intent):
        self.pending = True
        self.intents.append(intent)
        self.events.append(("request", intent.stage, intent.ordinal, intent.number))
        try:
            if intent.attempt != ATTEMPT:
                pytest.fail("foreign binding")
            fault = self.faults.get("before_" + intent.stage)
            if fault == "deny":
                return None
            if fault == "stale":
                return Committed(replace(intent))
            if fault == "foreign":
                return Committed(replace(intent, number=9))
            if fault == "error":
                raise RuntimeError(SECRET)
            if fault == "cancel":
                raise asyncio.CancelledError(SECRET)
            self.events.append(("commit", intent.stage, intent.ordinal, intent.number))
            if fault == "lost":
                raise TimeoutError(SECRET)
            return Committed(intent)
        finally:
            self.pending = False

    def serve(self, request):
        if self.pending or request.method != "POST":
            pytest.fail("dispatch inside transaction or wrong method")
        stage = {
            "https://api.vk.ru/method/photos.getWallUploadServer": "grant",
            "https://upload.vk.com/image": "upload",
            "https://api.vk.ru/method/photos.saveWallPhoto": "save",
            "https://api.vk.com/method/wall.post": "wall",
        }.get(str(request.url))
        if request.url.host == "upload.vk.com":
            self.urls.append(str(request.url))
            stage = "upload"
        if stage is None:
            pytest.fail("unexpected destination")
        self.events.append(stage)
        if stage == "grant":
            body = {
                "response": {
                    "upload_url": f"https://upload.vk.com/image/{self.events.count(stage)}"
                }
            }
        elif stage == "upload":
            body = {"photo": "p", "server": 1, "hash": "h"}
        elif stage == "save":
            ref = REFS[self.count]
            self.count += 1
            body = {
                "response": [
                    {"owner_id": ref.owner, "id": ref.photo, "access_key": self.key}
                ]
            }
        else:
            self.posts.append(parse_qs(request.content.decode()))
            body = {"response": {"post_id": 91}}
        fault = self.faults.get(stage)
        if isinstance(fault, list):
            fault = fault.pop(0) if fault else None
        if isinstance(fault, BaseException):
            raise fault
        if isinstance(fault, httpx.Response):
            return fault
        if isinstance(fault, int):
            return httpx.Response(fault)
        if isinstance(fault, bytes):
            return httpx.Response(200, content=fault)
        return httpx.Response(200, json=body if fault is None else fault)

    def gallery(self):
        items = tuple(run(self.queue.save(i)).value for i in range(1, 5))
        assert all(isinstance(item, Saved) for item in items)
        return items


def test_same_real_methods_and_authorized_render(monkeypatch, caplog, capsys):
    trace = []

    def wrap(name):
        original = getattr(VKAdapter, name)

        async def record(self, *args, **kwargs):
            result = await original(self, *args, **kwargs)
            trace.append((name, kwargs.get("strict", False), type(result)))
            return result

        monkeypatch.setattr(VKAdapter, name, record)

    for name in ("_temp_once", "_save_once", "_wall_once"):
        wrap(name)
    legacy = Recorder()
    client = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: client(transport=legacy.transport, **kw)
    )
    assert run(legacy.wire.publish("caption", IMAGES[0])).post_id == "91"
    monkeypatch.setattr(httpx, "AsyncClient", client)
    c = Recorder()
    rendered = []
    original = VKPhoto.render

    def render(photo):
        rendered.append(c.events[-1])
        return original(photo)

    monkeypatch.setattr(VKPhoto, "render", render)
    saved = c.gallery()
    assert not rendered
    result = run(c.queue.wall(saved))
    assert result.value == KnownPost(ATTEMPT, 91, REFS)
    assert rendered == [("commit", "wall", None, 1)] * 4
    assert c.posts == [
        {
            "access_token": ["community"],
            "v": ["5.199"],
            "owner_id": ["-7"],
            "from_group": ["1"],
            "message": ["caption"],
            "guid": [ATTEMPT.key.hex],
            "attachments": [
                ",".join(f"photo{ref.owner}_{ref.photo}_{SECRET}" for ref in REFS)
            ],
        }
    ]
    assert c.intents[-1].refs == REFS
    assert trace == [
        ("_temp_once", False, dict),
        ("_save_once", False, VKPhoto),
        ("_wall_once", False, int),
    ] + [("_temp_once", True, dict), ("_save_once", True, VKPhoto)] * 4 + [
        ("_wall_once", True, int)
    ]
    assert SECRET not in repr(
        (
            list(map(asdict, saved)),
            saved,
            result,
            c.intents,
            caplog.text,
            capsys.readouterr(),
        )
    )


@pytest.mark.parametrize("failures", [0, 1, 2, 3])
def test_one_permit_per_attempt(failures):
    c = Recorder()
    c.faults["upload"] = [503] * failures
    result = run(c.queue.save(1))
    events = []
    for i in range(1, min(3, failures + 1) + 1):
        events.extend(
            [("request", "temp", 1, i), ("commit", "temp", 1, i), "grant", "upload"]
        )
    if failures < 3:
        assert result.value.ref == REFS[0]
        events.extend([("request", "save", 1, 1), ("commit", "save", 1, 1), "save"])
    else:
        assert result.outcome is Outcome.RETRYABLE_TEMP
    assert c.events == events
    assert c.urls == [
        f"https://upload.vk.com/image/{n+1}" for n in range(min(3, failures + 1))
    ]
    assert result.wire is Wire.STARTED
    assert result.stage is (Stage.SAVE if failures < 3 else Stage.TEMP)
    assert (
        sum(r.outcome is Outcome.RETRYABLE_TEMP for r in (*result.prior, result))
        == failures
    )


@pytest.mark.parametrize(
    "fault", ["deny", "foreign", "stale", "lost", "error", "cancel"]
)
@pytest.mark.parametrize("stage", ["temp", "save", "wall"])
def test_no_dispatch_without_commit(stage, fault):
    c = Recorder()
    c.faults["before_" + stage] = fault
    saved = c.gallery() if stage == "wall" else ()
    c.events.clear()
    result = run(c.queue.wall(saved) if saved else c.queue.save(1))
    assert result.outcome is Outcome.NOT_SENT
    assert [x for x in c.events if isinstance(x, str)] == (
        ["grant", "upload"] if stage == "save" else []
    )
    assert c.events[-1][:2] == ("commit" if fault == "lost" else "request", stage)
    assert result.stage == ("grant" if stage == "temp" else stage)
    assert result.wire is Wire.NOT_STARTED
    assert result.reason is Reason.UNCONFIRMED
    assert result.prior == (COMPLETED if stage == "save" else ())
    before = c.events.copy()
    assert (
        run(c.queue.wall(saved) if saved else c.queue.save(1)).outcome
        is Outcome.NOT_SENT
    )
    assert c.events == before


@pytest.mark.parametrize("stage", ["save", "wall"])
@pytest.mark.parametrize(
    "fault",
    [
        httpx.ReadTimeout(SECRET),
        asyncio.CancelledError(SECRET),
        RuntimeError(SECRET),
        503,
        b"not JSON",
        b'{"response":{"post_id":2,"post_id":3}}',
        {"error": {"error_code": True}},
        {"error": {"error_code": 5}},
        {"error": {"error_code": 100}, "extra": SECRET},
        {"error": {"error_code": 100, "response": {}}},
        {"error": {"error_code": 100}, "response": {"post_id": 91}},
        {"error": {"error_code": 100, "error_msg": SECRET}},
    ],
)
def test_mutations_terminal(stage, fault, caplog, capsys):
    c = Recorder()
    c.faults[stage] = fault
    saved = c.gallery() if stage == "wall" else ()
    c.events.clear()

    def send():
        return run(c.queue.wall(saved) if saved else c.queue.save(1))

    result = send()
    assert result.outcome is (
        Outcome.REJECTED
        if fault == {"error": {"error_code": 100, "error_msg": SECRET}}
        else Outcome.UNKNOWN
    )
    assert result.stage == stage and result.wire is Wire.STARTED
    assert result.prior == (() if saved else COMPLETED)
    assert send().outcome is Outcome.NOT_SENT
    assert c.events.count(stage) == 1
    assert c.events[-2:] == [("commit", stage, None if saved else 1, 1), stage]
    assert SECRET not in repr((result, caplog.text, capsys.readouterr()))


@pytest.mark.parametrize("field", ["owner_id", "id", "post_id"])
@pytest.mark.parametrize("bad", [True, False, "1", 0, None, 1.0, 2**63])
def test_strict_ids(field, bad):
    c = Recorder()
    if field == "post_id":
        c.faults["wall"] = {"response": {field: bad}}
        assert run(c.queue.wall(c.gallery())).outcome is Outcome.UNKNOWN
    else:
        c.faults["save"] = {"response": [{"owner_id": 8, "id": 1, field: bad}]}
        assert run(c.queue.save(1)).outcome is Outcome.UNKNOWN


@pytest.mark.parametrize(
    "items",
    [
        [],
        [{"owner_id": 8, "id": 1}, {}],
        [{"owner_id": 8, "id": -1}],
        [{"owner_id": 8, "id": 1, "access_key": ""}],
        [{"owner_id": 8, "id": 1, "access_key": True}],
        [{"owner_id": 8, "id": 1, "access_key": "bad key"}],
    ],
)
def test_malformed_save(items):
    c = Recorder()
    c.faults["save"] = {"response": items}
    assert run(c.queue.save(1)).outcome is Outcome.UNKNOWN


def test_handles_and_restart(caplog, capsys):
    c, other = Recorder(), Recorder()
    other.key = "alternate"
    saved = c.gallery()
    different = other.gallery()
    assert saved == different
    c.events.clear()
    for handle in (None, saved[1].handle, different[0].handle):
        result = run(c.queue.wall((replace(saved[0], handle=handle), *saved[1:])))
        assert (result.stage, result.wire, result.outcome) == (
            Stage.WALL,
            Wire.NOT_STARTED,
            Outcome.NOT_SENT,
        )
    assert run(c.queue.wall(saved[::-1])).outcome is Outcome.NOT_SENT
    restarted = c.new_queue()
    assert run(restarted.wall(saved)).outcome is Outcome.NOT_SENT
    assert run(restarted.save(1)).outcome is Outcome.NOT_SENT
    assert run(c.queue.save(1)).outcome is Outcome.NOT_SENT
    assert not c.events
    assert SECRET not in repr((saved, caplog.text, capsys.readouterr()))


@pytest.mark.parametrize(
    "change",
    [
        {},
        {"owner": 7},
        {"owner": -8},
        {"post": 92},
        {"post": True},
        {"caption": "other"},
        {"observed": 4},
        {"observed": 6},
        {"visible": False},
        {"visible": 1},
        {"visible": None},
        {"refs": REFS[::-1]},
        {"refs": REFS[:3]},
        {"refs": (REFS[0],) * 4},
    ],
)
def test_independent_proof(change):
    c = Recorder()
    known = run(c.queue.wall(c.gallery())).value
    reads = []

    async def read(owner, post, invocation):
        reads.append((owner, post))
        return replace(
            Observation(-7, 91, 5, True, REFS, "caption", invocation), **change
        )

    assert run(verify(known, read, lambda: 5)) is (not change)
    assert reads == [(-7, 91)]
    assert len(c.posts) == 1


@pytest.mark.parametrize(
    "stage,body",
    [
        ("grant", {"response": {"upload_url": "https://upload.invalid/image"}}),
        (
            "grant",
            {
                "error": {"error_code": 100},
                "response": {"upload_url": "https://upload.vk.com/image"},
            },
        ),
        ("upload", httpx.Response(503, json={"photo": "p", "hash": "h", "server": 1})),
        ("upload", httpx.Response(404, content=b"{")),
        ("upload", {"photo": "p", "hash": "h", "server": 1, "error_code": 100}),
        ("upload", {"photo": "[]", "server": 1, "hash": "h"}),
        ("upload", {"photo": "p", "server": True, "hash": "h"}),
        ("upload", {"photo": "p", "server": 1, "hash": "h", "error": {}}),
    ],
)
def test_bad_temp_never_requests_save(stage, body):
    c = Recorder()
    c.faults[stage] = body
    assert run(c.queue.save(1)).outcome is Outcome.UNKNOWN
    assert [intent.stage for intent in c.intents] == ["temp"]
    assert c.events[-1] == stage


@pytest.mark.parametrize("fault", ["deny", "lost"])
def test_second_permit_no_second_grant(fault):
    c = Recorder()
    c.faults["upload"] = 503

    async def commit(intent):
        if intent.number == 2:
            c.faults["before_temp"] = fault
        return await c.commit(intent)

    queue = QueueVK(ATTEMPT, c.wire, c.transport, commit)
    result = run(queue.save(1))
    assert (result.stage, result.wire, result.outcome) == (
        Stage.GRANT,
        Wire.NOT_STARTED,
        Outcome.NOT_SENT,
    )
    assert result.prior[-1].outcome is Outcome.RETRYABLE_TEMP
    assert run(queue.save(1)).outcome is Outcome.NOT_SENT
    assert c.events == [
        ("request", "temp", 1, 1),
        ("commit", "temp", 1, 1),
        "grant",
        "upload",
        ("request", "temp", 1, 2),
    ] + ([("commit", "temp", 1, 2)] if fault == "lost" else [])


@pytest.mark.parametrize("owner", [7, -8, True, "-7", 0])
def test_conflicting_wall_owner(owner):
    c = Recorder()
    c.faults["wall"] = {"response": {"post_id": 91, "owner_id": owner}}
    assert run(c.queue.wall(c.gallery())).outcome is Outcome.UNKNOWN
    assert len(c.posts) == 1


def test_duplicate_identity_with_different_keys_blocks_wall():
    c = Recorder()
    c.faults["save"] = [
        {"response": [{"owner_id": 8, "id": 1, "access_key": key}]}
        for key in ("first", "second")
    ]
    assert run(c.queue.wall(c.gallery())).outcome is Outcome.NOT_SENT
    assert not c.posts


def test_default_no_provider_qualification():
    c = Recorder()
    c.faults["save"] = {"error": {"error_code": 100}}
    queue = QueueVK(ATTEMPT, c.wire, c.transport, c.commit)
    assert run(queue.save(1)).outcome is Outcome.UNKNOWN


def test_public_photos_and_lost_read():
    c = Recorder()
    c.faults["save"] = [
        {"response": [{"owner_id": ref.owner, "id": ref.photo}]} for ref in REFS
    ]
    saved = c.gallery()
    known = run(c.queue.wall(saved)).value
    assert c.posts[0]["attachments"] == ["photo8_1,photo-7_2,photo8_3,photo-9_4"]

    async def read(owner, post, invocation):
        raise asyncio.CancelledError(SECRET)

    assert not run(verify(known, read, lambda: 5))
    assert run(c.queue.wall(saved)).outcome is Outcome.NOT_SENT
    assert len(c.posts) == 1


@pytest.mark.parametrize("stage", ["grant", "upload"])
@pytest.mark.parametrize(
    "fault",
    [
        httpx.ReadTimeout(SECRET),
        asyncio.CancelledError(),
        RuntimeError(SECRET),
        b"{",
        b'{"photo":"a","photo":"b","server":1,"hash":"h"}',
        {"error": {"error_code": 100}, "response": {}},
        {"error": {"error_code": 5}},
        {"error": {"error_code": 100}},
        403,
        405,
        429,
        499,
        501,
        505,
    ],
)
def test_pre_save_wire_boundaries(stage, fault):
    c = Recorder()
    c.faults[stage] = fault
    result = run(c.queue.save(1))
    assert result.stage is (Stage.GRANT if stage == "grant" else Stage.TEMP)
    assert result.wire is Wire.STARTED
    assert result.outcome is (
        Outcome.REJECTED if fault == {"error": {"error_code": 100}} else Outcome.UNKNOWN
    )
    assert result.prior == (() if stage == "grant" else COMPLETED[:1])
    assert run(c.queue.save(1)).outcome is Outcome.NOT_SENT
    assert c.events == [
        ("request", "temp", 1, 1),
        ("commit", "temp", 1, 1),
        "grant",
    ] + (["upload"] if stage == "upload" else [])


@pytest.mark.parametrize("status", [404, 500, 502, 503, 504])
def test_transient_only_on_temporary_endpoint(status):
    c = Recorder()
    c.faults["grant"] = status
    result = run(c.queue.save(1))
    assert (result.stage, result.wire, result.outcome) == (
        Stage.GRANT,
        Wire.STARTED,
        Outcome.UNKNOWN,
    )
    assert c.events.count("grant") == 1 and not c.urls
    c = Recorder()
    c.faults["upload"] = [status]
    result = run(c.queue.save(1))
    assert result.outcome is Outcome.OK
    assert result.prior == (
        COMPLETED[0],
        StageResult(
            Stage.TEMP, Wire.STARTED, Outcome.RETRYABLE_TEMP, Reason.TRANSIENT_HTTP
        ),
        *COMPLETED,
    )
    assert c.urls == ["https://upload.vk.com/image/1", "https://upload.vk.com/image/2"]
    assert [(i.stage, i.number) for i in c.intents] == [
        ("temp", 1),
        ("temp", 2),
        ("save", 1),
    ]


def test_reissued_url_never_reused():
    c = Recorder()
    c.faults["grant"] = {"response": {"upload_url": "https://upload.vk.com/image"}}
    c.faults["upload"] = 503
    result = run(c.queue.save(1))
    assert (result.stage, result.wire, result.outcome) == (
        Stage.GRANT,
        Wire.STARTED,
        Outcome.UNKNOWN,
    )
    assert c.events.count("grant") == 2 and len(c.urls) == 1


@pytest.mark.parametrize(
    "stage,owner,method",
    [
        (Stage.GRANT, VKAdapter, "_photo_target"),
        (Stage.GRANT, QueueVK, "_client"),
        (Stage.SAVE, VKAdapter, "_save_once"),
        (Stage.WALL, VKPhoto, "render"),
        (Stage.WALL, VKAdapter, "_params"),
        (Stage.WALL, QueueVK, "_client"),
    ],
)
@pytest.mark.parametrize("exc", [RuntimeError, asyncio.CancelledError])
def test_setup_before_wire(monkeypatch, stage, owner, method, exc):
    c = Recorder()
    saved = c.gallery() if stage is Stage.WALL else ()
    c.events.clear()

    def fail(*args, **kwargs):
        c.events.append(("setup", method))
        raise exc(SECRET)

    monkeypatch.setattr(owner, method, fail)
    result = run(c.queue.wall(saved) if saved else c.queue.save(1))
    assert (result.stage, result.wire, result.outcome, result.reason) == (
        stage,
        Wire.NOT_STARTED,
        Outcome.NOT_SENT,
        Reason.SETUP,
    )
    assert result.prior == (COMPLETED if stage is Stage.SAVE else ())
    assert c.events[-1] == ("setup", method)
    assert [x for x in c.events if isinstance(x, str)] == (
        ["grant", "upload"] if stage is Stage.SAVE else []
    )
    before = c.events.copy()
    assert run(c.queue.save(1)).outcome is Outcome.NOT_SENT
    if saved:
        assert run(c.queue.wall(saved)).outcome is Outcome.NOT_SENT
    assert c.events == before


@pytest.mark.parametrize(
    "start,end,observed,elapsed,stale,expected",
    [
        (100, 103, 100, 3.0, False, True),
        (100, 103, 102, 3.0, False, True),
        (100, 103, 103, 3.0, False, True),
        (100, 103, 99, 3.0, False, False),
        (100, 103, 104, 3.0, False, False),
        (100, 103, 102, 3.0, True, False),
        (100, 110, 108, 0.1, False, False),
        (100, 99, 99, 0.1, False, False),
        (100, 135, 125, 35, False, False),
    ],
)
def test_inclusive_readback_nonce_and_bounded_clock(
    start, end, observed, elapsed, stale, expected
):
    c = Recorder()
    known = run(c.queue.wall(c.gallery())).value
    walls, mono = iter((start, end)), iter((1.0, 1.0 + elapsed))

    async def read(owner, post, invocation):
        assert (owner, post) == (-7, 91)
        return Observation(
            owner,
            post,
            observed,
            True,
            REFS,
            "caption",
            object() if stale else invocation,
        )

    assert (
        run(
            verify(known, read, lambda: next(walls), monotonic_clock=lambda: next(mono))
        )
        is expected
    )
    assert len(c.posts) == 1
