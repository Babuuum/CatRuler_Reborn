"""Actual QueueVK + BoundVKTransport + GatedTransport, simulated leaf only."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import pytest

from app.core.services.posters.poster import Platform, VKAdapter
from app.publication_queue import runtime, runtime_vk
from app.publication_queue import vk_diagnostics as diag
from app.publication_queue.domain import Material
from app.publication_queue.vk_adapter import QueueVK
from app.publication_queue.vk_contract import Attempt, Committed, Outcome, Reason
from app.publication_queue.vk_queue import Lease
from app.publication_queue.vk_temp import TempAuthority, parse_temp

_CANARY = "TEMP_PRIVATE_CANARY"


class Stream(httpx.AsyncByteStream):
    def __init__(self, body, *, fail_read=False, fail_close=False, hang_close=False):
        self.body, self.fail_read, self.fail_close = body, fail_read, fail_close
        self.closed = False
        self.hang_close = hang_close

    async def __aiter__(self):
        if self.fail_read:
            raise httpx.ReadError("synthetic")
        yield self.body

    async def aclose(self):
        if self.hang_close:
            await asyncio.Event().wait()
        if self.fail_close:
            raise httpx.CloseError("synthetic")
        self.closed = True


class Composed:
    def __init__(self, cases, *, png=False, alias=False, reused_url=False, album=False):
        self.album = album
        prefix = b"\x89PNG\r\n\x1a\n" if png else b"\xff\xd8\xff"
        self.images = tuple(prefix + bytes([i]) * 12 for i in range(1, 5))
        self.attempt = Attempt(UUID(int=2), 7, Material(self.images, "caption"))
        due = datetime(2026, 12, 25, tzinfo=UTC)
        self.lease = Lease(
            "target", due, UUID(int=3), 4, due + timedelta(seconds=120), self.attempt
        )
        self.collector = diag.Collector("target", due, UUID(int=1), UUID(int=5))
        self.authority = TempAuthority()
        self.cases = iter(cases)
        self.calls, self.gates, self.leaves, self.closed, self.capsules = (
            [],
            [],
            [],
            [],
            [],
        )
        self.pending = None
        self.alias, self.reused_url = alias, reused_url
        self.grant_restriction = False
        self.grant_restriction_second = False
        self.grant_hang_second = False
        self.hang_close = False
        self.close_started = asyncio.Event()
        self.hang_read = False
        self.read_started = asyncio.Event()
        self.grants = 0

        async def gate():
            self.gates.append(self.pending)

        def leaf_factory():
            if self.alias and self.leaves:
                return self.leaves[0]
            leaf = Leaf(self, len(self.leaves))
            self.leaves.append(leaf)
            return leaf

        self.bound = runtime_vk.BoundVKTransport(
            7,
            _CANARY,
            "wall-private",
            lambda: runtime._GatedTransport(gate, leaf_factory),
            lambda: True,
            blank_until=asyncio.get_running_loop().time() + 100,
            close_until=asyncio.get_running_loop().time() + 100,
            clock=lambda: due,
            album_id=23 if album else None,
            photo_account="9" if album else None,
        )
        self.adapter = QueueVK(
            self.attempt,
            VKAdapter(
                Platform(
                    "vk", "7", "wall-private", _CANARY, True, 23 if album else None
                ),
                30,
            ),
            self.bound,
            self.commit,
            diagnostic_lease=self.lease,
            temp_authority=self.authority,
        )

    def capsule(self, intent):
        return diag.intent_capsule(
            self.lease,
            intent.stage,
            intent.ordinal or 0,
            intent.number,
            occurrence=self.collector.occurrence,
            invocation=self.collector.run,
        )

    async def commit(self, request):
        if self.pending is not None and self.pending.stage == "temp":
            old = self.pending
            raw = self.capsule(old)
            self.capsules.append(raw)
            if (
                request.stage == "temp"
                and request.prior[-1].reason is Reason.TEMP_BLANK
            ):
                assert self.authority.take_blank(
                    self.lease, old, decision=5 if self.album else 4
                )
                assert not self.authority.take_blank(self.lease, old)
                assert diag.valid_blank_capsule(
                    raw,
                    self.lease,
                    old.ordinal,
                    old.number,
                    occurrence=self.collector.occurrence,
                    invocation=self.collector.run,
                )
        if request.stage == "temp":
            assert self.authority.issue(self.lease, request)
        self.pending = request
        return Committed(request)


class Leaf(httpx.AsyncBaseTransport):
    def __init__(self, f, identity):
        self.f, self.identity, self.bad_close = f, identity, False

    async def handle_async_request(self, request):
        f = self.f
        path = request.url.path
        n = f.pending.ordinal
        assert request.method == "POST"
        if path.endswith("photos.getWallUploadServer") or path.endswith(
            "photos.getUploadServer"
        ):
            f.grants += 1
            f.calls.append(("grant", n, self.identity))
            url = f"https://upload.vk.com/image/{1 if f.reused_url else f.grants}?private={_CANARY}"
            response = self.reply(
                {
                    "response": {
                        "upload_url": url,
                        **(
                            {"album_id": 23, "user_id": 9, "group_id": 7}
                            if f.album
                            else {}
                        ),
                    }
                }
            )
            if f.grant_restriction or f.grant_restriction_second and f.grants == 2:
                response.headers["retry-after"] = "60"
            if f.grant_hang_second and f.grants == 2:
                response.stream.hang_close = True
            return response
        if path.endswith("photos.saveWallPhoto") or path.endswith("photos.save"):
            f.calls.append(("save", n, self.identity))
            form = request.content.decode("ascii")
            assert "untrusted_extra" not in form
            return self.reply(
                {
                    "response": [
                        {
                            "owner_id": -7,
                            "id": n,
                            **(
                                {"album_id": 23} if f.album else {"access_key": _CANARY}
                            ),
                        }
                    ]
                }
            )
        f.calls.append(("upload", n, self.identity))
        image = f.images[n - 1]
        body = await request.aread()
        assert len(body) == int(request.headers["content-length"])
        assert (
            body.count(
                b'Content-Disposition: form-data; name="file1"'
                if f.album
                else b'Content-Disposition: form-data; name="photo"'
            )
            == 1
        )
        assert image in body
        if image.startswith(b"\x89PNG"):
            assert (
                b"Content-Type: image/png" in body
                and b"Content-Transfer-Encoding" not in body
            )
        elif f.album:
            assert (
                b"Content-Type: image/jpeg" in body
                and b"Content-Transfer-Encoding" not in body
            )
        else:
            assert (
                b"Content-Type: application/octet-stream" in body
                and b"Content-Transfer-Encoding: binary" in body
            )
        if f.hang_read:
            f.read_started.set()
            await asyncio.Event().wait()
        mode = next(f.cases)
        if mode == "legacy":
            return httpx.Response(500, stream=Stream(b""))
        if mode == "500":
            return httpx.Response(500, stream=Stream(b"<html>500</html>"))
        if mode == "405":
            return httpx.Response(405, stream=Stream(b""))
        if mode == "read_failure":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                stream=Stream(b"", fail_read=True),
            )
        if mode == "owned_close":
            self.bad_close = True
        headers = {"content-type": "application/json"}
        if mode == "allow":
            headers["allow"] = "GET"
        if mode == "auth":
            headers["www-authenticate"] = _CANARY
        photo = "opaque" if mode == "valid" else "[] " if mode == "empty_array" else " "
        value = {"photo": photo, "hash": _CANARY, "server": 1}
        if f.album:
            value = {
                "photos_list": '[{"fixture":1}]' if mode == "valid" else photo,
                "aid": 23,
                "gid": 7,
                "hash": _CANARY,
                "server": 1,
            }
            if mode == "album_missing":
                value.pop("aid")
            if mode == "album_wrong":
                value["aid"] = 24
            if mode == "group_wrong":
                value["gid"] = 8
            if mode == "album_string":
                value["aid"] = "23"
            if mode == "group_bool":
                value["gid"] = True
            if mode == "album_legacy_shape":
                value.pop("aid")
                value.pop("gid")
        if mode == "string_server":
            value.update(photo="opaque", server="42", untrusted_extra=_CANARY)
        if mode == "blank_extra":
            value["untrusted_extra"] = _CANARY
        if mode == "buffered":
            return httpx.Response(
                200, headers=headers, content=json.dumps(value).encode()
            )
        return httpx.Response(
            200,
            headers=headers,
            stream=Stream(
                json.dumps(value).encode(), fail_close=mode == "response_close"
            ),
        )

    @staticmethod
    def reply(value):
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=Stream(json.dumps(value).encode()),
        )

    async def aclose(self):
        self.f.closed.append(self.identity)
        if self.identity and self.f.hang_close:
            self.f.close_started.set()
            await asyncio.Event().wait()
        if self.bad_close:
            raise httpx.CloseError("synthetic")


@pytest.mark.asyncio
@pytest.mark.parametrize("png", [False, True])
async def test_exact_blank_fresh_grant_and_owned_wire(png):
    f = Composed(["blank", "valid"], png=png)
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
        assert result.outcome is Outcome.OK
    assert [x[0] for x in f.calls] == ["grant", "upload", "grant", "upload", "save"]
    assert [x[2] for x in f.calls] == [0, 1, 0, 2, 0]
    assert f.closed == [1, 2]
    raw = f.capsules[0]
    assert len(raw) == 206 and raw[0] == 5
    assert raw[197:206] == bytes((2 if png else 1, 31, 1, 7, 2, 1, 1, 0, 4))
    assert _CANARY.encode() not in raw
    for offset in (
        177,
        179,
        189,
        190,
        191,
        194,
        195,
        196,
        197,
        198,
        199,
        200,
        201,
        202,
        203,
        204,
        205,
    ):
        mutated = bytearray(raw)
        mutated[offset] = 255
        assert not diag.valid_blank_capsule(
            bytes(mutated),
            f.lease,
            1,
            1,
            occurrence=f.collector.occurrence,
            invocation=f.collector.run,
        )
    await f.bound.aclose()
    assert f.closed == [1, 2, 0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "500",
        "405",
        "empty_array",
        "blank_extra",
        "allow",
        "auth",
        "buffered",
        "read_failure",
        "response_close",
        "owned_close",
    ],
)
async def test_no_new_retry_for_other_or_incomplete(mode):
    f = Composed([mode])
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.UNKNOWN
    assert len(f.calls) == 2 and f.grants == 1
    assert not f.authority.take_blank(f.lease, f.pending)
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_cumulative_stock_and_blank_cap_no_fourth():
    f = Composed(["legacy", "blank", "blank"])
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
        raw = f.capsule(f.pending)
        assert (
            result.outcome is Outcome.RETRYABLE_TEMP
            and result.reason is Reason.TEMP_BLANK
        )
        assert f.authority.take_blank(f.lease, f.pending)
        assert diag.valid_blank_capsule(
            raw,
            f.lease,
            1,
            3,
            occurrence=f.collector.occurrence,
            invocation=f.collector.run,
        )
    assert f.grants == 3 and len(f.calls) == 6
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_alias_denies_before_upload_leaf_and_does_not_close_shared():
    f = Composed(["blank"], alias=True)
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.UNKNOWN and len(f.calls) == 1
    assert f.closed == []
    await f.bound.aclose()
    assert f.closed == [0]


@pytest.mark.asyncio
async def test_invocation_unique_grants_not_per_frame():
    f = Composed(["valid"], reused_url=True)
    with diag.collect(f.collector):
        assert (await f.adapter.save(1)).outcome is Outcome.OK
        assert (await f.adapter.save(2)).outcome is Outcome.UNKNOWN
    assert [x[0] for x in f.calls] == ["grant", "upload", "save", "grant"]
    await f.bound.aclose()


def test_parser_exact_whitelist_and_type_boundaries():
    fields, value, _ = parse_temp(
        b'{"photo":"opaque","server":"42","hash":"h","extra":"secret"}'
    )
    assert fields == (1, 15, 1, 2, 1) and value == {
        "photo": "opaque",
        "server": 42,
        "hash": "h",
    }
    for raw in (
        b'{"photo":" ","server":1,"hash":"h"}',
        b'{"photo":"[]","server":1,"hash":"h"}',
        b'{"photo":"[bad","server":1,"hash":"h"}',
        b'{"photo":"p","server":"01","hash":"h"}',
        b'{"photo":"p","server":true,"hash":"h"}',
        b'{"photo":"p","server":1,"hash":"h","error":null}',
        b'{"photo":"p","photo":"q","server":1,"hash":"h"}',
    ):
        assert parse_temp(raw)[1] is None


@pytest.mark.asyncio
async def test_grant_restriction_does_not_authorize_blank_retry():
    f = Composed(["blank"])
    f.grant_restriction = True
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.UNKNOWN and f.grants == 1
    assert not f.authority.take_blank(f.lease, f.pending)
    await f.bound.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("margin", ["missing", "expired", "lease"])
async def test_blank_without_proven_successor_margin_holds(margin):
    f = Composed(["blank"])
    if margin == "missing":
        f.bound._blank_until = None
    elif margin == "expired":
        f.bound._blank_until = asyncio.get_running_loop().time() + 1
    else:
        f.bound._clock = lambda: f.lease.until - timedelta(seconds=1)
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.UNKNOWN and f.grants == 1
    assert not f.authority.take_blank(f.lease, f.pending)
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_owned_close_is_bounded_by_absolute_runtime_deadline():
    f = Composed(["blank"])
    f.hang_close = True
    f.bound._close_until = asyncio.get_running_loop().time() + 0.1
    with diag.collect(f.collector):
        started = asyncio.get_running_loop().time()
        result = await f.adapter.save(1)
        elapsed = asyncio.get_running_loop().time() - started
    assert elapsed < 0.5 and f.close_started.is_set()
    assert result.outcome is Outcome.UNKNOWN and f.grants == 1
    assert not f.authority.take_blank(f.lease, f.pending)
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_cancel_during_upload_still_has_bounded_owned_close():
    f = Composed(["blank"])
    f.hang_read = True
    f.hang_close = True
    f.bound._close_until = asyncio.get_running_loop().time() + 0.15
    with diag.collect(f.collector):
        task = asyncio.create_task(f.adapter.save(1))
        await f.read_started.wait()
        task.cancel()
        result = await asyncio.wait_for(task, 0.6)
    assert (
        result.outcome is Outcome.UNKNOWN and f.grants == 1 and f.close_started.is_set()
    )
    assert not f.authority.take_blank(f.lease, f.pending)
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_restricted_successor_grant_does_not_authorize_upload():
    f = Composed(["blank"])
    f.grant_restriction_second = True
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.UNKNOWN
    assert [x[0] for x in f.calls] == ["grant", "upload", "grant"]
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_blank_successor_grant_close_bounded_by_runtime_deadline():
    f = Composed(["blank"])
    f.grant_hang_second = True
    f.bound._close_until = asyncio.get_running_loop().time() + 0.15
    with diag.collect(f.collector):
        result = await asyncio.wait_for(f.adapter.save(1), 0.6)
    assert result.outcome is Outcome.UNKNOWN
    assert [x[0] for x in f.calls] == ["grant", "upload", "grant"]
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_invalid_frame_is_rejected_before_grant():
    wire = VKAdapter(Platform("vk", "7", "wall-private", _CANARY, True), 30)
    calls = []

    async def leaf(request):
        calls.append(request)
        raise AssertionError("invalid image must not make a request")

    async with httpx.AsyncClient(transport=httpx.MockTransport(leaf)) as client:
        with pytest.raises(ValueError):
            await wire._temp_once(
                client,
                "https://api.vk.ru/method/{method}",
                {},
                b"arbitrary unadmitted bytes",
                1,
                strict=True,
            )
    assert not calls


@pytest.mark.asyncio
async def test_v5_operator_summary_and_db_only_ipc(monkeypatch):
    from types import SimpleNamespace

    from app.publication_queue import vk_diagnostic_ipc
    from tools import catruler_vk_observer

    f = Composed(["blank", "valid"])
    with diag.collect(f.collector):
        assert (await f.adapter.save(1)).outcome is Outcome.OK
    raw = f.capsules[0]
    packet = diag.decode_capsule(raw)
    summary = diag.temp_operator_summary(packet.records[-1])["temp_v5"]
    assert summary["decision"] == "TEMP_BLANK" and summary["photo"] == "BLANK"
    assert summary["format"] == "JPEG_SDK_BINARY" and summary["body_complete"]
    assert _CANARY not in json.dumps(summary)
    peer = object()
    monkeypatch.setattr(catruler_vk_observer, "receive", lambda _: (raw, peer))

    class NoDB:
        def execute(self, *a):
            raise AssertionError("V5 must not enter IPC observer")

    assert not catruler_vk_observer.store_one(
        None, NoDB(), peer_allowed=lambda p: p is peer
    )
    monkeypatch.setattr(vk_diagnostic_ipc, "receive", lambda _: (raw, peer))
    handoff = vk_diagnostic_ipc.Handoff(None, None, f.collector.run)
    with pytest.raises(ValueError, match="DB-only"):
        handoff.forward(
            SimpleNamespace(occurrence=f.collector.occurrence, due=f.lease.due), peer
        )
    await f.bound.aclose()
