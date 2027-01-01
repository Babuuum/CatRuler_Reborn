"""Synthetic-wire tests of the empirically verified group album alternative."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime
from urllib.parse import parse_qs
from uuid import UUID

import httpx
import pytest

from app.core.services.posters.poster import Platform, VKAdapter
from app.core.services.posters.vk_auth import (
    VKAuthError,
    verify_photo_rights,
    verify_photo_rights_async,
)
from app.publication_queue import runtime_vk, vk_temp
from app.publication_queue.domain import Material
from app.publication_queue.photo_grant_candidate import Scope
from app.publication_queue.stock_ticket import MARKER
from app.publication_queue.vk_adapter import QueueVK
from app.publication_queue.vk_contract import (
    Attempt,
    Committed,
    KnownPost,
    PhotoRef,
    Saved,
)
from f6_tests.test_queue_supervisor import plans
from tools.catruler_queue_run import parse_spec

GROUP = 7
ALBUM = 23
IMAGES = tuple(b"\xff\xd8\xff" + bytes([i]) * 12 for i in range(1, 5))
ATTEMPT = Attempt(UUID(int=3), GROUP, Material(IMAGES, "synthetic caption"))


def descriptor(spec):
    return {
        k: str(v) if k in {"owner", "channel", "occurrence", "due", "deadline"} else v
        for k, v in spec.protected_fields().items()
    }


def test_legacy_and_album_plan_binding():
    original = plans(datetime.now(UTC), "catruler_queue_worker")[0].control
    base = replace(
        original,
        stock_version=MARKER,
        identity_policy_version=1,
        identity_source_tree="a" * 40,
    )
    assert base.valid() and "photo_album_id" not in base.protected_fields()
    assert parse_spec(descriptor(base)) == base
    album = replace(base, photo_album_id=ALBUM)
    assert album.valid() and parse_spec(descriptor(album)) == album
    assert album.plan_hash() != base.plan_hash()
    assert replace(album, photo_album_id=ALBUM + 1).plan_hash() != album.plan_hash()
    assert not replace(album, stock_version=None).valid()
    for value in (None, False, 0, -1, "23", 2**63):
        data = descriptor(base) | {"photo_album_id": value}
        with pytest.raises(ValueError):
            parse_spec(data)


@pytest.mark.parametrize(
    "data", ["", "[]", "not JSON", "[null]", '[{"x":1},{"x":2}]', '[{"x":1,"x":2}]']
)
def test_album_invalid_media_list_never_authorizes_save(data):
    _, body, _ = vk_temp.parse_temp(
        json.dumps(dict(photos_list=data, server=1, hash="h")).encode(), album=True
    )
    assert body is None


def test_album_actual_temp_response_field_binding():
    payload = '[{"synthetic":1}]'
    data = dict(photos_list=payload, server="1", hash="h")
    fields, normalized, _ = vk_temp.parse_temp(json.dumps(data).encode(), album=True)
    assert fields == (1, 7, 1, 2, 1) and normalized == dict(
        photo=payload, server=1, hash="h"
    )
    assert vk_temp.parse_temp(json.dumps(data).encode())[1] is None
    assert (
        vk_temp.parse_temp(json.dumps(data | {"photo": "p"}).encode(), album=True)[1]
        is None
    )
    assert (
        vk_temp.parse_temp(json.dumps(data | {"error_code": 5}).encode(), album=True)[1]
        is None
    )


def test_album_exact_multipart_field_and_mime():
    async def scenario():
        image = IMAGES[0]
        req = httpx.Request(
            "POST",
            "https://upload.vk.com/synthetic",
            files=vk_temp.strict_files(image, album=True),
        )
        assert await vk_temp.multipart_format(req, image, album=True) == 1
        assert await vk_temp.multipart_format(req, image) == 0
        wrong = httpx.Request(
            "POST", "https://upload.vk.com/synthetic", files=vk_temp.strict_files(image)
        )
        assert await vk_temp.multipart_format(wrong, image, album=True) == 0

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "grant_album",
        "grant_user",
        "grant_user_missing",
        "save_owner",
        "save_album",
        "temp_shape",
    ],
)
def test_single_durable_album_path(fault):
    async def scenario():
        calls = []
        intents = []
        count = 0

        async def serve(req):
            nonlocal count
            method = req.url.path.split("/")[-1]
            if req.url.host == "upload.vk.com":
                calls.append("upload")
                assert b'name="file1"' in await req.aread()
                assert b"Content-Type: image/jpeg" in req.content
                return httpx.Response(
                    200,
                    json=dict(
                        photos_list=(
                            "[]" if fault == "temp_shape" else '[{"fixture":1}]'
                        ),
                        server=1,
                        hash="h",
                    ),
                )
            form = parse_qs(req.content.decode())
            calls.append(method)
            if method == "photos.getUploadServer":
                assert form["group_id"] == [str(GROUP)] and form["album_id"] == [
                    str(ALBUM)
                ]
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "album_id": 24 if fault == "grant_album" else ALBUM,
                            **(
                                {}
                                if fault == "grant_user_missing"
                                else {"user_id": 9 if fault == "grant_user" else 8}
                            ),
                            "upload_url": f"https://upload.vk.com/{len(calls)}",
                        }
                    },
                )
            if method == "photos.save":
                count += 1
                assert (
                    form["album_id"] == [str(ALBUM)]
                    and form["group_id"] == [str(GROUP)]
                    and form["photos_list"] == ['[{"fixture":1}]']
                    and "photo" not in form
                )
                return httpx.Response(
                    200,
                    json={
                        "response": [
                            dict(
                                owner_id=8 if fault == "save_owner" else -GROUP,
                                id=100 + count,
                                album_id=24 if fault == "save_album" else ALBUM,
                            )
                        ]
                    },
                )
            assert method == "wall.post"
            assert form["attachments"] == [
                ",".join(f"photo-{GROUP}_{100+i}" for i in range(1, 5))
            ]
            return httpx.Response(200, json={"response": {"post_id": 91}})

        async def commit(intent):
            intents.append(intent)
            return Committed(intent)

        wire = VKAdapter(
            Platform(
                "vk", str(GROUP), "synthetic-wall", "synthetic-photo", True, ALBUM
            ),
            30,
        )
        transport = runtime_vk.BoundVKTransport(
            GROUP,
            "synthetic-photo",
            "synthetic-wall",
            lambda: httpx.MockTransport(serve),
            lambda: True,
            album_id=ALBUM,
            photo_account="8",
        )
        q = QueueVK(ATTEMPT, wire, transport, commit)
        try:
            first = await q.save(1)
            if fault is not None:
                assert first.value is None
                assert "wall.post" not in calls
                assert calls.count("photos.save") <= 1
                if fault in {"grant_album", "grant_user", "grant_user_missing"}:
                    assert calls == ["photos.getUploadServer"]
                return
            saved = [first.value] + [(await q.save(i)).value for i in range(2, 5)]
            assert all(type(item) is Saved for item in saved)
            wall = await q.wall(tuple(saved))
            assert type(wall.value) is KnownPost
            assert wall.value.refs == tuple(
                PhotoRef(-GROUP, 100 + i) for i in range(1, 5)
            )
            assert calls == ["photos.getUploadServer", "upload", "photos.save"] * 4 + [
                "wall.post"
            ]
            assert [x.stage for x in intents] == ["temp", "save"] * 4 + ["wall"]
            assert (await q.wall(tuple(saved))).value is None
            assert calls.count("wall.post") == 1
        finally:
            await transport.aclose()

    asyncio.run(scenario())


@pytest.mark.parametrize("bad", [False, True])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_album_ownership_preflight(bad, asynchronous):
    calls = []

    def respond(req):
        method = req.url.path.split("/")[-1]
        calls.append(method)
        form = parse_qs(req.content.decode())
        if method == "users.get":
            return httpx.Response(200, json={"response": [{"id": 8}]})
        if method == "photos.getAlbums":
            assert form["owner_id"] == ["-7"] and form["album_ids"] == ["23"]
            return httpx.Response(
                200,
                json={
                    "response": {
                        "count": 1,
                        "items": [{"id": 23, "owner_id": 8 if bad else -7}],
                    }
                },
            )
        assert (
            method == "photos.getUploadServer"
            and form["group_id"] == ["7"]
            and form["album_id"] == ["23"]
        )
        return httpx.Response(
            200,
            json={
                "response": {
                    "album_id": 23,
                    "user_id": 8,
                    "group_id": 7,
                    "upload_url": "https://upload.vk.com/fixture",
                }
            },
        )

    async def verify_async():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            await verify_photo_rights_async(client, "synthetic", "8", "7", album_id=23)

    def verify():
        if asynchronous:
            asyncio.run(verify_async())
        else:
            with httpx.Client(transport=httpx.MockTransport(respond)) as client:
                verify_photo_rights(client, "synthetic", "8", "7", album_id=23)

    if bad:
        with pytest.raises(VKAuthError):
            verify()
        assert calls == ["users.get", "photos.getAlbums"]
    else:
        verify()
        assert calls == ["users.get", "photos.getAlbums", "photos.getUploadServer"]


@pytest.mark.parametrize("album_id", [None, 23])
def test_runtime_photo_verifier_cancellation_closes_response_and_transport(album_id):
    """Cancellation of the actual worker verifier must not wait on a thread."""

    class SlowBody(httpx.AsyncByteStream):
        def __init__(self):
            self.entered = asyncio.Event()
            self.closed = False

        async def __aiter__(self):
            self.entered.set()
            await asyncio.Event().wait()
            yield b"unreachable"

        async def aclose(self):
            self.closed = True

    class Transport(httpx.AsyncBaseTransport):
        def __init__(self):
            self.body = SlowBody()
            self.closed = False
            self.calls = []

        async def handle_async_request(self, request):
            self.calls.append(request.url.path)
            return httpx.Response(200, stream=self.body)

        async def aclose(self):
            self.closed = True

    async def scenario():
        wire = Transport()
        scope = Scope("8", 7, "fixture", "photo")
        task = asyncio.create_task(
            runtime_vk.VKPhotoVerifier(lambda: wire, album_id=album_id)(
                scope, "synthetic"
            )
        )
        await asyncio.wait_for(wire.body.entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        assert wire.body.closed and wire.closed
        assert wire.calls == ["/method/users.get"]

    asyncio.run(scenario())


def test_measured_cold_auth_chain_has_margin_without_loosening_rights():
    """The seven real-profile preflight calls took >10s; do not model them as free."""
    from datetime import timedelta
    from time import time
    from types import SimpleNamespace

    from app.publication_queue.runtime import Runtime
    from app.publication_queue.stock_timing import (
        AUTH_COMMUNITY_SECONDS,
        AUTH_PROCESS_SECONDS,
        AUTH_WORK_SECONDS,
        CLAIM_WINDOW,
        LEAD,
    )
    from f6_tests.test_marked_stock_scheduler import stock_spec

    async def scenario(near_cutoff):
        spec = replace(
            stock_spec(datetime.now(UTC) + timedelta(seconds=LEAD - 1)),
            photo_album_id=ALBUM,
        )
        events = []
        photo = runtime_vk.PhotoRole(
            spec.photo_source,
            "p" * 24,
            lambda: True,
            Scope(spec.photo_account, spec.group, str(spec.channel), spec.photo_source),
        )
        wall = runtime_vk.RoleSecret(spec.wall_source, "w" * 24)
        reader = runtime_vk.VerifiedReadRole(
            spec.reader_source, photo.secret, spec.group, 193, int(time()) + 600
        )

        async def preflight():
            events.append("preflight")
            await asyncio.sleep(1.5 if not near_cutoff else 0.1)

        async def photo_role():
            await preflight()
            events.append("photo")
            return photo

        async def reader_role(candidate):
            assert candidate is photo
            await preflight()
            events.append("reader")
            await preflight()
            return reader

        async def community_role():
            await preflight()
            events.append("community")
            return wall

        def wire(request):
            assert request.method == "POST"
            form = parse_qs(request.content.decode())
            assert form["access_token"] == [wall.secret]
            method = request.url.path.rsplit("/", 1)[-1]
            events.append(method)
            if method == "groups.getById":
                return httpx.Response(
                    200, json={"response": {"groups": [{"id": GROUP}]}}
                )
            assert method == "groups.getTokenPermissions"
            return httpx.Response(
                200,
                json={
                    "response": {
                        "mask": 1,
                        "permissions": [{"name": "wall", "setting": 1}],
                    }
                },
            )

        rt = Runtime(
            spec,
            None,
            None,
            SimpleNamespace(
                photo=photo_role, reader=reader_role, community=community_role
            ),
            transport_factory=lambda: httpx.MockTransport(wire),
            clock=(
                (lambda: spec.prepare_at + timedelta(seconds=CLAIM_WINDOW - 0.02))
                if near_cutoff
                else (lambda: datetime.now(UTC))
            ),
            shared_photo=True,
        )
        rt._preflight = preflight
        result = await rt.auth_preflight()
        if near_cutoff:
            assert result == "auth_unresolved"
            assert events == ["preflight"]
        else:
            assert result == "auth_ok"
            assert events.count("preflight") == 7
            assert events == [
                "preflight",
                "preflight",
                "photo",
                "preflight",
                "reader",
                "preflight",
                "preflight",
                "community",
                "groups.getById",
                "groups.getTokenPermissions",
                "preflight",
                "community",
                "preflight",
            ]

    assert AUTH_COMMUNITY_SECONDS == 10
    assert 10.66 < AUTH_WORK_SECONDS < AUTH_PROCESS_SECONDS < CLAIM_WINDOW < LEAD
    asyncio.run(scenario(False))
    asyncio.run(scenario(True))


def test_album_delivery_normalization_bounds_and_actual_multipart():
    from io import BytesIO
    from random import Random

    from PIL import Image

    from app.publication_queue.domain import ALBUM_FRAME_LIMIT, FRAME_LIMIT
    from app.publication_queue.generation_adapter import (
        ImagePayloadError,
        album_delivery_frame,
        image_fingerprint,
    )

    def frame(seed, quality, size):
        with Image.frombytes(
            "RGB", (size, size), Random(seed).randbytes(size * size * 3)
        ) as im:
            output = BytesIO()
            im.save(output, "JPEG", quality=quality)
            return output.getvalue()

    original = frame(17, 90, 1024)
    other = frame(19, 90, 1024)
    assert ALBUM_FRAME_LIMIT < len(original) <= FRAME_LIMIT
    small = frame(21, 80, 128)
    assert album_delivery_frame(small) == small
    first = album_delivery_frame(original)
    second = album_delivery_frame(other)
    assert 0 < len(first) <= ALBUM_FRAME_LIMIT
    assert 0 < len(second) <= ALBUM_FRAME_LIMIT
    assert first == album_delivery_frame(original)
    assert image_fingerprint(first) != image_fingerprint(second)
    with Image.open(BytesIO(first)) as im:
        im.load()
        assert im.format == "JPEG" and im.width == im.height
        assert im.width >= 800
    with pytest.raises(ImagePayloadError):
        album_delivery_frame(original[:-2])
    with pytest.raises(ValueError):
        vk_temp.strict_files(original, album=True)
    # Legacy wall path remains backward compatible with existing frames.
    assert vk_temp.strict_files(original)

    async def exact():
        url = "https://upload.vk.com/synthetic"
        req = httpx.Request("POST", url, files=vk_temp.strict_files(first, album=True))
        assert await vk_temp.multipart_format(req, first, album=True) == 1
        bad = httpx.Request(
            "POST", url, files={"file1": ("image.jpg", original, "image/jpeg")}
        )
        assert await vk_temp.multipart_format(bad, original, album=True) == 0

    asyncio.run(exact())
