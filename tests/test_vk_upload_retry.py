import asyncio
import socket
from unittest.mock import AsyncMock

import httpx
import pytest

from app.core.services.posters.poster import Platform, VKAdapter


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unmocked dispatch")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", forbidden)


@pytest.mark.parametrize(
    ("statuses", "expected_uploads", "expected_saves", "expected_delays"),
    [
        ([500, 200], 2, 1, [1]),
        ([404, 200], 2, 1, [1]),
        ([404, 404, 404], 3, 0, [1, 3]),
        ([200], 1, 1, []),
        ([500, 502, 503], 3, 0, [1, 3]),
        ([401], 1, 0, []),
        ([403], 1, 0, []),
        ([405], 1, 0, []),
        ([429], 1, 0, []),
        ([0, 200], 2, 1, [1]),
    ],
)
def test_retry_only_upload_with_fresh_url(
    monkeypatch, statuses, expected_uploads, expected_saves, expected_delays
):
    statuses = iter(statuses)
    counters = {"grant": 0, "upload": 0, "save": 0}
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)

    def serve(request):
        path = request.url.path
        if path.endswith("getWallUploadServer"):
            counters["grant"] += 1
            url = f'https://upload.vk.com/photo/{counters["grant"]}'
            return httpx.Response(200, json={"response": {"upload_url": url}})
        if request.url.host == "upload.vk.com":
            counters["upload"] += 1
            assert path == f'/photo/{counters["upload"]}'
            status = next(statuses)
            if status == 0:
                return httpx.Response(200, text="temporary non-JSON response")
            if status != 200:
                return httpx.Response(status, text="failure")
            return httpx.Response(200, json={"photo": "p", "server": 1, "hash": "h"})
        assert path.endswith("saveWallPhoto")
        counters["save"] += 1
        return httpx.Response(200, json={"response": [{"owner_id": -1, "id": 2}]})

    async def run():
        adapter = VKAdapter(Platform("vk", "1", "community", "photo"))
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            return await adapter._upload_photo(client, b"jpg")

    if expected_uploads == 1 and not expected_saves:
        with pytest.raises(httpx.HTTPStatusError):
            asyncio.run(run())
    else:
        assert asyncio.run(run()) == ("photo-1_2" if expected_saves else None)
    assert counters == {
        "grant": expected_uploads,
        "upload": expected_uploads,
        "save": expected_saves,
    }
    assert [call.args[0] for call in sleep.await_args_list] == expected_delays


def test_upload_address_api_404_is_not_retried(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    calls = []

    def serve(request):
        calls.append(request.url.path)
        return httpx.Response(404, text="missing API route")

    async def run():
        adapter = VKAdapter(Platform("vk", "1", "community", "photo"))
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            return await adapter._upload_photo(client, b"jpg")

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(run())
    assert calls == ["/method/photos.getWallUploadServer"]
    sleep.assert_not_awaited()


@pytest.mark.parametrize("status", [404, 500])
def test_save_failure_is_not_replayed(monkeypatch, status):
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    calls = []

    def serve(request):
        calls.append(request.url.path)
        if request.url.path.endswith("getWallUploadServer"):
            return httpx.Response(
                200, json={"response": {"upload_url": "https://upload.vk.com/photo"}}
            )
        if request.url.host == "upload.vk.com":
            return httpx.Response(200, json={"photo": "p", "server": 1, "hash": "h"})
        return httpx.Response(status, text="failure")

    async def run():
        adapter = VKAdapter(Platform("vk", "1", "community", "photo"))
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            return await adapter._upload_photo(client, b"jpg")

    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(run())
    assert calls == [
        "/method/photos.getWallUploadServer",
        "/photo",
        "/method/photos.saveWallPhoto",
    ]
    sleep.assert_not_awaited()


@pytest.mark.parametrize("temporary_status", [404, 500])
def test_gallery_retries_second_frame_without_replaying_first_or_wall(
    monkeypatch, temporary_status
):
    monkeypatch.setattr(VKAdapter, "_timeout", lambda self: httpx.Timeout(5))
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    actual_client = httpx.AsyncClient
    grants, uploads, saves, posts = [], [], [], []

    def serve(request):
        path = request.url.path
        if path.endswith("getWallUploadServer"):
            grants.append(len(grants) + 1)
            url = f"https://upload.vk.com/photo/{grants[-1]}"
            return httpx.Response(200, json={"response": {"upload_url": url}})
        if request.url.host == "upload.vk.com":
            frame = next(i for i in range(4) if bytes([65 + i]) * 12 in request.content)
            uploads.append(frame)
            if uploads == [0, 1]:
                return httpx.Response(temporary_status, text="temporary upload failure")
            return httpx.Response(
                200, json={"photo": str(frame), "server": 1, "hash": "h"}
            )
        if path.endswith("saveWallPhoto"):
            from urllib.parse import parse_qs

            frame = int(parse_qs(request.content.decode())["photo"][0])
            saves.append(frame)
            return httpx.Response(
                200, json={"response": [{"owner_id": -1, "id": frame + 1}]}
            )
        assert path.endswith("wall.post")
        posts.append(request.content)
        return httpx.Response(200, json={"response": {"post_id": 42}})

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: actual_client(transport=httpx.MockTransport(serve), **kw),
    )
    adapter = VKAdapter(Platform("vk", "1", "community", "photo"))
    images = tuple(b"\xff\xd8\xff" + bytes([65 + i]) * 12 for i in range(4))
    result = asyncio.run(adapter.publish_gallery("caption", images, guid="a" * 32))
    assert result.success and result.post_id == "42"
    assert grants == [1, 2, 3, 4, 5]
    assert uploads == [0, 1, 1, 2, 3]
    assert saves == [0, 1, 2, 3]
    assert len(posts) == 1
    assert [call.args[0] for call in sleep.await_args_list] == [1, 1, 1, 1]


@pytest.mark.parametrize("resumable", [False, True])
def test_gallery_disables_env_proxy_and_does_not_follow_redirects(
    monkeypatch, resumable
):
    from unittest.mock import Mock

    monkeypatch.setattr(VKAdapter, "_timeout", lambda self: httpx.Timeout(5))

    actual_client = httpx.AsyncClient
    calls = []

    def serve(request):
        calls.append(str(request.url))
        assert request.url.path == "/method/wall.post"
        return httpx.Response(307, headers={"location": "https://redirect.invalid/"})

    def client_factory(**kwargs):
        assert kwargs["trust_env"] is False
        assert kwargs["follow_redirects"] is False
        assert isinstance(kwargs["timeout"], httpx.Timeout)
        return actual_client(transport=httpx.MockTransport(serve), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", client_factory)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    adapter = VKAdapter(Platform("vk", "1", "community", "photo"))
    images = tuple(b"\xff\xd8\xff" + bytes([65 + i]) * 12 for i in range(4))
    attachments = [f"photo-1_{i + 1}" for i in range(4)]
    if resumable:
        progress = Mock()
        progress.attachment = AsyncMock(side_effect=attachments)
        claim = Mock(return_value=True)
        result = asyncio.run(
            adapter.publish_resumable_gallery(
                "caption", images, guid="a" * 32, progress=progress, claim=claim
            )
        )
        assert result == {"status": "publication_outcome_unknown"}
        assert progress.attachment.await_count == 4
        claim.assert_called_once_with()
    else:
        adapter._upload_photo = AsyncMock(side_effect=attachments)
        result = asyncio.run(adapter.publish_gallery("caption", images, guid="a" * 32))
        assert not result.success and result.unknown_outcome
        assert adapter._upload_photo.await_count == 4
    assert calls == ["https://api.vk.com/method/wall.post"]


@pytest.mark.parametrize("vk_id", [False, True])
def test_legacy_wire_and_tolerant_results(monkeypatch, vk_id):
    from urllib.parse import parse_qsl

    from app.core.services.posters.poster import PublishResult

    base = "https://api.vk.ru/method/" if vk_id else "https://api.vk.com/method/"
    params = [("access_token", "photos"), ("v", "5.199"), ("group_id", "7")]
    upload = {"photo": "p", "server": 1, "hash": "h"}
    recorded = []
    replies = iter(
        [
            {"response": {"upload_url": "https://upload.vk.com/a"}},
            upload,
            {"response": [{"owner_id": 8, "id": 3, "access_key": "a-B_2"}, {}]},
            {"response": {"post_id": 9}, "error": {"error_code": 100}},
            {"response": {"post_id": 9}},
        ]
    )

    def serve(request):
        assert request.method == "POST"
        if request.url.host == "upload.vk.com":
            assert b'filename="image.png"' in request.content
            assert b"image/png" in request.content
            form = None
        else:
            form = parse_qsl(request.content.decode())
        recorded.append((str(request.url), form))
        return httpx.Response(200, json=next(replies))

    async def run():
        adapter = VKAdapter(Platform("vk", "7", "community", "photos", vk_id))
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(serve), trust_env=False
        ) as client:
            ref = await adapter._upload_photo(client, b"\x89PNG\r\n\x1a\nabc")
            assert ref == "photo8_3_a-B_2"
            result = await adapter._wall_post(client, "a b", ref, guid="a" * 32)
            assert result == PublishResult("vk", "7", False, error="VK error 100")
            assert await adapter._wall_post(client, "a b", None) == PublishResult(
                "vk", "7", True, "9", "https://vk.com/wall-7_9"
            )

    asyncio.run(run())
    wall = "https://api.vk.com/method/wall.post"
    common = [
        ("access_token", "community"),
        ("v", "5.199"),
        ("owner_id", "-7"),
        ("from_group", "1"),
        ("message", "a b"),
    ]
    assert recorded == [
        (base + "photos.getWallUploadServer", params),
        ("https://upload.vk.com/a", None),
        (
            base + "photos.saveWallPhoto",
            params + [("photo", "p"), ("server", "1"), ("hash", "h")],
        ),
        (wall, common + [("attachments", "photo8_3_a-B_2"), ("guid", "a" * 32)]),
        (wall, common),
    ]


@pytest.mark.parametrize("allowed", [False, True])
def test_legacy_save_claim_and_rejection(allowed):
    from app.core.services.posters.poster import VKPhotoSaveRejectedError

    events = []

    def claim():
        events.append("claim")
        return allowed

    def serve(request):
        events.append(request.url.path)
        if request.url.path.endswith("getWallUploadServer"):
            body = {"response": {"upload_url": "https://upload.vk.com/image"}}
        elif request.url.path == "/image":
            body = {"photo": "p", "server": 1, "hash": "h"}
        else:
            body = {"error": {"error_code": 100}}
        return httpx.Response(200, json=body)

    async def run():
        adapter = VKAdapter(Platform("vk", "7", "community", "photos"))
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(serve), trust_env=False
        ) as client:
            return await adapter._upload_photo(client, b"jpg", before_save=claim)

    expected = ["/method/photos.getWallUploadServer", "/image", "claim"]
    if allowed:
        with pytest.raises(VKPhotoSaveRejectedError) as rejection:
            asyncio.run(run())
        assert rejection.value.code == 100
        expected.append("/method/photos.saveWallPhoto")
    else:
        assert asyncio.run(run()) is None
    assert events == expected
