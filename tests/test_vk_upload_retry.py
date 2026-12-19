import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from app.core.services.posters.poster import Platform, VKAdapter


@pytest.mark.parametrize(
    ("statuses", "expected_uploads", "expected_saves", "expected_delays"),
    [
        ([500, 200], 2, 1, [1]),
        ([200], 1, 1, []),
        ([500, 502, 503], 3, 0, [1, 3]),
        ([403], 1, 0, []),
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


def test_save_failure_is_not_replayed(monkeypatch):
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
        return httpx.Response(500, text="failure")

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


def test_gallery_retries_second_frame_without_replaying_first_or_wall(monkeypatch):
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
                return httpx.Response(500, text="gateway error")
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
