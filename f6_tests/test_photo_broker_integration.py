"""Synthetic shared-photo reader and publication boundary checks."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs

import httpx
import pytest

from app.publication_queue.runtime import RoleBindings, Runtime, RuntimeSpec
from app.publication_queue.runtime_vk import VKRoleError, WallRead
from app.publication_queue.vk_worker import VKWorker

GROUP = 209710041
TOKEN = "synthetic-photographic-reader"


@pytest.mark.asyncio
@pytest.mark.parametrize("behavior", ["good", "rotated", "denied", "wrong_id"])
async def test_exact_wall_read_uses_only_read_method_and_current_source(behavior):
    state = {"current": True}

    async def transport(request):
        assert request.url.path == "/method/wall.getById"
        form = parse_qs(request.content.decode())
        assert form["posts"] == [f"-{GROUP}_193"]
        assert form["access_token"] == [TOKEN]
        if behavior == "denied":
            return httpx.Response(200, json={"error": {"error_code": 27}})
        if behavior == "rotated":
            state["current"] = False
        return httpx.Response(
            200,
            json={
                "response": [
                    {
                        "owner_id": -GROUP,
                        "id": 194 if behavior == "wrong_id" else 193,
                        "text": "safe fixture",
                    }
                ]
            },
        )

    wire = AsyncMock(side_effect=transport)
    read = WallRead(
        GROUP,
        TOKEN,
        lambda: httpx.MockTransport(wire),
        lambda: 5,
        current=lambda: state["current"],
    )
    with pytest.raises(VKRoleError):
        await read(-GROUP - 1, 193)
    wire.assert_not_awaited()
    if behavior == "good":
        await read.probe(193)
    else:
        with pytest.raises(VKRoleError):
            await read.probe(193)
    wire.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_attempt_binding_never_opens_photo_wire():
    lease = object()
    queue = SimpleNamespace(claim=AsyncMock(return_value=lease), reserve=AsyncMock())
    wire = Mock()
    bind = Mock(return_value=False)
    assert (
        await VKWorker(queue, wire, None, None).send_once(193, bind_photo=bind)
        == "upload_unknown"
    )
    bind.assert_called_once_with(lease)
    queue.reserve.assert_not_called()
    wire.assert_not_called()


@pytest.mark.asyncio
async def test_accepted_shared_child_does_not_open_any_privileged_role(monkeypatch):
    from app.publication_queue import runtime as mod

    now = datetime.now(UTC)
    spec = object.__new__(RuntimeSpec)
    for k, v in {
        "due": now - timedelta(seconds=5),
        "deadline": now + timedelta(seconds=60),
    }.items():
        object.__setattr__(spec, k, v)
    monkeypatch.setattr(RuntimeSpec, "valid", lambda self: True)
    monkeypatch.setattr(mod, "GenerationQueue", Mock(return_value=SimpleNamespace()))
    monkeypatch.setattr(
        mod, "VKQueue", Mock(side_effect=AssertionError("claim forbidden"))
    )
    effects = RoleBindings(*(AsyncMock() for _ in range(4)))
    runtime = Runtime(spec, None, None, effects, clock=lambda: now, shared_photo=True)
    runtime._preflight = AsyncMock()
    runtime._status = AsyncMock(
        return_value=SimpleNamespace(
            state="accepted", prepare_at=spec.prepare_at, deadline=spec.deadline
        )
    )
    assert await runtime._once() == "accepted_unverified"
    for role in vars(effects).values():
        role.assert_not_awaited()
