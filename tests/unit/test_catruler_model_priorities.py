from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from app.services import catruler_model_priority as service


@pytest.mark.parametrize(
    "kind,keys",
    [
        ("text", ("or_gemma4_free", "or_gemma4_free")),
        ("image", ("or_gemma4_free",)),
        ("image", ("pollen_flux", "cf_flux_klein", "cf_flux_schnell", "pollen_turbo")),
        ("video", ()),
    ],
)
def test_invalid_chains(kind, keys):
    with pytest.raises(ValueError):
        service.validate_chain(kind, keys)


@pytest.mark.asyncio
async def test_empty_chains_preserve_fallback_contract(monkeypatch):
    monkeypatch.setattr(
        service.catruler_model_priority_repo,
        "get_ranked_rows",
        AsyncMock(return_value=[]),
    )
    assert await service.get_model_priorities(AsyncMock(), uuid4()) == {
        "text": (),
        "image": (),
    }


@pytest.mark.asyncio
async def test_invalid_stored_gap_fails_closed(monkeypatch):
    monkeypatch.setattr(
        service.catruler_model_priority_repo,
        "get_ranked_rows",
        AsyncMock(return_value=[("image", 2, "pollen_flux")]),
    )
    with pytest.raises(ValueError):
        await service.get_model_priorities(AsyncMock(), uuid4())


@pytest.mark.asyncio
async def test_wrong_owner_rolls_back(monkeypatch):
    db = AsyncMock()
    monkeypatch.setattr(
        service.catruler_model_priority_repo,
        "replace_ranked_rows",
        AsyncMock(return_value=False),
    )
    with pytest.raises(ValueError):
        await service.replace_model_priorities(
            db, channel_id=uuid4(), owner_id=uuid4(), text=(), image=()
        )
    db.rollback.assert_awaited_once()
    db.commit.assert_not_awaited()
