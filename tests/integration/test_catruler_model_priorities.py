"""Disposable PostgreSQL exercises migration and channel-scoped replacement."""

import asyncio
import os
import sys
from uuid import uuid4

import pytest

from app.core.db.models.models import Channel, PlatformEnum, User
from app.services.catruler_model_priority import (
    get_model_priorities,
    replace_model_priorities,
)


@pytest.mark.asyncio
async def test_ranked_rows_replace_clear_and_preserve_preferences(
    session_maker, postgres_database
):
    async with session_maker() as db:
        user = User(
            telegram_id=101, text_model_key="or_gemini", image_model_key="pollen_turbo"
        )
        db.add(user)
        await db.flush()
        target, other = (
            Channel(user_id=user.id, platform=PlatformEnum.vk, name=name)
            for name in ("target", "other")
        )
        db.add_all((target, other))
        await db.commit()
        target_id, other_id, owner_id = target.id, other.id, user.id
        assert await get_model_priorities(db, target_id) == {"text": (), "image": ()}
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.cli.catruler_model_priority",
        "--channel",
        str(target_id),
        "--owner",
        str(owner_id),
        "--text",
        "or_gemma4_free",
        "cf_glm_flash",
        "or_gemini",
        "--image",
        "cf_flux_klein",
        "pollen_flux",
        env={**os.environ, "CATRULER_OPERATOR_DATABASE_URL": postgres_database},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, _ = await asyncio.wait_for(process.communicate(), timeout=10)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert process.returncode == 0
    assert stdout.strip() == b"CatRuler model priorities updated."
    async with session_maker() as db:
        expected = {
            "text": ("or_gemma4_free", "cf_glm_flash", "or_gemini"),
            "image": ("cf_flux_klein", "pollen_flux"),
        }
        assert await get_model_priorities(db, target_id) == expected
        with pytest.raises(ValueError):
            await replace_model_priorities(
                db, channel_id=target_id, owner_id=uuid4(), text=(), image=()
            )
        assert await get_model_priorities(db, target_id) == expected
        assert await get_model_priorities(db, other_id) == {"text": (), "image": ()}
        await replace_model_priorities(
            db, channel_id=target_id, owner_id=owner_id, text=(), image=()
        )
        assert await get_model_priorities(db, target_id) == {"text": (), "image": ()}
        user = await db.get(User, owner_id)
        assert user.text_model_key == "or_gemini"
        assert user.image_model_key == "pollen_turbo"
