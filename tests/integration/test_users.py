from datetime import UTC, datetime

import pytest

from app.core.db.models.models import PlanEnum, User
from app.core.jwt import create_access_token
from app.services.model_availability_service import set_global_override


async def _create_user(
    db_session,
    *,
    telegram_id: int,
    text_model_key: str = "or_gemini",
    image_model_key: str = "pollen_flux",
) -> User:
    user = User(
        telegram_id=telegram_id,
        plan=PlanEnum.free,
        extended_free=False,
        api_password_hash=None,
        text_model_key=text_model_key,
        image_model_key=image_model_key,
        created_at=datetime.now(UTC).replace(tzinfo=None),
    )
    db_session.add(user)
    await db_session.commit()
    await db_session.refresh(user)
    return user


@pytest.mark.asyncio
async def test_get_me_returns_model_keys(client, db_session):
    user = await _create_user(
        db_session,
        telegram_id=5001,
        text_model_key="hf_qwen",
        image_model_key="hf_sd_spaces",
    )
    token = create_access_token(str(user.id))

    response = await client.get(
        "/users/me",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 200
    assert response.json()["text_model_key"] == "hf_qwen"
    assert response.json()["image_model_key"] == "hf_sd_spaces"


@pytest.mark.asyncio
async def test_patch_me_updates_model_keys(client, db_session):
    # This compatibility test requires available choices; keep default-policy
    # tests on the unmodified seed, and re-enable only these two selections.
    for kind, key in (("text", "hf_llama"), ("image", "pollen_turbo")):
        await set_global_override(
            db_session, kind=kind, model_key=key, enabled=True, reason=None
        )
    user = await _create_user(db_session, telegram_id=5002)
    token = create_access_token(str(user.id))

    response = await client.patch(
        "/users/me",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "text_model_key": "hf_llama",
            "image_model_key": "pollen_turbo",
        },
    )

    assert response.status_code == 200
    assert response.json()["text_model_key"] == "hf_llama"
    assert response.json()["image_model_key"] == "pollen_turbo"


@pytest.mark.asyncio
async def test_patch_me_returns_422_for_invalid_model_key(client, db_session):
    user = await _create_user(db_session, telegram_id=5003)
    token = create_access_token(str(user.id))

    response = await client.patch(
        "/users/me",
        headers={"Authorization": f"Bearer {token}"},
        json={"text_model_key": "invalid-model"},
    )

    assert response.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("payload_key", "payload_value"),
    [
        ("text_model_key", None),
        ("image_model_key", None),
    ],
)
async def test_patch_me_returns_422_for_null_fields(
    client, db_session, payload_key, payload_value
):
    user = await _create_user(db_session, telegram_id=5004)
    token = create_access_token(str(user.id))

    response = await client.patch(
        "/users/me",
        headers={"Authorization": f"Bearer {token}"},
        json={payload_key: payload_value},
    )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_patch_me_rejects_extended_free_field(client, db_session):
    user = await _create_user(db_session, telegram_id=5005)
    token = create_access_token(str(user.id))

    response = await client.patch(
        "/users/me",
        headers={"Authorization": f"Bearer {token}"},
        json={"extended_free": True},
    )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_get_models_returns_available_model_keys(client):
    response = await client.get("/models")

    assert response.status_code == 200
    assert response.json() == {
        "text_model_keys": ["or_gemma4_free"],
        "image_model_keys": ["pollen_flux"],
    }


@pytest.mark.asyncio
async def test_patch_seeded_disabled_selection_keeps_stored_preferences(
    client, db_session
):
    user = await _create_user(db_session, telegram_id=5006)
    token = create_access_token(str(user.id))
    response = await client.patch(
        "/users/me",
        headers={"Authorization": f"Bearer {token}"},
        json={"image_model_key": "hf_sd_spaces"},
    )
    assert response.status_code == 409
    assert response.json()["detail"] == {
        "code": "model_disabled",
        "kind": "image",
        "reason": "free_unverified",
    }
    await db_session.refresh(user)
    assert user.text_model_key == "or_gemini"
    assert user.image_model_key == "pollen_flux"
