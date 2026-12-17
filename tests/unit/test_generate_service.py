from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.services import generate_service


@pytest.mark.asyncio
async def test_generation_requires_channel():
    with pytest.raises(HTTPException) as exc_info:
        await generate_service._ensure_channel_access(object(), uuid4(), None)

    assert exc_info.value.status_code == 422


@pytest.mark.asyncio
async def test_generate_text_uses_user_model_keys(mocker):
    mocker.patch.object(generate_service.model_availability_service, "ensure_enabled")
    db = object()
    user_id = uuid4()
    fake_generator = mocker.AsyncMock()
    fake_generator.generate_text.return_value = ("hello", "hugging_face")

    generator_cls = mocker.patch.object(
        generate_service,
        "PostGenerator",
        return_value=fake_generator,
    )
    mocker.patch.object(generate_service, "_ensure_channel_access", mocker.AsyncMock())
    mocker.patch.object(
        generate_service,
        "_reserve_generation",
        mocker.AsyncMock(return_value=uuid4()),
    )
    mocker.patch.object(generate_service, "_finalize_generation", mocker.AsyncMock())
    mocker.patch.object(
        generate_service.user_repo,
        "get_by_id",
        return_value=SimpleNamespace(
            text_model_key="hf_qwen",
            image_model_key="hf_sd_spaces",
        ),
    )

    result = await generate_service.generate_text(db, user_id, "prompt")

    generator_cls.assert_called_once_with(
        generate_service.get_settings(),
        text_model="hf_qwen",
        image_model="hf_sd_spaces",
    )
    assert result.text == "hello"
    assert result.provider_used == "hugging_face"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["text", "image"])
async def test_invalid_selection_is_not_substituted(mocker, kind):
    user = SimpleNamespace(text_model_key="or_gemini", image_model_key="pollen_flux")
    setattr(user, f"{kind}_model_key", "invalid-private-value")
    mocker.patch.object(generate_service.user_repo, "get_by_id", return_value=user)
    generator_cls = mocker.patch.object(generate_service, "PostGenerator")
    with pytest.raises(HTTPException) as error:
        await generate_service._build_generator(object(), uuid4())
    assert error.value.status_code == 422
    assert error.value.detail == {"code": "invalid_model_selection", "kind": kind}
    generator_cls.assert_not_called()
