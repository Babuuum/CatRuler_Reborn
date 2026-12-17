from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from sqlalchemy.exc import OperationalError

from app.api.dependencies.db import get_db
from app.api.routes import models as model_routes
from app.cli import model_availability as cli
from app.core.generation_models import (
    EXPLICIT_ENABLE_MODEL_KEYS,
    get_available_model_keys,
)
from app.schemas.user import UserUpdate
from app.services import generate_service, user_service
from app.services import model_availability_service as policy


def override(kind="text", key="or_gemini", reason="maintenance"):
    return SimpleNamespace(kind=kind, model_key=key, enabled=False, reason=reason)


@pytest.mark.asyncio
async def test_empty_policy_preserves_order_and_disabled_catalog_filters(mocker):
    lookup = mocker.patch.object(
        policy.model_availability_repo, "get_overrides", return_value=[]
    )
    expected = {
        kind: [k for k in keys if k not in EXPLICIT_ENABLE_MODEL_KEYS]
        for kind, keys in get_available_model_keys().items()
    }
    assert await policy.get_catalog(object()) == expected
    lookup.return_value = [override(), override("image", "pollen_turbo")]
    catalog = await policy.get_catalog(object())
    assert catalog["text_model_keys"] == [
        k
        for k in get_available_model_keys()["text_model_keys"]
        if k != "or_gemini" and k not in EXPLICIT_ENABLE_MODEL_KEYS
    ]
    assert catalog["image_model_keys"] == [
        k
        for k in get_available_model_keys()["image_model_keys"]
        if k != "pollen_turbo" and k not in EXPLICIT_ENABLE_MODEL_KEYS
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,key", [("text", "or_gemini"), ("image", "pollen_flux")])
async def test_patch_rejected_before_any_write(mocker, kind, key):
    mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        return_value=[override(kind, key)],
    )
    update = mocker.patch.object(user_service.user_repo, "update")
    with pytest.raises(HTTPException) as error:
        await user_service.update_me(
            object(), uuid4(), UserUpdate(**{f"{kind}_model_key": key})
        )
    assert error.value.status_code == 409
    assert error.value.detail == {
        "code": "model_disabled",
        "kind": kind,
        "reason": "maintenance",
    }
    update.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method,kinds,disabled_kind",
    [
        ("generate_text", {"text"}, "text"),
        ("generate_image", {"image"}, "image"),
        ("generate_text_image", {"text", "image"}, "text"),
        ("generate_text_image", {"text", "image"}, "image"),
    ],
)
async def test_generation_denied_before_quota_constructor_or_probe(
    mocker, method, kinds, disabled_kind
):
    keys = {"text": "or_gemini", "image": "pollen_flux"}
    user = SimpleNamespace(text_model_key=keys["text"], image_model_key=keys["image"])
    mocker.patch.object(generate_service.user_repo, "get_by_id", return_value=user)
    mocker.patch.object(generate_service, "_ensure_channel_access", AsyncMock())
    lookup = mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        return_value=[override(disabled_kind, keys[disabled_kind])],
    )
    reserve = mocker.patch.object(generate_service, "_reserve_generation")
    constructor = mocker.patch.object(generate_service, "PostGenerator")
    upload = mocker.patch.object(generate_service, "_upload_generated_image")
    args = [object(), uuid4()]
    if method != "provider_status":
        args.append("prompt")
    if method == "generate_text_image":
        args.append("image prompt")
    with pytest.raises(HTTPException) as error:
        await getattr(generate_service, method)(*args)
    assert error.value.status_code == 409
    assert set(lookup.await_args.args[1]) == kinds
    reserve.assert_not_called()
    constructor.assert_not_called()
    upload.assert_not_called()
    assert user.text_model_key == "or_gemini" and user.image_model_key == "pollen_flux"


@pytest.mark.asyncio
async def test_pair_observes_disable_before_image(mocker):
    user = SimpleNamespace(text_model_key="or_gemini", image_model_key="pollen_flux")
    mocker.patch.object(generate_service.user_repo, "get_by_id", return_value=user)
    mocker.patch.object(generate_service, "_ensure_channel_access", AsyncMock())
    mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        side_effect=[[], [override("image", "pollen_flux")]],
    )
    fake = SimpleNamespace(
        selected_models=lambda: [
            (False, "or_gemini", None),
            (True, "pollen_flux", None),
        ],
        preflight_pair=AsyncMock(),
        generate_text=AsyncMock(return_value=("text", "provider")),
        generate_image=AsyncMock(),
    )
    mocker.patch.object(generate_service, "PostGenerator", return_value=fake)
    operation = uuid4()
    mocker.patch.object(generate_service, "_reserve_generation", return_value=operation)
    finalize = mocker.patch.object(generate_service, "_finalize_generation")
    db = object()
    with pytest.raises(HTTPException) as error:
        await generate_service.generate_text_image(db, uuid4(), "text", "image")
    assert error.value.status_code == 409
    fake.generate_text.assert_awaited_once()
    fake.generate_image.assert_not_awaited()
    finalize.assert_awaited_once_with(db, operation, consumed=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ["catalog", "patch", "generation", "status"])
async def test_database_failure_is_closed_and_redacted(mocker, boundary, caplog):
    sentinel = "PRIVATE-DB-SENTINEL"
    mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        side_effect=OperationalError(sentinel, {}, Exception(sentinel)),
    )
    mocker.patch.object(
        generate_service.user_repo,
        "get_by_id",
        return_value=SimpleNamespace(
            text_model_key="or_gemini", image_model_key="pollen_flux"
        ),
    )
    mocker.patch.object(generate_service, "_ensure_channel_access", AsyncMock())
    constructor = mocker.patch.object(generate_service, "PostGenerator")
    reserve = mocker.patch.object(generate_service, "_reserve_generation")
    update = mocker.patch.object(user_service.user_repo, "update")
    db, uid = object(), uuid4()
    calls = {
        "catalog": lambda: policy.get_catalog(db),
        "patch": lambda: user_service.update_me(
            db, uid, UserUpdate(text_model_key="or_gemini")
        ),
        "generation": lambda: generate_service.generate_text(db, uid, "prompt"),
        "status": lambda: generate_service.provider_status(db, uid),
    }
    with pytest.raises(HTTPException) as error:
        await calls[boundary]()
    assert error.value.status_code == 503
    assert error.value.detail == {"code": "model_availability_unavailable"}
    assert sentinel not in str(error.value) + caplog.text
    constructor.assert_not_called()
    reserve.assert_not_called()
    update.assert_not_called()


@pytest.mark.asyncio
async def test_catalog_route_read_only_and_error_contract(mocker):
    app = FastAPI()
    app.include_router(model_routes.router)
    app.dependency_overrides[get_db] = lambda: object()
    mocker.patch.object(
        policy.model_availability_repo, "get_overrides", return_value=[override()]
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        result = await client.get("/models")
        assert (
            result.status_code == 200
            and "or_gemini" not in result.json()["text_model_keys"]
        )
        for verb in ("post", "patch", "put", "delete"):
            response = await getattr(client, verb)(
                "/models", headers={"X-Admin": "true"}
            )
            assert response.status_code == 405


@pytest.mark.parametrize(
    "kind,key,enabled,reason",
    [
        ("audio", "or_gemini", False, "maintenance"),
        ("text", "x" * 100, False, "maintenance"),
        ("image", "or_gemini", False, "maintenance"),
        ("text", "or_gemini", False, "private incident"),
        ("text", "or_gemini", False, None),
        ("text", "or_gemini", True, "maintenance"),
    ],
)
@pytest.mark.asyncio
async def test_invalid_override_never_writes(kind, key, enabled, reason):
    db = SimpleNamespace(execute=AsyncMock(), commit=AsyncMock(), rollback=AsyncMock())
    with pytest.raises(ValueError):
        await policy.set_global_override(
            db, kind=kind, model_key=key, enabled=enabled, reason=reason
        )
    db.execute.assert_not_awaited()
    db.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_operator_commit_and_rollback(mocker):
    write = mocker.patch.object(policy.model_availability_repo, "set_override")
    db = SimpleNamespace(commit=AsyncMock(), rollback=AsyncMock())
    await policy.set_global_override(
        db, kind="text", model_key="or_gemini", enabled=True, reason=None
    )
    db.commit.assert_awaited_once()
    write.side_effect = RuntimeError("synthetic failure")
    with pytest.raises(RuntimeError):
        await policy.set_global_override(
            db, kind="text", model_key="or_gemini", enabled=False, reason="unavailable"
        )
    db.rollback.assert_awaited_once()


@pytest.mark.parametrize(
    "args",
    [
        ["--global", "disable", "text", "unknown", "--reason", "maintenance"],
        ["--global", "disable", "text", "or_gemini"],
        ["--global", "enable", "text", "or_gemini", "--reason", "maintenance"],
        ["disable", "text", "or_gemini", "--reason", "maintenance"],
    ],
)
def test_invalid_cli_never_connects(monkeypatch, args):
    create = Mock(side_effect=AssertionError("must not connect"))
    monkeypatch.setattr(cli, "create_async_engine", create)
    try:
        assert cli.main(args) == 2
    except SystemExit as error:
        assert error.code == 2
    create.assert_not_called()


def test_cli_requires_explicit_target_and_redacts_failure(monkeypatch, capsys):
    args = ["--global", "enable", "text", "or_gemini"]
    monkeypatch.delenv("CATRULER_OPERATOR_DATABASE_URL", raising=False)
    apply = AsyncMock()
    monkeypatch.setattr(cli, "_apply", apply)
    assert cli.main(args) == 2
    apply.assert_not_awaited()
    monkeypatch.setenv(
        "CATRULER_OPERATOR_DATABASE_URL",
        "postgresql+asyncpg://operator:PRIVATE@synthetic.invalid/disposable",
    )
    apply.side_effect = RuntimeError("PRIVATE")
    assert cli.main(args) == 1
    captured = capsys.readouterr()
    assert "PRIVATE" not in captured.out + captured.err
    apply.side_effect = None
    assert cli.main(args) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["text", "image"])
async def test_single_kind_allows_unrelated_disabled_model(mocker, kind):
    user = SimpleNamespace(text_model_key="or_gemini", image_model_key="pollen_flux")
    mocker.patch.object(generate_service.user_repo, "get_by_id", return_value=user)
    other = "image" if kind == "text" else "text"
    key = getattr(user, f"{other}_model_key")
    lookup = mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        return_value=[override(other, key)],
    )
    constructor = mocker.patch.object(generate_service, "PostGenerator")
    await generate_service._build_generator(object(), uuid4(), kinds=(kind,))
    assert lookup.await_args.args[1] == {kind: [getattr(user, f"{kind}_model_key")]}
    constructor.assert_called_once()


@pytest.mark.asyncio
async def test_pair_preference_update_checks_all_before_mutation(mocker):
    lookup = mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        return_value=[override("image", "pollen_turbo", "unavailable")],
    )
    update = mocker.patch.object(user_service.user_repo, "update")
    with pytest.raises(HTTPException):
        await user_service.update_me(
            object(),
            uuid4(),
            UserUpdate(text_model_key="hf_qwen", image_model_key="pollen_turbo"),
        )
    assert lookup.await_args.args[1] == {"text": ["hf_qwen"], "image": ["pollen_turbo"]}
    update.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error_type", [ConnectionRefusedError, TimeoutError, RuntimeError]
)
async def test_connection_errors_are_sanitized(mocker, error_type):
    mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        side_effect=error_type("PRIVATE"),
    )
    with pytest.raises(HTTPException) as error:
        await policy.get_catalog(object())
    assert error.value.detail == {"code": "model_availability_unavailable"}


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,key", [("text", "or_gemini"), ("image", "pollen_flux")])
async def test_bot_stale_selection_reports_failure_without_success(mocker, kind, key):
    from app.bot.handlers import profile

    callback = SimpleNamespace(
        data=f"profile:set_{kind}:{key}",
        from_user=SimpleNamespace(id=123),
        answer=AsyncMock(),
    )
    mocker.patch.object(profile, "get_or_refresh_token", return_value="synthetic-token")
    mocker.patch.object(
        profile,
        "update_profile",
        side_effect=profile.BotAPIError(
            message="model_disabled: maintenance", status_code=409
        ),
    )
    refresh = mocker.patch.object(profile, "_edit_profile")
    await getattr(profile, f"profile_set_{kind}_model_handler")(callback)
    refresh.assert_not_awaited()
    assert callback.answer.await_args.kwargs["show_alert"] is True


def test_bot_keyboard_uses_filtered_catalog():
    from app.bot.handlers.profile import _model_keyboard

    keyboard = _model_keyboard(
        model_keys=["hf_qwen"],
        current_key="or_gemini",
        labels={},
        callback_prefix="profile:set_text",
    )
    callbacks = [
        button.callback_data for row in keyboard.inline_keyboard for button in row
    ]
    assert "profile:set_text:hf_qwen" in callbacks
    assert "profile:set_text:or_gemini" not in callbacks


@pytest.mark.asyncio
async def test_pair_database_outage_keeps_safe_error_when_release_also_fails(
    mocker, caplog
):
    user = SimpleNamespace(text_model_key="or_gemini", image_model_key="pollen_flux")
    db = SimpleNamespace(rollback=AsyncMock())
    mocker.patch.object(generate_service.user_repo, "get_by_id", return_value=user)
    mocker.patch.object(generate_service, "_ensure_channel_access", AsyncMock())
    mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        side_effect=[[], ConnectionRefusedError("PRIVATE")],
    )
    fake = SimpleNamespace(
        selected_models=lambda: [
            (False, "or_gemini", None),
            (True, "pollen_flux", None),
        ],
        preflight_pair=AsyncMock(),
        generate_text=AsyncMock(return_value=("text", "provider")),
        generate_image=AsyncMock(),
    )
    mocker.patch.object(generate_service, "PostGenerator", return_value=fake)
    mocker.patch.object(generate_service, "_reserve_generation", return_value=uuid4())
    mocker.patch.object(
        generate_service,
        "_finalize_generation",
        side_effect=ConnectionRefusedError("PRIVATE"),
    )
    with pytest.raises(HTTPException) as error:
        await generate_service.generate_text_image(db, uuid4(), "text", "image")
    assert error.value.status_code == 503
    assert error.value.detail == {"code": "model_availability_unavailable"}
    db.rollback.assert_awaited_once()
    fake.generate_image.assert_not_awaited()
    assert "PRIVATE" not in caplog.text


@pytest.mark.asyncio
async def test_profile_http_policy_and_validation(mocker):
    from app.api.dependencies.auth import get_current_user
    from app.api.routes import users

    app = FastAPI()
    app.include_router(users.router, prefix="/users")
    app.dependency_overrides[get_db] = lambda: SimpleNamespace(rollback=AsyncMock())
    app.dependency_overrides[get_current_user] = lambda: SimpleNamespace(id=uuid4())
    lookup = mocker.patch.object(
        policy.model_availability_repo, "get_overrides", return_value=[override()]
    )
    update = mocker.patch.object(user_service.user_repo, "update")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.patch("/users/me", json={"text_model_key": "or_gemini"})
        assert response.status_code == 409
        assert response.json()["detail"] == {
            "code": "model_disabled",
            "kind": "text",
            "reason": "maintenance",
        }
        lookup.reset_mock()
        assert (
            await client.patch("/users/me", json={"text_model_key": "unknown"})
        ).status_code == 422
        lookup.assert_not_awaited()
        lookup.side_effect = RuntimeError("PRIVATE")
        response = await client.patch("/users/me", json={"text_model_key": "or_gemini"})
        assert response.status_code == 503
        assert response.json()["detail"] == {"code": "model_availability_unavailable"}
        assert "PRIVATE" not in response.text
    update.assert_not_awaited()


def test_invalid_cli_arguments_do_not_echo_accidental_credentials(capsys):
    with pytest.raises(SystemExit) as error:
        cli.main(
            [
                "--global",
                "disable",
                "text",
                "or_gemini",
                "--reason",
                "PRIVATE-URL-SECRET",
            ]
        )
    assert error.value.code == 2
    captured = capsys.readouterr()
    assert "PRIVATE-URL-SECRET" not in captured.out + captured.err


@pytest.mark.asyncio
async def test_initial_policy_returns_empty_image_catalog_without_fallback(mocker):
    from tests.unit.test_model_availability_schema import load_seed_migration

    migration = load_seed_migration()
    mocker.patch.object(
        policy.model_availability_repo,
        "get_overrides",
        return_value=[
            override(kind, key, reason) for kind, key, reason in migration.SEEDS
        ],
    )
    assert await policy.get_catalog(object()) == {
        "text_model_keys": ["or_gemma4_free"],
        "image_model_keys": [],
    }
    with pytest.raises(HTTPException) as error:
        await policy.ensure_enabled(object(), {"image": "pollen_flux"})
    assert error.value.detail == {
        "code": "model_disabled",
        "kind": "image",
        "reason": "free_unverified",
    }
    policy.validate_override("image", "pollen_flux", False, "free_unverified")


def test_bot_empty_image_catalog_has_no_selectable_fallback():
    from app.bot.handlers.profile import _model_keyboard

    keyboard = _model_keyboard(
        model_keys=[],
        current_key="pollen_flux",
        labels={},
        callback_prefix="profile:set_image",
    )
    assert not any(
        button.callback_data.startswith("profile:set_image:")
        for row in keyboard.inline_keyboard
        for button in row
    )
