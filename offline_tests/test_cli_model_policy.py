"""No database connections, dotenv, provider calls or paid fallback."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from app.core.generation_models import EXPLICIT_ENABLE_MODEL_KEYS
from app.core.services.generation.post_generator import PostGenerator
from app.services import model_availability_service as policy
from tools import model_policy, quota_report
from tools.functional import generation


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["", "invalid-private-sentinel", "sqlite:///local"])
async def test_explicit_target_required_before_engine(monkeypatch, target):
    monkeypatch.setenv("CATRULER_OPERATOR_DATABASE_URL", target)
    monkeypatch.setattr(
        model_policy, "create_async_engine", lambda *a, **k: pytest.fail("engine")
    )
    with pytest.raises(ValueError) as error:
        async with model_policy.policy_database():
            pytest.fail("accepted invalid target")
    assert target not in str(error.value) or not target


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ["generation", "collection"])
@pytest.mark.parametrize("failure", ["disabled", "database"])
async def test_policy_blocks_all_provider_io(monkeypatch, tmp_path, boundary, failure):
    settings = SimpleNamespace(
        OPEN_ROUTER_API_KEY="synthetic", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
    )
    generator = PostGenerator(settings)
    calls = []

    async def lookup(db, selections):
        calls.append(selections)
        if failure == "database":
            raise RuntimeError("private-sentinel")
        # Disable the last registry model: preflight must still precede all I/O.
        return [
            SimpleNamespace(
                kind="image",
                model_key="kandinsky_k6",
                enabled=False,
                reason="maintenance",
            )
        ] + [
            SimpleNamespace(
                kind="text" if key in generator._text_registry else "image",
                model_key=key,
                enabled=True,
                reason=None,
            )
            for key in EXPLICIT_ENABLE_MODEL_KEYS
            if key != "kandinsky_k6"
        ]

    monkeypatch.setattr(policy.model_availability_repo, "get_overrides", lookup)
    monkeypatch.setattr(
        PostGenerator, "_make_client", lambda *a: pytest.fail("provider client")
    )
    db = SimpleNamespace(rollback=AsyncMock())
    with pytest.raises(HTTPException) as error:
        if boundary == "generation":
            await generation.run(
                tmp_path / "artifacts", generator, db=db, all_models=True
            )
        else:
            await quota_report._collect_report(db)
    assert error.value.status_code == (409 if failure == "disabled" else 503)
    assert "private-sentinel" not in str(error.value)
    assert calls[0] == {"text": ["or_gemma4_free"]}
    if failure == "disabled":
        assert calls[-1] == {"image": ["kandinsky_k6"]}
        assert len(calls) == 18
    assert not (tmp_path / "artifacts").exists()


@pytest.mark.asyncio
async def test_generation_rechecks_exact_model_before_dispatch(monkeypatch, tmp_path):
    from app.core.services.generation.free_only import FreeStatus

    check = AsyncMock(side_effect=[None, None, HTTPException(409)])
    monkeypatch.setattr(generation, "require_model", check)
    fake = SimpleNamespace(
        _text_registry={
            "or_gemma4_free": SimpleNamespace(
                provider="open_router", model="exact:free"
            )
        },
        _image_registry={},
        provider_status=AsyncMock(
            return_value=FreeStatus("available", "verification_failed")
        ),
        generate_text=AsyncMock(),
    )
    with pytest.raises(HTTPException):
        await generation.run(tmp_path / "artifacts", fake, db=object(), all_models=True)
    fake.generate_text.assert_not_awaited()
    assert all(call.args[1] == "or_gemma4_free" for call in check.await_args_list)


def test_offline_report_never_opens_policy_db(monkeypatch, capsys):
    import sys

    monkeypatch.setattr(sys, "argv", ["quota_report"])
    monkeypatch.setattr(quota_report, "policy_database", lambda: pytest.fail("DB"))
    monkeypatch.setattr(
        PostGenerator, "_make_client", lambda *a: pytest.fail("provider")
    )
    quota_report.main()
    assert '"UNKNOWN"' in capsys.readouterr().out


def test_live_clis_missing_target_are_safe(monkeypatch, tmp_path, capsys):
    import sys

    monkeypatch.delenv("CATRULER_OPERATOR_DATABASE_URL", raising=False)
    monkeypatch.setenv("DATABASE_URL", "private-sentinel")
    monkeypatch.setattr(
        PostGenerator, "_make_client", lambda *a: pytest.fail("provider")
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["generation", "--opt-in", "--all", "--output", str(tmp_path / "new")],
    )
    assert generation.main() == 2
    monkeypatch.setattr(sys, "argv", ["quota_report", "--collect"])
    with pytest.raises(SystemExit) as error:
        quota_report.main()
    assert error.value.code == 2
    output = capsys.readouterr()
    assert "private-sentinel" not in output.out + output.err
