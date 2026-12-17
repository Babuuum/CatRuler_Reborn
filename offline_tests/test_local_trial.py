"""Selected local trial regressions; no actual credentials, HTTP or database."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import PostGenerator
from app.services import model_availability_service as policy
from offline_tests.test_functional import png_bytes
from tools.functional import generation


def fake_generator(*, image=True):
    key = "cf_flux_klein" if image else "or_gemma4_free"
    return SimpleNamespace(
        _image_registry=(
            {key: SimpleNamespace(provider="fake", model="exact-model")}
            if image
            else {}
        ),
        _text_registry=(
            {} if image else {key: SimpleNamespace(provider="fake", model="exact:free")}
        ),
        provider_status=AsyncMock(
            return_value=FreeStatus("available", "test_only", 999)
        ),
        collect_quota_status=AsyncMock(
            side_effect=AssertionError("duplicate quota read")
        ),
        generate_image=AsyncMock(return_value=(png_bytes(), "fake")),
        generate_text=AsyncMock(
            return_value=("<script>private-output</script>", "fake")
        ),
    )


@pytest.mark.parametrize(
    "models", [None, [], ["unknown-private-sentinel"], ["cf_flux_klein", "unknown"]]
)
@pytest.mark.asyncio
async def test_bad_selection_before_any_effect(monkeypatch, tmp_path, models):
    check = AsyncMock(side_effect=AssertionError("policy read"))
    monkeypatch.setattr(generation, "require_model", check)
    fake = fake_generator()
    with pytest.raises(ValueError):
        await generation.run(tmp_path / "new", fake, db=object(), models=models)
    check.assert_not_awaited()
    fake.provider_status.assert_not_awaited()
    assert not (tmp_path / "new").exists()


def test_unknown_cli_before_env_db_output(monkeypatch, tmp_path, capsys):
    class NoEnvironment:
        def get(self, *args):
            pytest.fail("environment read")

    monkeypatch.setattr(generation, "os", SimpleNamespace(environ=NoEnvironment()))
    monkeypatch.setattr(generation, "policy_database", lambda: pytest.fail("DB"))
    with pytest.raises(SystemExit) as error:
        generation.main(
            [
                "--opt-in",
                "--model",
                "unknown-private-sentinel",
                "--output",
                str(tmp_path / "new"),
            ]
        )
    assert error.value.code == 2
    assert "unknown-private-sentinel" not in capsys.readouterr().err
    assert not (tmp_path / "new").exists()


@pytest.mark.asyncio
async def test_selected_only_unrelated_disabled(monkeypatch, tmp_path):
    generator = PostGenerator(
        SimpleNamespace(**{key: "" for key in generation.PROVIDER_ENV})
    )
    lookup = AsyncMock(
        return_value=[
            SimpleNamespace(
                kind="image",
                model_key="kandinsky_k6",
                enabled=False,
                reason="maintenance",
            )
        ]
    )
    monkeypatch.setattr(policy.model_availability_repo, "get_overrides", lookup)
    monkeypatch.setattr(
        generator,
        "provider_status",
        AsyncMock(return_value=FreeStatus("available", "test_only")),
    )
    inference = AsyncMock(return_value=("text", "open_router"))
    monkeypatch.setattr(generator, "generate_text", inference)
    entries = await generation.run(
        tmp_path / "new", generator, db=object(), models=["or_gemma4_free"]
    )
    assert len(entries) == 2
    assert inference.await_count == 2
    assert all(
        call.args[1] == {"text": ["or_gemma4_free"]} for call in lookup.await_args_list
    )


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [
            SimpleNamespace(
                kind="image",
                model_key="cf_flux_klein",
                enabled=False,
                reason="maintenance",
            )
        ],
    ],
)
@pytest.mark.asyncio
async def test_missing_or_disabled_selection_no_metadata(monkeypatch, tmp_path, rows):
    monkeypatch.setattr(
        policy.model_availability_repo, "get_overrides", AsyncMock(return_value=rows)
    )
    fake = fake_generator()
    with pytest.raises(HTTPException) as error:
        await generation.run(
            tmp_path / "new", fake, db=object(), models=["cf_flux_klein"]
        )
    assert error.value.status_code == 409
    fake.provider_status.assert_not_awaited()
    fake.generate_image.assert_not_awaited()
    assert not (tmp_path / "new").exists()


@pytest.mark.parametrize(
    "failure", [HTTPException(409), RuntimeError("private-db-detail")]
)
@pytest.mark.asyncio
async def test_mid_run_policy_change_blocks_dispatch(monkeypatch, tmp_path, failure):
    fake = fake_generator()
    # Selected preflight, first metadata, first dispatch, second metadata, second dispatch.
    check = AsyncMock(side_effect=[None, None, None, None, failure])
    monkeypatch.setattr(generation, "require_model", check)
    with pytest.raises(type(failure)):
        await generation.run(
            tmp_path / "new", fake, db=object(), models=["cf_flux_klein"]
        )
    assert fake.generate_image.await_count == 1
    assert len(json.loads((tmp_path / "new/manifest.json").read_text())) == 1
    assert "private-db-detail" not in (tmp_path / "new/manifest.json").read_text()


@pytest.mark.asyncio
async def test_zero_price_no_estimate_two_artifacts_timing_and_paths(
    monkeypatch, tmp_path
):
    from app.core.services.generation.provider_foundation import quota

    monkeypatch.setattr(
        quota, "estimate_neurons", lambda: pytest.fail("zero-price spend estimate")
    )
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    fake = fake_generator()
    output = tmp_path / "new"
    entries = await generation.run(
        output, fake, db=object(), models=["cf_flux_klein", "cf_flux_klein"]
    )
    assert len(entries) == 2
    assert fake.generate_image.await_count == 2
    assert [call.args[0] for call in fake.generate_image.await_args_list] == [
        "нарисованный кот самурай, в визуальном стиле, Нихонга",
        "нарисованный кот самурай, в визуальном стиле проиведений лавкрафта",
    ]
    fake.collect_quota_status.assert_not_awaited()
    assert fake.provider_status.await_count == 2
    for index, entry in enumerate(entries, 1):
        assert entry["result"] == "saved" and entry["elapsed_seconds"] >= 0
        artifact = output / entry["artifact"]
        assert artifact.parent == output
        assert artifact.name.startswith(f"image-m1-p{index}-")
        assert artifact.name.endswith("s.png")
        assert artifact.read_bytes() == png_bytes()
    manifest = (output / "manifest.json").read_text()
    assert all(
        word not in manifest for word in ("remaining", "reset_at", "999", "quota")
    )
    html = (output / "report.html").read_text()
    assert html.count("<img src=") == 2
    assert "Image results" in html and "Text results" in html


@pytest.mark.asyncio
async def test_text_separate_and_html_escaped(monkeypatch, tmp_path):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    entries = await generation.run(
        tmp_path / "new",
        fake_generator(image=False),
        db=object(),
        models=["or_gemma4_free"],
    )
    assert all(entry["artifact"].endswith("s.txt") for entry in entries)
    html = (tmp_path / "new/report.html").read_text()
    assert "<script>private-output</script>" not in html
    assert "&lt;script&gt;private-output&lt;/script&gt;" in html


@pytest.mark.parametrize("all_models", [False, True])
def test_dry_run_needs_no_environment_policy_or_http(monkeypatch, tmp_path, all_models):
    import httpx

    class NoEnvironment:
        def get(self, *args):
            pytest.fail("credentials read")

    monkeypatch.setattr(generation, "os", SimpleNamespace(environ=NoEnvironment()))
    monkeypatch.setattr(generation, "policy_database", lambda: pytest.fail("DB"))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: pytest.fail("HTTP"))
    selection = ["--all"] if all_models else ["--model", "cf_flux_klein"]
    assert (
        generation.main(["--dry-run", *selection, "--output", str(tmp_path / "new")])
        == 0
    )
    entries = json.loads((tmp_path / "new/manifest.json").read_text())
    assert len(entries) == (36 if all_models else 2)
    assert all(entry["result"] == "planned" for entry in entries)


def test_named_provider_environment_mapping_redacted(monkeypatch, tmp_path, capsys):
    sentinels = {
        key: f"synthetic-private-{index}"
        for index, key in enumerate(generation.PROVIDER_ENV)
    }
    monkeypatch.setattr(
        generation,
        "os",
        SimpleNamespace(environ={**sentinels, "UNRELATED_KEY": "unrelated-private"}),
    )

    async def live(output, settings, models, all_models):
        assert vars(settings) == sentinels
        assert models == ["cf_flux_klein", "zveno_gemma4"] and not all_models
        generator = PostGenerator(settings)
        cf = generator._image_registry["cf_flux_klein"]
        assert cf.api_key == sentinels["CLOUDFLARE_API_TOKEN"]
        assert cf.account_id == sentinels["CLOUDFLARE_ACCOUNT_ID"]
        assert (
            generator._text_registry["zveno_gemma4"].api_key
            == sentinels["ZVENOAI_API_KEY"]
        )
        assert (
            generator._image_registry["kandinsky_k6"].api_key
            == sentinels["KANDINSKY_LAB_API_KEY"]
        )
        assert all(value not in repr(cf) for value in sentinels.values())
        raise RuntimeError("private-provider-body")

    monkeypatch.setattr(generation, "live_run", live)
    assert (
        generation.main(
            [
                "--opt-in",
                "--model",
                "cf_flux_klein",
                "--model",
                "zveno_gemma4",
                "--output",
                str(tmp_path / "new"),
            ]
        )
        == 2
    )
    output = capsys.readouterr().out
    assert all(
        value not in output
        for value in (*sentinels.values(), "private-provider-body", "unrelated-private")
    )


@pytest.mark.asyncio
async def test_time_budgets_and_sanitized_errors(monkeypatch, tmp_path):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    monkeypatch.setattr(generation, "HARD_SECONDS", 0)
    fake = fake_generator()
    entries = await generation.run(
        tmp_path / "new", fake, db=object(), models=["cf_flux_klein"]
    )
    assert all(entry["reason"] == "hard_time_limit" for entry in entries)
    fake.generate_image.assert_not_awaited()


@pytest.mark.parametrize("mode", ["--opt-in", "--dry-run"])
def test_cli_requires_explicit_selection(tmp_path, mode):
    with pytest.raises(SystemExit) as error:
        generation.main([mode, "--output", str(tmp_path / "new")])
    assert error.value.code == 2
    assert not (tmp_path / "new").exists()


@pytest.mark.asyncio
async def test_verification_failure_never_dispatches_or_leaks(monkeypatch, tmp_path):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    fake = fake_generator()
    fake.provider_status.side_effect = RuntimeError("private-metadata-body")
    entries = await generation.run(
        tmp_path / "new", fake, db=object(), models=["cf_flux_klein"]
    )
    assert all(entry["reason"] == "verification_failed" for entry in entries)
    fake.generate_image.assert_not_awaited()
    assert "private-metadata-body" not in (tmp_path / "new/manifest.json").read_text()


@pytest.mark.asyncio
async def test_soft_threshold_reports_without_extra_requests(monkeypatch, tmp_path):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    monkeypatch.setattr(generation, "SOFT_SECONDS", 0)
    fake = fake_generator()
    entries = await generation.run(
        tmp_path / "new", fake, db=object(), models=["cf_flux_klein"]
    )
    assert all(
        entry["soft_time_limit_exceeded"] and entry["result"] == "saved"
        for entry in entries
    )
    assert fake.generate_image.await_count == 2
