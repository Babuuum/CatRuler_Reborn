import json

import pytest

from app.services.catruler_daily import cat_prompts
from app.services.catruler_prompts import STYLES
from tools.functional.cat_styles import SCENE_ONLY, main, plan, render_report


def test_seven_variants_exact_sources_and_one_cat():
    result = plan("cf_flux_klein", "Мурзик", "самурай", "comparison")
    cards = result["cards"]
    assert len(cards) == len({row["style"] for row in cards}) == 7
    assert {row["style"] for row in cards if row["style_source"] == "legacy"} == set(
        STYLES
    ) - SCENE_ONLY
    for row in cards:
        assert row["cat"] == "Мурзик"
        assert row["caption"] == f"Мурзик · {row['style']}"
        assert f"кот самурай по имени Мурзик, {row['style']}." in row["prompt"]
        assert row["status"] == "planned"
        assert row["artifact"] is row["duration_seconds"] is None


def test_replay_is_model_independent_and_seed_changes_order():
    def cards(model, seed):
        return plan(model, "Мурзик", "самурай", seed)["cards"]

    assert cards("cf_flux_klein", "first") == cards("hf_sd_spaces", "first")
    assert cards("cf_flux_klein", "first") != cards("cf_flux_klein", "second")


def test_report_escapes_prompt_caption_and_cat_name():
    hostile = '<img src=x onerror="bad"> &'
    result = plan("pollen_flux", hostile, "самурай", "markup")
    report = render_report(result)
    assert hostile not in report
    assert "&lt;img src=x onerror=&quot;bad&quot;&gt; &amp;" in report
    assert "default-src 'none'" in report


def test_cli_default_only_writes_plan_and_never_overwrites(tmp_path):
    output = tmp_path / "run"
    args = ["--model", "pollen_flux", "--output", str(output)]
    assert main(args) == 0
    manifest = (output / "manifest.json").read_bytes()
    assert json.loads(manifest)["provider_requests"] == 0
    assert {p.name for p in output.iterdir()} == {"manifest.json", "report.html"}
    assert main(args) == 2
    assert (output / "manifest.json").read_bytes() == manifest


@pytest.mark.parametrize("model", ["cf_flux_klein", "pollen_flux", "hf_sd_spaces"])
def test_opt_in_is_denied_before_any_provider_dispatch(tmp_path, model):
    output = tmp_path / "run"
    assert main(["--opt-in", "--model", model, "--output", str(output)]) == 2
    result = json.loads((output / "manifest.json").read_text())
    assert result["mode"] == "live_blocked"
    assert result["provider_requests"] == 0
    assert len(result["cards"]) == 7
    assert {row["reason"] for row in result["cards"]} == {
        "no_verified_zero_cost_batch_policy"
    }
    assert (
        "Нет подтверждения бесплатности всего пакета"
        in (output / "report.html").read_text()
    )


@pytest.mark.parametrize("model", ["hf_llama", "unknown", "<script>"])
def test_rejects_non_image_models_without_creating_output(tmp_path, model):
    output = tmp_path / "run"
    with pytest.raises(SystemExit) as exc:
        main(["--model", model, "--output", str(output)])
    assert exc.value.code == 2
    assert not output.exists()


def test_daily_output_is_unchanged():
    assert cat_prompts("20261216-12") == (
        "Нарисованный кот самурай, в стиле киберпанка. Один кот в кадре, без текста и логотипов.",
        "Нарисованный кот инженер, в стиле Нихонга. Один кот в кадре, без текста и логотипов.",
        "Нарисованный кот самурай, в стиле аниме. Один кот в кадре, без текста и логотипов.",
        "Нарисованный кот лучник, в стиле аниме. Один кот в кадре, без текста и логотипов.",
    )


def test_rejects_repeated_model_flags_without_creating_output(tmp_path):
    output = tmp_path / "run"
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "--model",
                "pollen_flux",
                "--model",
                "cf_flux_klein",
                "--output",
                str(output),
            ]
        )
    assert exc.value.code == 2
    assert not output.exists()
