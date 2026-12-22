"""Frozen V1 image vector and independent daily V2 grammar oracle."""

from datetime import UTC, datetime

import pytest

from app.core.services.generation.provider_foundation.caption_contract import (
    CaptionContractError,
    choice_caption,
)
from app.publication_queue.generation_adapter import Recipe
from app.services.catruler_prompts import ROLES, STYLES


def test_v2_only_changes_caption_fingerprint_and_keeps_v1_image_vector():
    due = datetime(2026, 12, 22, 10, tzinfo=UTC)
    old = Recipe.from_due("a" * 32, due)
    new = Recipe.from_due("a" * 32, due, caption_version=2)
    assert (
        old.fingerprint(0)
        == "510a590090f1dbf49e54400cc0a3561f1c77fd55e86171eee5c04ce6835d27f0"
    )
    assert new.fingerprint(0) != old.fingerprint(0)
    assert new.seeds == old.seeds == (530525223, 166827956, 977437626, 451445711)
    hashes = [
        "cff4427bf5c287c89b297ae526d909cc46dbaeb644ea97798f95c6432029b1d8",
        "778558a1f72a68408a464e9c577a6f80c044b34d628acd34c336143f877d58b5",
        "9a8f245f792ef3cc61d0ca26c897c87cd44f2038ec1a775b0e5ef90d0f3e0d07",
        "d3889bbd9355782ffd3689a93dea41b989835fc6c6a71b4707349b9a2367588c",
    ]
    assert [new.fingerprint(i) for i in range(1, 5)] == hashes
    assert [old.fingerprint(i) for i in range(1, 5)] == hashes
    for i in range(1, 5):
        assert new.item_prompt(i).encode() == old.item_prompt(i).encode()
    projection = new.item_prompt(0)
    roles = [r for r in ROLES if f"Роль: {r}." in projection]
    styles = [r for r in STYLES if f"Художественный стиль: {r}." in projection]
    assert len(roles) == len(styles) == 1
    assert roles[0] in old.item_prompt(0) and styles[0] in old.item_prompt(0)


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("Кот на крыше!", None),
        (" Кот.", "caption_format"),
        ("Кот. Сел.", "caption_format"),
        ("Кот\nна крыше.", "caption_format"),
        ("Кот\u200b.", "caption_format"),
        ("Cat.", "caption_format"),
        ("Кот", "caption_format"),
        ("Кот \U0001f63a.", "caption_format"),
        ("<Кот>.", "caption_format"),
        (None, "caption_content_missing"),
    ],
)
def test_projection_grammar_reports_no_raw_content(text, reason):
    response = {"choices": [{"finish_reason": "stop", "message": {"content": text}}]}
    if reason is None:
        assert choice_caption(response) == text
    else:
        with pytest.raises(CaptionContractError, match=f"^{reason}$"):
            choice_caption(response)
