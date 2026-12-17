"""Plan a repeatable, one-model CatRuler style comparison without network access."""

import argparse
import asyncio
import hashlib
import json
from html import escape
from pathlib import Path
from time import monotonic

import httpx

from app.core.generation_models import IMAGE_MODEL_KEYS
from app.services.catruler_prompts import ROLES, STYLES, render_cat_prompt
from tools.functional.candidate_images import (
    CANDIDATES,
    CandidateError,
    OfflineCandidateRegistry,
    fixture_responder,
)

STYLE_MODEL_KEYS = (*IMAGE_MODEL_KEYS, *CANDIDATES)

HISTORICAL_CATALOG_SOURCE = (
    "https://github.com/Babuuum/CatRuler/blob/"
    "213e3469755733c585177af080e20ef184e849ad/prompts.py"
)
# The eighth historic variant, "под сакурой", is scenery rather than an art style.
SCENE_ONLY = frozenset({"под сакурой"})
LABELS = {
    "planned": "Запланировано",
    "blocked": "Заблокировано",
    "offline_mock_passed": "Проверка имитации прошла",
    "offline_mock_failed": "Ошибка имитации",
}
REASONS = {
    "blocked_no_verified_free_route": "Подтверждённого бесплатного API нет",
    "no_verified_zero_cost_batch_policy": "Нет подтверждения бесплатности всего пакета",
}


def plan(model: str, cat: str, role: str, seed: str, *, live: bool = False) -> dict:
    if model not in STYLE_MODEL_KEYS or role not in ROLES or not cat.strip():
        raise ValueError("Expected registered image model, cat name and catalog role")
    # Sort by seeded hashes rather than relying on Python's random.sample version.
    # Stable across model choices and Python versions.
    styles = sorted(
        set(STYLES) - SCENE_ONLY,
        key=lambda style: (hashlib.sha256(f"{seed}\0{style}".encode()).digest(), style),
    )
    candidate = CANDIDATES.get(model)
    reason = candidate.blocked_reason if candidate else None
    if live and not reason:
        reason = "no_verified_zero_cost_batch_policy"
    cards = []
    for index, style in enumerate(styles, start=1):
        entry = {
            "index": index,
            "style": style,
            "style_source": "legacy",
            "cat": cat,
            "caption": f"{cat} · {style}",
            "prompt": render_cat_prompt(role, style, name=cat),
            "status": "blocked" if reason else "planned",
            "reason": reason,
            "duration_seconds": None,
            "artifact": None,
        }
        cards.append(entry)
    return {
        "model": model,
        "cat": cat,
        "role": role,
        "seed": seed,
        "mode": "live_blocked" if live else "dry_run",
        "planned_variants": len(styles),
        "catalog_source": "app.services.catruler_prompts.STYLES",
        "historical_catalog_source": HISTORICAL_CATALOG_SOURCE,
        "provider_requests": 0,
        "cards": cards,
    }


async def run_candidate_contract(manifest: dict) -> bool:
    requests = 0

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return fixture_responder(request)

    registry = OfflineCandidateRegistry(httpx.MockTransport(respond))
    manifest["mode"] = "offline_contract"
    failed = False
    for card in manifest["cards"]:
        if card["status"] == "blocked":
            failed = True
            continue
        started = monotonic()
        try:
            image = await registry.generate(manifest["model"], card["prompt"])
        except CandidateError as exc:
            card["status"] = "offline_mock_failed"
            card["reason"] = exc.code
            failed = True
        else:
            card["status"] = "offline_mock_passed"
            card["fixture_image_bytes"] = len(image.body)
        finally:
            card["duration_seconds"] = round(monotonic() - started, 6)
    manifest["fixture_http_requests"] = requests
    return not failed


def render_report(manifest: dict) -> str:
    cards = []
    for item in manifest["cards"]:
        label = f"{item['index']:02d}. {item['caption']}"
        prompt = item["prompt"] or ""
        reason = REASONS.get(
            item["reason"], item["reason"] or "Внешний запрос не отправлен"
        )
        cards.append(
            f"<article><h2>{escape(label)}</h2>"
            f"<p>{escape(LABELS[item['status']])} · {escape(reason)}</p>"
            f"<pre>{escape(prompt)}</pre></article>"
        )
    model = escape(manifest["model"])
    catalog = manifest["planned_variants"]
    notice = (
        "Проверка на локальных mock-ответах. "
        if manifest["mode"] == "offline_contract"
        else ""
    )
    return (
        '<!doctype html><html lang="ru"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<meta http-equiv="Content-Security-Policy" content="default-src \'none\'">'
        "<title>CatRuler: сравнение стилей</title></head><body>"
        "<h1>CatRuler: сравнение стилей</h1>"
        f"<p>Модель: {model}. Вариантов в прогоне: {catalog}. "
        f"{notice}Изображения не генерировались.</p>"
        + "".join(cards)
        + "</body></html>"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--model", required=True, choices=STYLE_MODEL_KEYS, action="append"
    )
    parser.add_argument("--output", required=True, type=Path, help="New run folder")
    parser.add_argument("--cat", default="Мурзик")
    parser.add_argument("--role", choices=ROLES, default="самурай")
    parser.add_argument("--seed", default="catruler-styles-v1")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Default; no provider I/O")
    mode.add_argument(
        "--opt-in",
        action="store_true",
        help="Record live denial; no provider preflight or generation",
    )
    mode.add_argument(
        "--offline-contract",
        action="store_true",
        help="Candidate-only synthetic HTTP fixture test",
    )
    args = parser.parse_args(argv)
    if len(args.model) != 1:
        parser.error("Choose exactly one image model")
    if not args.cat.strip() or len(args.cat) > 80 or len(args.seed) > 200:
        parser.error("Provide a non-empty cat name and bounded name/seed")
    if args.offline_contract and args.model[0] not in CANDIDATES:
        parser.error("Offline contracts are available only for candidate models")
    manifest = plan(args.model[0], args.cat, args.role, args.seed, live=args.opt_in)
    try:
        # A fresh private directory and exclusive file creation prevent collisions.
        args.output.mkdir(mode=0o700)
        contract_ok = not args.offline_contract or asyncio.run(
            run_candidate_contract(manifest)
        )
        for name, body in (
            (
                "manifest.json",
                json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            ),
            ("report.html", render_report(manifest) + "\n"),
        ):
            with (args.output / name).open("x", encoding="utf-8") as file:
                file.write(body)
    except OSError:
        print("Report unavailable; choose a fresh writable output directory.")
        return 2
    print(
        json.dumps(
            {
                "report": str(args.output / "report.html"),
                "provider_requests": manifest["provider_requests"],
                "planned_variants": manifest["planned_variants"],
                "mode": manifest["mode"],
            }
        )
    )
    return 2 if args.opt_in or not contract_ok else 0


if __name__ == "__main__":
    raise SystemExit(main())
