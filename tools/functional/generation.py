"""Local selected-model trial; open OUTPUT/report.html to review results."""

import asyncio
import json
import os
from dataclasses import asdict
from html import escape
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace

from fastapi import HTTPException

from app.cli.model_availability import OperatorParser
from app.core.services.generation.post_generator import FreeOnlyDenied, PostGenerator
from app.core.services.generation.retry import LONG_DIAGNOSTIC_SECONDS
from tools.functional.image_validation import InvalidImage, image_extension
from tools.functional.prompts import IMAGE_PROMPTS, TEXT_PROMPTS, text_checks
from tools.model_policy import policy_database, require_model

# Backwards-compatible image prompt import.
PROMPTS = IMAGE_PROMPTS
PROVIDER_ENV = (
    "OPEN_ROUTER_API_KEY",
    "HUGGING_FACE_API_KEY",
    "POLLEN_API_KEY",
    "CLOUDFLARE_API_TOKEN",
    "CLOUDFLARE_ACCOUNT_ID",
    "KANDINSKY_LAB_API_KEY",
    "ZVENOAI_API_KEY",
)
SOFT_SECONDS = 60
HARD_SECONDS = 120


def select_models(generator, models=None, *, all_models=False, kind=None):
    """Resolve every exact key before DB, files, credentials or provider effects."""
    routes = {
        key: (image, key, config)
        for image, registry in (
            (False, generator._text_registry),
            (True, generator._image_registry),
        )
        for key, config in registry.items()
    }
    if kind not in (None, "text", "image"):
        raise ValueError("Unknown kind")
    if all_models:
        if models:
            raise ValueError("Choose --model or --all")
        return [
            route
            for route in routes.values()
            if kind is None or route[0] == (kind == "image")
        ]
    if not models or any(key not in routes for key in models):
        raise ValueError("Explicit registered model selection required")
    if kind is not None and any(routes[key][0] != (kind == "image") for key in models):
        raise ValueError("Selection conflicts with kind")
    # Repeat flags select several routes; repeated identical keys do not multiply I/O.
    return [routes[key] for key in dict.fromkeys(models)]


def write_report(output, manifest, *, complete=False):
    (output / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    sections = []
    for kind in ("image", "text"):
        cards = []
        for entry in manifest:
            if entry["kind"] != kind:
                continue
            artifact = entry.get("artifact")
            preview = ""
            if artifact:
                if kind == "image":
                    preview = f'<img src="{escape(artifact, quote=True)}" alt="Generated image">'
                else:
                    preview = (
                        "<pre>"
                        + escape((output / artifact).read_text(encoding="utf-8"))
                        + "</pre>"
                    )
                preview += f'<p><a href="{escape(artifact, quote=True)}">{escape(artifact)}</a></p>'
            cards.append(
                "<article><h3>"
                + escape(entry["registry_key"])
                + "</h3><p>"
                + escape(entry["provider"])
                + " · "
                + escape(entry["model"])
                + "</p><p>"
                + escape(entry["prompt"])
                + "</p><p>"
                + escape(entry["result"])
                + " · "
                + str(entry["elapsed_seconds"])
                + "s"
                + (
                    " · soft limit exceeded"
                    if entry["soft_time_limit_exceeded"]
                    else ""
                )
                + "</p><p>"
                + escape(entry.get("reason", entry.get("guard", {}).get("reason", "")))
                + "</p>"
                + (
                    "<p>Checks: "
                    + escape(json.dumps(entry["checks"], ensure_ascii=False))
                    + "</p>"
                    if "checks" in entry
                    else ""
                )
                + preview
                + "</article>"
            )
        sections.append(
            f"<h2>{kind.title()} results</h2><section>" + "".join(cards) + "</section>"
        )
    (output / "report.html").write_text(
        '<!doctype html><html lang="en"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<meta http-equiv="Content-Security-Policy" content="default-src \'none\'; '
        "img-src 'self'; style-src 'unsafe-inline'\">"
        "<title>CatRuler local trial</title><style>"
        "body{font:16px system-ui;margin:2rem;background:#f4f4f5;color:#18181b}"
        "section{display:flex;flex-wrap:wrap;gap:1rem}article{background:white;"
        "padding:1rem;border-radius:12px;max-width:620px;overflow-wrap:anywhere}"
        "img{max-width:100%;height:auto}pre{white-space:pre-wrap}"
        "</style><h1>CatRuler local trial</h1>"
        "<p>Local artifacts only. Planned/skipped results do not prove live compatibility.</p>"
        + (
            "<p>Trial finished; inspect each result.</p>"
            if complete
            else "<p>Trial incomplete: still running or stopped by policy/error.</p>"
        )
        + "".join(sections)
        + "</html>",
        encoding="utf-8",
    )


async def run(
    output: Path,
    generator: PostGenerator,
    *,
    db=None,
    models=None,
    all_models=False,
    dry_run=False,
    kind=None,
    long_retries=False,
):
    hard_seconds = LONG_DIAGNOSTIC_SECONDS if long_retries else HARD_SECONDS
    selected = select_models(generator, models, all_models=all_models, kind=kind)
    if not dry_run:
        if db is None:
            raise ValueError("Explicit policy database is required")
        # Whole selected set preflight: unrelated disabled routes are irrelevant.
        for image, key, _ in selected:
            async with asyncio.timeout(hard_seconds):
                await require_model(db, key, image=image)
    output.mkdir(parents=True, exist_ok=False)
    manifest = []
    for model_index, (image, key, config) in enumerate(selected, 1):
        for index, prompt in enumerate(IMAGE_PROMPTS if image else TEXT_PROMPTS, 1):
            started = perf_counter()
            entry = {
                "registry_key": key,
                "provider": config.provider,
                "model": config.model,
                "kind": "image" if image else "text",
                "prompt": prompt,
            }
            if dry_run:
                entry["result"] = "planned"
            else:
                # Outside provider exception handlers: any policy/DB error aborts.
                async with asyncio.timeout(hard_seconds):
                    await require_model(db, key, image=image)
                try:
                    async with asyncio.timeout(
                        max(0, hard_seconds - (perf_counter() - started))
                    ):
                        status = await generator.provider_status(key, image=image)
                except Exception:
                    status = None
                if status is None:
                    entry.update(result="failed", reason="verification_failed")
                else:
                    public = asdict(status.public())
                    entry["guard"] = {k: public[k] for k in ("status", "reason")}
                    if not status.allowed:
                        entry["result"] = "skipped"
                    else:
                        async with asyncio.timeout(
                            max(0, hard_seconds - (perf_counter() - started))
                        ):
                            await require_model(db, key, image=image)
                        try:
                            # Includes preflight time in the total hard budget.
                            remaining = hard_seconds - (perf_counter() - started)
                            if remaining <= 0:
                                raise TimeoutError
                            async with asyncio.timeout(remaining):
                                if image:
                                    generator._image_model = key
                                    content, _ = await generator.generate_image(prompt)
                                else:
                                    generator._text_model = key
                                    content, _ = await generator.generate_text(prompt)
                            extension = image_extension(content) if image else "txt"
                            elapsed = perf_counter() - started
                            # Only local counters/timing form paths, never remote data.
                            name = f"{entry['kind']}-m{model_index}-p{index}-{elapsed:.3f}s.{extension}"
                            (output / name).write_bytes(
                                content if image else content.encode()
                            )
                            entry.update(result="saved", artifact=name)
                            if not image:
                                entry["checks"] = text_checks(content, index)
                                if not all(entry["checks"].values()):
                                    entry.update(
                                        result="failed", reason="text_acceptance_failed"
                                    )
                        except HTTPException:
                            raise
                        except InvalidImage:
                            entry.update(result="failed", reason="invalid_image")
                        except FreeOnlyDenied as exc:
                            public = asdict(exc.status.public())
                            entry.update(
                                result="skipped",
                                guard={k: public[k] for k in ("status", "reason")},
                            )
                        except TimeoutError:
                            entry.update(result="failed", reason="hard_time_limit")
                        except Exception:
                            entry.update(result="failed", reason="generation_failed")
            entry["elapsed_seconds"] = round(perf_counter() - started, 6)
            entry["soft_time_limit_exceeded"] = entry["elapsed_seconds"] > SOFT_SECONDS
            manifest.append(entry)
            write_report(output, manifest)
    write_report(output, manifest, complete=True)
    return manifest


async def live_run(
    output, settings, models, all_models, *, kind=None, long_retries=False
):
    generator = PostGenerator(
        settings, **({"timeout": LONG_DIAGNOSTIC_SECONDS} if long_retries else {})
    )
    select_models(generator, models, all_models=all_models, kind=kind)
    async with policy_database() as db:

        async def retry_admission(kind, key):
            await require_model(db, key, image=kind == "image")

        generator.retry_admission = retry_admission
        return await run(
            output,
            generator,
            db=db,
            models=models,
            all_models=all_models,
            kind=kind,
            **({"long_retries": True} if long_retries else {}),
        )


def main(argv=None):
    parser = OperatorParser(__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--opt-in", action="store_true")
    mode.add_argument("--dry-run", action="store_true")
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument(
        "--model", action="append", help="Exact registry key; repeat to select several"
    )
    selection.add_argument(
        "--all", action="store_true", help="Explicitly select every registered route"
    )
    parser.add_argument(
        "--kind", choices=("text", "image"), help="Restrict selected routes by modality"
    )
    parser.add_argument(
        "--long-retries",
        action="store_true",
        help="Local live diagnostic only, one explicit model; up to 765 s per case",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.long_retries and (
        not args.opt_in or not args.model or len(args.model) != 1
    ):
        parser.error("Long diagnostics require --opt-in and exactly one --model")
    # Resolve using empty credentials, before reading any real configuration.
    empty = SimpleNamespace(**{key: "" for key in PROVIDER_ENV})
    generator = PostGenerator(empty)
    try:
        select_models(generator, args.model, all_models=args.all, kind=args.kind)
    except ValueError:
        parser.error("Explicit registered model selection required")
    try:
        if args.dry_run:
            asyncio.run(
                run(
                    args.output,
                    generator,
                    models=args.model,
                    all_models=args.all,
                    dry_run=True,
                    kind=args.kind,
                )
            )
            print(
                json.dumps(
                    {"live_test": "not_run", "report": str(args.output / "report.html")}
                )
            )
            return 0
        settings = SimpleNamespace(
            **{key: os.environ.get(key, "") for key in PROVIDER_ENV}
        )
        manifest = asyncio.run(
            live_run(
                args.output,
                settings,
                args.model,
                args.all,
                **({"kind": args.kind} if args.kind else {}),
                **({"long_retries": True} if args.long_retries else {}),
            )
        )
    except Exception:
        print(json.dumps({"live_test": "blocked", "reason": "local_trial_unavailable"}))
        return 2
    summary = {
        status: sum(e["result"] == status for e in manifest)
        for status in ("saved", "skipped", "failed")
    }
    if summary["failed"]:
        summary["live_test"] = "failed"
        code = 1
    elif not summary["saved"]:
        summary["live_test"] = "blocked"
        code = 2
    elif summary["skipped"]:
        summary["live_test"] = "partial"
        code = 2
    else:
        summary["live_test"] = "passed"
        code = 0
    print(json.dumps(summary))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
