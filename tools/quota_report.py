"""Local read-only quota report. No dotenv or dispatch. Provider reads require --collect.

python3.13 -m tools.quota_report [--snapshot /operator/private/snapshot.json]
Input: JSON list of normalized QuotaSnapshot adapter records. Keep input and output
local: these contain shared financial counters. Missing metadata stays UNKNOWN.
"""

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

from app.cli.model_availability import OperatorParser
from app.core.services.generation.post_generator import PostGenerator
from app.core.services.generation.quota_visibility import QuotaSnapshot, QuotaVisibility
from tools.model_policy import policy_database, require_model


def report(snapshots=()):
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
        )
    )
    generator.quota_visibility = QuotaVisibility(snapshots)
    return [
        dict(
            model_key=key,
            model=config.model,
            provider=config.provider,
            kind="image" if image else "text",
            billing_authorization="not_evaluated",
            eligible=False,
            quota=generator.quota_status(key, image=image).model_dump(mode="json"),
        )
        for image, key, config in generator.registered_models()
    ]


async def collect_report():
    async with policy_database() as db:
        return await _collect_report(db)


async def _collect_report(db):
    """Explicit operator opt-in: process environment only; metadata GETs only."""
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY=os.environ.get("OPEN_ROUTER_API_KEY", ""),
            HUGGING_FACE_API_KEY="",
            POLLEN_API_KEY=os.environ.get("POLLEN_API_KEY", ""),
        )
    )
    records = report()
    for record in records:
        await require_model(db, record["model_key"], image=record["kind"] == "image")
    for record in records:
        await require_model(db, record["model_key"], image=record["kind"] == "image")
        quota = await generator.collect_quota_status(
            record["model_key"], image=record["kind"] == "image"
        )
        record["quota"] = quota.model_dump(mode="json")
    return records


def main():
    parser = OperatorParser(__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--snapshot", type=Path)
    source.add_argument(
        "--collect",
        action="store_true",
        help="Opt in to authenticated read-only provider metadata GETs using environment keys",
    )
    args = parser.parse_args()
    try:
        snapshots = (
            []
            if args.snapshot is None
            else [
                QuotaSnapshot.model_validate(item)
                for item in json.loads(args.snapshot.read_text())
            ]
        )
        result = asyncio.run(collect_report()) if args.collect else report(snapshots)
    except Exception:
        # Validation errors can contain entire input values: never echo them.
        parser.exit(
            2, "Quota report failed (snapshot or model policy); details suppressed.\n"
        )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
