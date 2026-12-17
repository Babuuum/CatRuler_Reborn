"""Read local inference analytics from an explicitly selected operator database."""

import argparse
import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace

from app.core.services.generation.post_generator import (
    build_image_registry,
    build_text_registry,
)
from app.repositories import model_usage_repo as repo
from tools.model_policy import policy_database


def model_routes():
    config = SimpleNamespace(
        OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
    )
    return [
        repo.ModelRoute(kind, key, entry.provider, entry.model)
        for kind, registry in (
            ("text", build_text_registry(config)),
            ("image", build_image_registry(config)),
        )
        for key, entry in registry.items()
    ]


async def read(routes):
    async with policy_database() as db:
        async with db.begin():
            # No mutations and one consistent snapshot across the model rows.
            from sqlalchemy import text

            await db.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            now = datetime.now(UTC)
            return [await repo.report(db, route, now) for route in routes]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    routes = model_routes()
    parser.add_argument(
        "--model", choices=sorted({route.model_key for route in routes})
    )
    args = parser.parse_args(argv)
    selected = [route for route in routes if args.model in (None, route.model_key)]
    try:
        result = asyncio.run(read(selected))
    except Exception:
        print(json.dumps({"status": "unavailable", "reason": "analytics_read_failed"}))
        return 2
    print(
        json.dumps(
            {
                "type": "local_inference_attempts",
                "provider_quota": False,
                "models": result,
            },
            default=str,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
