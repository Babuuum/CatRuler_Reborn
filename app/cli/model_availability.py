"""Operator-only CLI. Database access is its authority; no HTTP write endpoint."""

import argparse
import asyncio
import os
import sys

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.services.model_availability_service import (
    PUBLIC_REASONS,
    set_global_override,
    validate_override,
)


class OperatorParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # Invalid arguments may accidentally contain credentials. Do not echo them.
        self.print_usage(sys.stderr)
        self.exit(2, "Invalid operator arguments. See --help.\n")


async def _apply(target: str, args: argparse.Namespace) -> None:
    engine = create_async_engine(
        target, echo=False, hide_parameters=True, poolclass=NullPool
    )
    try:
        async with async_sessionmaker(engine)() as db:
            await set_global_override(
                db,
                kind=args.kind,
                model_key=args.model_key,
                enabled=args.action == "enable",
                reason=args.reason,
            )
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = OperatorParser(
        description="Change global model availability (operator DB access required)"
    )
    parser.add_argument(
        "--global", dest="global_action", action="store_true", required=True
    )
    parser.add_argument("action", choices=("enable", "disable"))
    parser.add_argument("kind", choices=("text", "image"))
    parser.add_argument("model_key")
    parser.add_argument("--reason", choices=PUBLIC_REASONS)
    args = parser.parse_args(argv)
    try:
        validate_override(
            args.kind, args.model_key, args.action == "enable", args.reason
        )
    except ValueError:
        print("Invalid model or public reason for action.", file=sys.stderr)
        return 2
    # Dedicated explicit environment input only; never load Settings or dotenv.
    target = os.environ.get("CATRULER_OPERATOR_DATABASE_URL", "")
    try:
        url = make_url(target)
        if url.drivername != "postgresql+asyncpg" or not url.database or not url.host:
            raise ValueError
    except Exception:
        print("Explicit operator PostgreSQL target is required.", file=sys.stderr)
        return 2
    try:
        asyncio.run(_apply(target, args))
    except Exception:
        print("Global model availability update failed.", file=sys.stderr)
        return 1
    print("Global model availability updated.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
