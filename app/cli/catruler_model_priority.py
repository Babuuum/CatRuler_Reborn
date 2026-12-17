"""Operator-only replacement of both CatRuler model priority chains."""

import argparse
import asyncio
import os
import sys
from uuid import UUID

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.cli.model_availability import OperatorParser
from app.services.catruler_model_priority import (
    replace_model_priorities,
    validate_chain,
)


async def _apply(target: str, args: argparse.Namespace) -> None:
    engine = create_async_engine(
        target, echo=False, hide_parameters=True, poolclass=NullPool
    )
    try:
        async with async_sessionmaker(engine)() as db:
            await replace_model_priorities(
                db,
                channel_id=args.channel,
                owner_id=args.owner,
                text=args.text,
                image=args.image,
            )
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = OperatorParser(description=__doc__)
    parser.add_argument("--channel", type=UUID, required=True)
    parser.add_argument("--owner", type=UUID, required=True)
    parser.add_argument("--text", nargs="*", required=True, metavar="MODEL")
    parser.add_argument("--image", nargs="*", required=True, metavar="MODEL")
    args = parser.parse_args(argv)
    args.text, args.image = tuple(args.text), tuple(args.image)
    target = os.environ.get("CATRULER_OPERATOR_DATABASE_URL", "")
    try:
        validate_chain("text", args.text)
        validate_chain("image", args.image)
        url = make_url(target)
        if url.drivername != "postgresql+asyncpg" or not url.database or not url.host:
            raise ValueError
    except Exception:
        print("Invalid chains or explicit PostgreSQL target missing.", file=sys.stderr)
        return 2
    try:
        asyncio.run(_apply(target, args))
    except Exception:
        print("CatRuler model priorities update failed.", file=sys.stderr)
        return 1
    print("CatRuler model priorities updated.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
