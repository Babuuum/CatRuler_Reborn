"""Explicit read-only operator DB policy boundary; never loads app Settings/dotenv."""

import os
from contextlib import asynccontextmanager

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.services.model_availability_service import ensure_enabled


@asynccontextmanager
async def policy_database():
    target = os.environ.get("CATRULER_OPERATOR_DATABASE_URL", "")
    try:
        url = make_url(target)
        if url.drivername != "postgresql+asyncpg" or not url.database or not url.host:
            raise ValueError
    except Exception:
        raise ValueError("Explicit operator PostgreSQL target is required") from None
    engine = create_async_engine(
        target, echo=False, hide_parameters=True, poolclass=NullPool
    )
    try:
        async with async_sessionmaker(engine)() as db:
            yield db
    finally:
        await engine.dispose()


async def require_model(db, key, *, image=False):
    if db is None:
        raise ValueError("Explicit policy database is required")
    await ensure_enabled(db, {"image" if image else "text": key})
