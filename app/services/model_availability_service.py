"""Fail-closed global policy, independent of user plans and provider credentials."""

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.generation_models import (
    EXPLICIT_ENABLE_MODEL_KEYS,
    IMAGE_MODEL_KEYS,
    TEXT_MODEL_KEYS,
)
from app.repositories import model_availability_repo

MODEL_KEYS = {"text": TEXT_MODEL_KEYS, "image": IMAGE_MODEL_KEYS}
PUBLIC_REASONS = ("maintenance", "unavailable", "free_unverified")


def validate_selection(kind: str, model_key: str) -> None:
    if kind not in MODEL_KEYS or model_key not in MODEL_KEYS[kind]:
        raise ValueError("Unknown model selection")


def validate_override(
    kind: str, model_key: str, enabled: bool, reason: str | None
) -> None:
    validate_selection(kind, model_key)
    if not isinstance(enabled, bool):
        raise ValueError("Enabled must be boolean")
    if (enabled and reason is not None) or (
        not enabled and reason not in PUBLIC_REASONS
    ):
        raise ValueError("Disable requires a public reason; enable clears it")


async def _overrides(db: AsyncSession, selections: dict[str, list[str]]):
    try:
        return await model_availability_repo.get_overrides(db, selections)
    except Exception:
        # Clear an aborted read transaction before a caller releases its quota.
        try:
            await db.rollback()
        except Exception:
            pass
        # Never include DB diagnostics, SQL parameters or connection details.
        raise HTTPException(
            status_code=503, detail={"code": "model_availability_unavailable"}
        ) from None


async def ensure_enabled(db: AsyncSession, selections: dict[str, str]) -> None:
    for kind, key in selections.items():
        try:
            validate_selection(kind, key)
        except ValueError:
            raise HTTPException(
                status_code=422,
                detail={"code": "invalid_model_selection", "kind": kind},
            ) from None
    if not selections:
        return
    rows = await _overrides(db, {kind: [key] for kind, key in selections.items()})
    disabled = {(row.kind, row.model_key): row for row in rows if not row.enabled}
    enabled = {(row.kind, row.model_key) for row in rows if row.enabled}
    for kind, key in selections.items():
        row = disabled.get((kind, key))
        if row or (key in EXPLICIT_ENABLE_MODEL_KEYS and (kind, key) not in enabled):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "model_disabled",
                    "kind": kind,
                    "reason": row.reason if row else "free_unverified",
                },
            )


async def get_catalog(db: AsyncSession) -> dict[str, list[str]]:
    rows = await _overrides(db, {kind: list(keys) for kind, keys in MODEL_KEYS.items()})
    disabled = {(row.kind, row.model_key) for row in rows if not row.enabled}
    enabled = {(row.kind, row.model_key) for row in rows if row.enabled}
    return {
        f"{kind}_model_keys": [
            key
            for key in keys
            if (kind, key) not in disabled
            and (key not in EXPLICIT_ENABLE_MODEL_KEYS or (kind, key) in enabled)
        ]
        for kind, keys in MODEL_KEYS.items()
    }


async def set_global_override(
    db: AsyncSession, *, kind: str, model_key: str, enabled: bool, reason: str | None
) -> None:
    validate_override(kind, model_key, enabled, reason)
    try:
        await model_availability_repo.set_override(
            db, kind=kind, model_key=model_key, enabled=enabled, reason=reason
        )
        await db.commit()
    except Exception:
        await db.rollback()
        raise
