"""Run only after root verifies the disposable PostgreSQL fixture target."""

import asyncio

import pytest
from fastapi import HTTPException

from app.repositories import model_availability_repo as repo
from app.services import model_availability_service as policy


@pytest.mark.asyncio
async def test_override_persists_idempotently_and_enable_clears_reason(session_maker):
    async with session_maker() as db:
        await policy.set_global_override(
            db, kind="text", model_key="or_gemini", enabled=False, reason="maintenance"
        )
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"text": ["or_gemini"]})
        first = rows[0].updated_at
        assert first.tzinfo is not None
        assert rows[0].reason == "maintenance" and not rows[0].enabled
        await policy.set_global_override(
            db, kind="text", model_key="or_gemini", enabled=False, reason="maintenance"
        )
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"text": ["or_gemini"]})
        assert len(rows) == 1 and rows[0].updated_at == first
        assert "or_gemini" not in (await policy.get_catalog(db))["text_model_keys"]
        with pytest.raises(HTTPException) as error:
            await policy.ensure_enabled(db, {"text": "or_gemini"})
        assert error.value.status_code == 409
        await policy.set_global_override(
            db, kind="text", model_key="or_gemini", enabled=True, reason=None
        )
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"text": ["or_gemini"]})
        assert rows[0].enabled and rows[0].reason is None
        assert "or_gemini" in (await policy.get_catalog(db))["text_model_keys"]
        await policy.ensure_enabled(db, {"text": "or_gemini"})


@pytest.mark.asyncio
async def test_concurrent_identical_toggles_preserve_unique_row_and_timestamp(
    session_maker,
):
    async def disable():
        async with session_maker() as db:
            await policy.set_global_override(
                db,
                kind="image",
                model_key="pollen_flux",
                enabled=False,
                reason="unavailable",
            )

    await disable()
    async with session_maker() as db:
        first = (await repo.get_overrides(db, {"image": ["pollen_flux"]}))[0].updated_at
    await asyncio.gather(*(disable() for _ in range(4)))
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"image": ["pollen_flux"]})
        assert len(rows) == 1 and rows[0].updated_at == first


@pytest.mark.asyncio
async def test_second_read_observes_committed_disable_in_same_session(session_maker):
    async with session_maker() as reader:
        # Includes an existing enabled identity-map object, not just missing rows.
        await policy.set_global_override(
            reader, kind="image", model_key="pollen_flux", enabled=True, reason=None
        )
        rows = await repo.get_overrides(reader, {"image": ["pollen_flux"]})
        assert rows[0].enabled
        async with session_maker() as writer:
            await policy.set_global_override(
                writer,
                kind="image",
                model_key="pollen_flux",
                enabled=False,
                reason="maintenance",
            )
        with pytest.raises(HTTPException) as error:
            await policy.ensure_enabled(reader, {"image": "pollen_flux"})
        assert error.value.status_code == 409


async def _run_revision(db_engine, function):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    def run(connection):
        with Operations.context(MigrationContext.configure(connection)):
            function()

    async with db_engine.begin() as connection:
        await connection.run_sync(run)


def _pollinations_migration():
    import importlib.util
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[2]
        / "alembic"
        / "versions"
        / "f85a40e62cc7_enable_default_pollinations_flux.py"
    )
    spec = importlib.util.spec_from_file_location("pollinations_migration", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


@pytest.mark.asyncio
async def test_pollinations_default_scope_and_rollback(db_engine, session_maker):
    migration = _pollinations_migration()
    keys = ["pollen_flux", "pollen_flux_realism", "pollen_turbo"]
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"image": keys})
        assert {(r.model_key, r.enabled, r.reason) for r in rows} == {
            ("pollen_flux", True, None),
            ("pollen_flux_realism", False, "free_unverified"),
            ("pollen_turbo", False, "free_unverified"),
        }
        await policy.ensure_enabled(db, {"image": "pollen_flux"})
        for key in keys[1:]:
            with pytest.raises(HTTPException) as exc:
                await policy.ensure_enabled(db, {"image": key})
            assert exc.value.status_code == 409
    await _run_revision(db_engine, migration.downgrade)
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"image": keys})
        assert len(rows) == 3 and all(not row.enabled for row in rows)
    await _run_revision(db_engine, migration.upgrade)
    async with session_maker() as db:
        await policy.set_global_override(
            db,
            kind="image",
            model_key="pollen_flux",
            enabled=False,
            reason="maintenance",
        )
        await policy.set_global_override(
            db, kind="image", model_key="pollen_flux_realism", enabled=True, reason=None
        )
    await _run_revision(db_engine, migration.downgrade)
    await _run_revision(db_engine, migration.upgrade)
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"image": keys})
        assert {(r.model_key, r.enabled, r.reason) for r in rows} == {
            ("pollen_flux", False, "maintenance"),
            ("pollen_flux_realism", True, None),
            ("pollen_turbo", False, "free_unverified"),
        }


@pytest.mark.asyncio
async def test_seeded_rows_empty_catalog_and_repeat_preserves_operator_enable(
    db_engine, session_maker
):
    from tests.unit.test_model_availability_schema import (
        load_foundation_seed_migration,
        load_seed_migration,
    )

    migration = load_seed_migration()
    await _run_revision(db_engine, _pollinations_migration().downgrade)
    async with session_maker() as db:
        rows = await repo.get_overrides(
            db, {k: list(v) for k, v in policy.MODEL_KEYS.items()}
        )
        assert {(r.kind, r.model_key, r.reason) for r in rows} == set(
            migration.SEEDS
        ) | {
            (kind, key, "free_unverified")
            for kind, key in load_foundation_seed_migration().SEEDS
        }
        assert all(not r.enabled for r in rows)
        original = {(r.kind, r.model_key): r.updated_at for r in rows}
        assert await policy.get_catalog(db) == {
            "text_model_keys": ["or_gemma4_free"],
            "image_model_keys": [],
        }
        await policy.set_global_override(
            db, kind="image", model_key="pollen_flux", enabled=True, reason=None
        )
    await _run_revision(db_engine, migration.seed_initial_policy)
    await _run_revision(db_engine, migration.seed_initial_policy)
    async with session_maker() as db:
        rows = await repo.get_overrides(
            db, {k: list(v) for k, v in policy.MODEL_KEYS.items()}
        )
        assert len(rows) == 15
        for row in rows:
            if row.model_key == "pollen_flux":
                assert row.enabled and row.reason is None
            else:
                assert row.updated_at == original[(row.kind, row.model_key)]
        assert (await policy.get_catalog(db))["image_model_keys"] == ["pollen_flux"]


@pytest.mark.asyncio
async def test_seed_downgrade_and_reupgrade_preserve_operator_changes(
    db_engine, session_maker
):
    from tests.unit.test_model_availability_schema import (
        load_foundation_seed_migration,
        load_seed_migration,
    )

    migration = load_seed_migration()
    # Downgrade availability descendants before checking their historical seed.
    await _run_revision(db_engine, _pollinations_migration().downgrade)
    await _run_revision(db_engine, load_foundation_seed_migration().downgrade)
    # Return to the parent schema, then add a pre-existing explicit override.
    await _run_revision(db_engine, migration.downgrade)
    async with session_maker() as db:
        assert (
            await repo.get_overrides(
                db, {k: list(v) for k, v in policy.MODEL_KEYS.items()}
            )
            == []
        )
        await policy.set_global_override(
            db, kind="text", model_key="hf_qwen", enabled=False, reason="maintenance"
        )
    await _run_revision(db_engine, migration.upgrade)
    async with session_maker() as db:
        await policy.set_global_override(
            db, kind="image", model_key="pollen_flux", enabled=True, reason=None
        )
        await policy.set_global_override(
            db, kind="text", model_key="hf_phi", enabled=False, reason="maintenance"
        )
        await policy.set_global_override(
            db,
            kind="image",
            model_key="hf_sd_spaces",
            enabled=False,
            reason="unavailable",
        )
        await policy.set_global_override(
            db,
            kind="image",
            model_key="hf_sd_spaces",
            enabled=False,
            reason="free_unverified",
        )
    await _run_revision(db_engine, migration.downgrade)
    async with session_maker() as db:
        rows = await repo.get_overrides(
            db, {k: list(v) for k, v in policy.MODEL_KEYS.items()}
        )
        assert {(r.model_key, r.enabled, r.reason) for r in rows} == {
            ("hf_qwen", False, "maintenance"),
            ("hf_phi", False, "maintenance"),
            ("pollen_flux", True, None),
            ("hf_sd_spaces", False, "unavailable"),
        }
    await _run_revision(db_engine, migration.upgrade)
    async with session_maker() as db:
        rows = await repo.get_overrides(db, {"image": ["pollen_flux"]})
        assert rows[0].enabled and rows[0].reason is None


@pytest.mark.asyncio
async def test_operator_write_is_rolled_back_by_database(session_maker):
    async with session_maker() as db:
        await repo.set_override(
            db,
            kind="image",
            model_key="pollen_flux",
            enabled=False,
            reason="maintenance",
        )
        await db.rollback()
    async with session_maker() as db:
        row = (await repo.get_overrides(db, {"image": ["pollen_flux"]}))[0]
        assert row.enabled and row.reason is None


@pytest.mark.asyncio
async def test_foundation_seed_repeat_and_scoped_downgrade(db_engine, session_maker):
    from sqlalchemy import text

    from tests.unit.test_model_availability_schema import load_foundation_seed_migration

    migration = load_foundation_seed_migration()
    async with session_maker() as db:
        initial_ledger = (
            await db.execute(
                text(
                    "SELECT * FROM model_availability_initial_seed ORDER BY kind, model_key"
                )
            )
        ).all()
        rows = await repo.get_overrides(
            db, {k: list(v) for k, v in policy.MODEL_KEYS.items()}
        )
        original = {(r.kind, r.model_key): r.updated_at for r in rows}
        await policy.set_global_override(
            db, kind="text", model_key="cf_glm_flash", enabled=True, reason=None
        )
        await policy.set_global_override(
            db,
            kind="image",
            model_key="cf_flux_schnell",
            enabled=False,
            reason="maintenance",
        )
    await _run_revision(db_engine, migration.seed_foundation_policy)
    await _run_revision(db_engine, migration.seed_foundation_policy)
    async with session_maker() as db:
        assert (await policy.get_catalog(db))["text_model_keys"] == [
            "or_gemma4_free",
            "cf_glm_flash",
        ]
        for kind, key in migration.SEEDS:
            record = (await repo.get_overrides(db, {kind: [key]}))[0]
            if key not in {"cf_glm_flash", "cf_flux_schnell"}:
                assert record.updated_at == original[(kind, key)]
    await _run_revision(db_engine, migration.downgrade)
    async with session_maker() as db:
        remaining = await repo.get_overrides(
            db,
            {
                "text": ["cf_glm_flash"],
                "image": ["cf_flux_klein", "cf_flux_schnell", "kandinsky_k6"],
            },
        )
        assert {(r.model_key, r.enabled, r.reason) for r in remaining} == {
            ("cf_glm_flash", True, None),
            ("cf_flux_schnell", False, "maintenance"),
        }
        with pytest.raises(HTTPException):
            await policy.ensure_enabled(db, {"image": "cf_flux_klein"})
        assert (
            await db.execute(
                text(
                    "SELECT * FROM model_availability_initial_seed ORDER BY kind, model_key"
                )
            )
        ).all() == initial_ledger
    # Pre-existing overrides must survive upgrade and its next downgrade too.
    await _run_revision(db_engine, migration.upgrade)
    await _run_revision(db_engine, migration.downgrade)
    async with session_maker() as db:
        rows = await repo.get_overrides(
            db, {"text": ["cf_glm_flash"], "image": ["cf_flux_schnell"]}
        )
        assert {(r.model_key, r.enabled, r.reason) for r in rows} == {
            ("cf_glm_flash", True, None),
            ("cf_flux_schnell", False, "maintenance"),
        }
