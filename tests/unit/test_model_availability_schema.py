"""Offline schema and PostgreSQL statement checks; never execute Alembic env/SQL."""

import ast
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy import MetaData, Table
from sqlalchemy.dialects import postgresql

from app.core.db.models.model_availability import ModelAvailability
from app.repositories import model_availability_repo as repo

MIGRATION = (
    Path(__file__).resolve().parents[2]
    / "alembic/versions/7b3d2e8a610f_add_model_availability.py"
)


def test_migration_matches_model_and_only_creates_override_table(monkeypatch):
    spec = importlib.util.spec_from_file_location("availability_migration", MIGRATION)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    recorder = SimpleNamespace(create_table=Mock(), drop_table=Mock())
    monkeypatch.setattr(migration, "op", recorder)
    migration.upgrade()
    name, *columns = recorder.create_table.call_args.args
    assert name == "model_availability"
    table = Table(name, MetaData(), *columns)
    expected = ModelAvailability.__table__
    assert [
        (c.name, str(c.type), c.nullable, c.primary_key) for c in table.columns
    ] == [(c.name, str(c.type), c.nullable, c.primary_key) for c in expected.columns]
    # Parent constraint is intentionally unchanged; the next revision expands it.
    old_checks = {str(c.sqltext) for c in table.constraints if hasattr(c, "sqltext")}
    new_checks = {str(c.sqltext) for c in expected.constraints if hasattr(c, "sqltext")}
    assert {c.replace(", 'free_unverified'", "") for c in new_checks} == old_checks
    assert table.c.updated_at.type.timezone
    assert str(table.c.updated_at.server_default.arg) == "now()"
    migration.downgrade()
    recorder.drop_table.assert_called_once_with("model_availability")
    assert migration.down_revision == "5e2a7b1c4d90"
    # Parse revision identifiers only; never import env.py or existing migrations.
    parents = set()
    revisions = set()
    for path in MIGRATION.parent.glob("*.py"):
        for node in ast.parse(path.read_text()).body:
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.target.id == "revision":
                    revisions.add(ast.literal_eval(node.value))
                if node.target.id == "down_revision" and isinstance(
                    node.value, ast.Constant
                ):
                    parents.add(ast.literal_eval(node.value))
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id == "revision":
                        revisions.add(ast.literal_eval(node.value))
                    if isinstance(target, ast.Name) and target.id == "down_revision":
                        parents.add(ast.literal_eval(node.value))
    assert revisions - parents == {"620fc1579fbd"}


@pytest.mark.asyncio
async def test_postgres_upsert_has_atomic_noop_predicate():
    db = SimpleNamespace(execute=AsyncMock())
    await repo.set_override(
        db, kind="text", model_key="or_gemini", enabled=False, reason="maintenance"
    )
    statement = db.execute.await_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (kind, model_key) DO UPDATE" in sql
    assert "updated_at = now()" in sql
    assert "IS DISTINCT FROM" in sql and "WHERE" in sql
    assert sql.count("IS DISTINCT FROM") == 2


@pytest.mark.asyncio
async def test_repository_returns_objects_and_refreshes_policy():
    row = ModelAvailability(kind="text", model_key="or_gemini", enabled=True)
    result = Mock()
    result.scalars.return_value.all.return_value = [row]
    db = SimpleNamespace(execute=AsyncMock(return_value=result))
    assert await repo.get_overrides(
        db, {"text": ["or_gemini"], "image": ["pollen_flux"]}
    ) == [row]
    statement = db.execute.await_args.args[0]
    assert statement.get_execution_options()["populate_existing"] is True
    assert "model_availability.kind, model_availability.model_key" in str(statement)


def load_seed_migration():
    path = MIGRATION.with_name("91d4f7a2c830_seed_initial_model_policy.py")
    spec = importlib.util.spec_from_file_location("seed_policy_migration", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


def test_seed_policy_is_scoped_insert_only_and_has_guarded_downgrade(monkeypatch):
    migration = load_seed_migration()
    recorder = Mock()
    monkeypatch.setattr(migration, "op", recorder)
    migration.upgrade()
    assert migration.down_revision == "7b3d2e8a610f"
    assert len(migration.SEEDS) == 10
    assert sum(reason == "free_unverified" for _, _, reason in migration.SEEDS) == 8
    assert {key for _, key, reason in migration.SEEDS if reason == "unavailable"} == {
        "or_gemini",
        "or_mistral",
    }
    assert "or_gemma4_free" not in {key for _, key, _ in migration.SEEDS}
    for call in recorder.execute.call_args_list:
        sql = str(call.args[0])
        assert "ON CONFLICT (kind, model_key) DO NOTHING" in sql
        assert "DO UPDATE" not in sql
    assert recorder.execute.call_count == 10
    recorder.reset_mock()
    migration.downgrade()
    sql = str(recorder.execute.call_args_list[0].args[0])
    assert "policy.updated_at = seed.updated_at" in sql
    assert "policy.reason = seed.reason" in sql and "NOT policy.enabled" in sql
    assert migration.NEW_CHECK in {
        str(c.sqltext)
        for c in ModelAvailability.__table__.constraints
        if hasattr(c, "sqltext")
    }


def test_autogenerate_preserves_only_migration_owned_ledger():
    # Extract the pure predicate without importing env.py or reaching a DB.
    path = MIGRATION.parent.parent / "env.py"
    tree = ast.parse(path.read_text())
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "include_object"
    )
    namespace = {}
    exec(
        compile(ast.Module(body=[function], type_ignores=[]), str(path), "exec"),
        namespace,
    )
    include = namespace["include_object"]
    assert not include(None, "model_availability_initial_seed", "table", True, None)
    assert not include(None, "model_availability_foundation_seed", "table", True, None)
    assert include(None, "model_availability", "table", True, None)
    assert include(None, "other_unmanaged", "table", True, None)
    assert include(None, "model_availability_initial_seed", "column", True, None)
    assert include(None, "model_availability_initial_seed", "table", False, None)
    assert include(None, "model_availability_initial_seed", "table", True, object())
    configure_calls = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == "configure"
    ]
    assert len(configure_calls) == 2
    assert all(
        any(k.arg == "include_object" for k in n.keywords) for n in configure_calls
    )


def load_foundation_seed_migration():
    path = MIGRATION.with_name("a2c7d91e640b_seed_foundation_model_policy.py")
    spec = importlib.util.spec_from_file_location("foundation_policy_migration", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


def test_foundation_seed_preserves_existing_ledger_and_operator_rows(monkeypatch):
    from app.core.generation_models import EXPLICIT_ENABLE_MODEL_KEYS

    migration = load_foundation_seed_migration()
    recorder = Mock()
    monkeypatch.setattr(migration, "op", recorder)
    migration.upgrade()
    assert migration.down_revision == "91d4f7a2c830"
    seeded = {key for _, key in migration.SEEDS}
    followup_routes = {"google_gemini_flash_lite", "gigachat_2"}
    assert seeded.isdisjoint(followup_routes)
    assert seeded | followup_routes == EXPLICIT_ENABLE_MODEL_KEYS
    recorder.create_table.assert_called_once()
    assert recorder.create_table.call_args.args[0] == migration.LEDGER
    assert recorder.execute.call_count == 5
    for call in recorder.execute.call_args_list:
        sql = str(call.args[0])
        assert "ON CONFLICT (kind, model_key) DO NOTHING" in sql
        assert "DO UPDATE" not in sql
        assert "model_availability_initial_seed" not in sql
        assert "false, 'free_unverified'" in sql
    recorder.reset_mock()
    migration.downgrade()
    sql = str(recorder.execute.call_args.args[0])
    assert "policy.updated_at = seed.updated_at" in sql
    assert "policy.reason = seed.reason" in sql and "NOT policy.enabled" in sql
    assert "model_availability_initial_seed" not in sql
    recorder.drop_table.assert_called_once_with(migration.LEDGER)
