"""F16 admission parity; all connections are in-memory fakes."""

import asyncio
import hashlib

import pytest

from app.publication_queue import retention_catalog as catalog
from app.publication_queue import vk_queue
from tools import catruler_photo_retention as runner


@pytest.mark.parametrize(
    "status,pin,mode,expected",
    [
        ("absent", "bare-pin", "bare", True),
        ("absent", "admin-pin", "admin", True),
        ("absent", None, "bare", False),
        ("absent", "bare-pin", "admin", False),
        ("recovery", None, "bare", True),
        ("recovery", None, "admin", False),
        ("hold", "bare-pin", "bare", False),
        (None, "bare-pin", "bare", False),
    ],
)
def test_admission_pairs(status, pin, mode, expected):
    assert (
        catalog.recovery_catalog_admitted(
            status, pin, mode, (("bare-pin", "bare"), ("admin-pin", "admin"))
        )
        is expected
    )


def test_exact_query_and_shared_callers():
    assert hashlib.sha256(catalog.RECOVERY_DEFINITION_SQL.encode()).hexdigest() == (
        "be6284e3bc656c9443719e3baa204d0a5bfe3365f37970b45d0ca7ff6ad87525"
    )
    assert runner.RECOVERY_CATALOG_SQL == vk_queue.RECOVERY_CATALOG_SQL
    assert catalog.RECOVERY_DEFINITION_SHA in catalog.RECOVERY_CATALOG_SQL
    assert catalog.RECOVERY_RAW_RETENTION_SHA in catalog.RECOVERY_CATALOG_SQL
    assert "observer" not in catalog.RECOVERY_CATALOG_SQL


@pytest.mark.parametrize(
    "status,mode,expected",
    [
        ("recovery", "bare", True),
        ("recovery", "admin", False),
        ("hold", "bare", False),
        ("absent", "bare", False),
    ],
)
def test_runtime_keeps_role_checks_and_restores_search_path(
    monkeypatch, status, mode, expected
):
    calls = []

    class Result:
        def __init__(self, value):
            self.value = value

        def scalar_one(self):
            return self.value

    async def execute(conn, sql, **kwargs):
        calls.append((sql, kwargs))
        if sql == catalog.RECOVERY_CATALOG_SQL:
            return Result(status)
        if sql == vk_queue._RETENTION_ADMIN_MODE_SQL:
            return Result(mode)
        if "current_setting" in sql:
            return Result("original")
        return Result(True)

    async def normalized(conn, **kwargs):
        return None

    monkeypatch.setattr(vk_queue, "execute", execute)
    monkeypatch.setattr(vk_queue, "retention_catalog_sha", normalized)
    assert (
        asyncio.run(vk_queue.retention_identity_ready(object(), require_writer=True))
        is expected
    )
    assert any(args.get("previous") == "original" for _, args in calls)
    assert (
        any(
            "photo_retention_scope" in sql
            for sql, _ in calls
            if sql != catalog.RECOVERY_CATALOG_SQL
        )
        is expected
    )
