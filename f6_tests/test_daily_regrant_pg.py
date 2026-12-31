"""Independent PG cases for the partial marked candidate; never run against prod.

Uses the existing explicitly disposable Unix-socket fixture. These tests are
written for later authorized PG execution; collection does not start a cluster.
No retirement/regrant acceptance is claimed by this candidate-only slice.
"""

import asyncio

import pytest
from sqlalchemy import text

from f6_tests.test_marked_stock_pg import database, local_cluster, script  # noqa: F401
from f6_tests.test_vk_durable import cluster  # noqa: F401


@pytest.mark.parametrize("shape", ["all_unknown", "live", "partial"])
@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("fresh", [False, True])
def test_t15_four_unknown_images_preserve_all_debits(
    local_cluster, shape, resume, fresh  # noqa: F811
):  # noqa: F811
    async def scenario():
        async with database(local_cluster, daily_installed=fresh) as db:
            # Apply only the new additive block, as on an existing installation.
            from pathlib import Path

            schema = Path("app/publication_queue/schema.sql").read_text()
            block = schema.split("-- BEGIN MARKED QUARANTINE V2 CANDIDATE\n")[1].split(
                "-- BEGIN STOCK READY TRANSFER V1"
            )[0]
            if not fresh:
                async with db.owner.begin() as conn:
                    await script(conn, block)
            job = await db.materialize(resume=resume, balance=5770 if resume else 100)
            await job.start()
            await job.caption()
            images = [
                await job.attempt(n) for n in range(1, 2 if shape == "partial" else 5)
            ]
            for wire in images[:3] if shape == "live" else images:
                assert (
                    await job.finish(
                        wire, None, fate="unknown", reason="transport_error"
                    )
                    == "unknown"
                )
            async with db.owner.connect() as conn:
                before = (
                    await conn.execute(
                        text("SELECT spent FROM publication_f6.stock_allowance")
                    )
                ).scalar_one()
                assert before == (730 if resume else 2) + len(images) * (
                    420 if resume else 5
                )
                rows = (
                    await conn.execute(
                        text(
                            "SELECT proof_digest FROM publication_f6.marked_generation_quarantine_candidate_v2"
                        )
                    )
                ).all()
                assert len(rows) == (1 if shape == "all_unknown" else 0)
                if rows:
                    assert len(rows[0].proof_digest) == 64
                # Preserve the old single-reserved view: it recognizes the
                # partial shape, but marked v2 admission must not use it.
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.generation_quarantine_candidate"
                        )
                    )
                ).scalar_one() == (1 if shape == "partial" else 0)
                assert (
                    await conn.execute(
                        text("SELECT spent FROM publication_f6.stock_allowance")
                    )
                ).scalar_one() == before
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.retired_control_valid WHERE target='stock-1'"
                        )
                    )
                ).scalar_one() == 0

    asyncio.run(scenario())


def test_t12_candidate_migration_is_exact_offline():
    from pathlib import Path

    marker = "-- BEGIN MARKED QUARANTINE V2 CANDIDATE\n"
    end = "-- END MARKED QUARANTINE V2 CANDIDATE\n"
    schema = Path("app/publication_queue/schema.sql").read_text()
    migration = Path("deploy/catruler-queue/stock-daily-regrant-v2.sql").read_text()
    assert (
        schema.split(marker)[1].split(end)[0]
        == migration.split(marker)[1].split(end)[0]
    )
    for pin in ("queue_database", "queue_oid", "queue_marker", "queue_owner"):
        assert f"current_setting('catruler.{pin}')" in migration
    assert migration.startswith("-- Owner supplies")
    assert migration.endswith("COMMIT;\n")


def test_t16_exact_retirement_archive_and_worker_role(local_cluster):  # noqa: F811
    from dataclasses import replace
    from datetime import UTC, datetime, timedelta
    from pathlib import Path
    from uuid import uuid4

    from sqlalchemy.exc import DBAPIError

    from tools.catruler_queue_install import (
        Plan,
        _retire_marked_control_v2,
        materialize,
    )

    async def scenario():
        async with database(local_cluster, daily_installed=False) as db:
            schema = Path("app/publication_queue/schema.sql").read_text()
            async with db.owner.begin() as conn:
                await script(
                    conn, schema.split("-- BEGIN MARKED QUARANTINE V2 CANDIDATE\n")[1]
                )
            job = await db.materialize(
                resume=True,
                balance=5770,
                publish_at=datetime.now(UTC) - timedelta(minutes=10),
            )
            await job.start()
            await job.caption()
            for ordinal in range(1, 5):
                wire = await job.attempt(ordinal)
                await job.finish(wire, None, fate="unknown", reason="transport_error")
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )
            async with db.owner.begin() as conn:
                assert (
                    await _retire_marked_control_v2(conn, admin, Plan(job.spec, ()))
                    == "retired"
                )
            async with db.worker.connect() as conn:
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.retired_control_valid WHERE target='stock-1'"
                        )
                    )
                ).scalar_one() == 1
                assert not (
                    await conn.execute(
                        text(
                            "SELECT has_table_privilege(current_user,'publication_f6.marked_retirement_v2','SELECT')"
                        )
                    )
                ).scalar_one()
            successor = replace(
                job.spec,
                due=job.spec.due + timedelta(hours=2),
                deadline=job.spec.deadline + timedelta(hours=2),
                occurrence=uuid4(),
            )
            assert (
                await materialize(db.owner, admin, Plan(successor, ()))
                == "materialized"
            )
            async with db.owner.begin() as conn:
                # A later root debit must not invalidate the historical receipt.
                await conn.execute(
                    text("UPDATE publication_f6.stock_allowance SET spent=4820")
                )
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.retired_control_valid WHERE target='stock-1'"
                        )
                    )
                ).scalar_one() == 1
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.stock_attempt WHERE target='stock-1'"
                        )
                    )
                ).scalar_one() == 5
            with pytest.raises(DBAPIError):
                async with db.owner.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE publication_f6.marked_retirement_v2 SET opening_spent=0"
                        )
                    )

    asyncio.run(scenario())


@pytest.mark.parametrize("fresh", [True, False])
@pytest.mark.parametrize("partial", [False, True])
def test_daily_regrant_nominal_shared_root(local_cluster, fresh, partial):  # noqa: F811
    from dataclasses import replace
    from datetime import UTC, datetime, timedelta
    from pathlib import Path
    from uuid import uuid4

    from f6_tests.test_marked_stock_pg import Appointment
    from tools.catruler_queue_install import Plan

    async def scenario():
        async with database(local_cluster, daily_installed=fresh) as db:
            async with db.owner.begin() as conn:
                if not fresh:
                    migration = Path(
                        "deploy/catruler-queue/stock-daily-regrant-v2.sql"
                    ).read_text()
                    oid = (
                        await conn.execute(
                            text(
                                "SELECT oid FROM pg_database WHERE datname=current_database()"
                            )
                        )
                    ).scalar_one()
                    migration = (
                        migration.replace(":'queue_database'", "'vk_test'")
                        .replace(":'queue_oid'", f"'{oid}'")
                        .replace(":'queue_marker'", "'synthetic-stock-fixture'")
                        .replace(":'queue_owner'", "'vk_owner'")
                    )
                    await script(conn, migration)
                await conn.execute(text("SET LOCAL search_path TO pg_catalog"))
                admission_sha = (
                    await conn.execute(
                        text(
                            """SELECT encode(sha256(convert_to(pg_get_viewdef('publication_f6.marked_generation_quarantine_candidate_v2'::regclass,false),'UTF8')),'hex')"""
                        )
                    )
                ).scalar_one()
                assert (
                    admission_sha
                    == "e0d0d9d02e614f5ff8c2bd48c1afb5071f7dd7994eff99aa1650688bb7fc53d6"
                )
            job = await db.materialize(
                resume=True,
                balance=5770,
                publish_at=datetime.now(UTC) - timedelta(minutes=10),
            )
            await job.start()
            await job.caption()
            for n in range(1, 2 if partial else 5):
                await job.finish(
                    await job.attempt(n), None, fate="unknown", reason="transport_error"
                )
            admin = dict(
                database="vk_test", role="vk_owner", marker="synthetic-stock-fixture"
            )
            from tools.catruler_queue_regrant import regrant

            spec = replace(
                job.spec,
                due=job.spec.due + timedelta(hours=2),
                deadline=job.spec.deadline + timedelta(hours=2),
                occurrence=uuid4(),
            )
            async with db.owner.connect() as conn:
                root = (
                    (
                        await conn.execute(
                            text("SELECT * FROM publication_f6.stock_allowance")
                        )
                    )
                    .mappings()
                    .one()
                )
            evidence = dict(
                provider=root["provider"],
                account=root["account"],
                pool=root["pool"],
                day=root["utc_day"].isoformat(),
                units=root["units"],
                balance=5770,
                spent=1150 if partial else 2410,
                coverage="isolated",
                observed=(datetime.now(UTC) - timedelta(seconds=1)).isoformat(),
                expires=spec.deadline.isoformat(),
                absolute_ceiling=4820,
                predecessor_mode="marked_quarantined",
            )
            operation = uuid4()
            if partial:
                from app.publication_queue.runtime import RuntimeDeniedError

                # The time window has elapsed and legacy shape is recognized,
                # but the v2 marked owner transaction must roll back fully.
                assert await db.seen(
                    "SELECT count(*) FROM publication_f6.generation_quarantine_candidate"
                ) == [(1,)]
                with pytest.raises(RuntimeDeniedError):
                    await regrant(
                        db.owner,
                        admin,
                        Plan(job.spec, ()),
                        Plan(spec, ()),
                        evidence,
                        operation,
                    )
                assert await db.seen(
                    "SELECT spent,balance FROM publication_f6.stock_allowance"
                ) == [(1150, 5770)]
                assert await db.seen(
                    "SELECT count(*) FROM publication_f6.retired_control"
                ) == [(0,)]
                async with db.owner.begin() as inspection:
                    await inspection.execute(text("SET TRANSACTION READ ONLY"))
                    assert (
                        await inspection.execute(
                            text(
                                "SELECT count(*) FROM publication_f6.stock_daily_regrant_v2"
                            )
                        )
                    ).scalar_one() == 0
                assert await db.seen(
                    "SELECT count(*) FROM publication_f6.stock_scope"
                ) == [(1,)]
                assert await db.seen(
                    "SELECT enabled FROM publication_f6.runtime_arm WHERE target=:target",
                    target=job.spec.target,
                ) == [(True,)]
                return
            # Unknown generation is never sufficient confirmation evidence.
            with pytest.raises(Exception):
                await regrant(
                    db.owner,
                    admin,
                    Plan(job.spec, ()),
                    Plan(spec, ()),
                    evidence | {"predecessor_mode": "confirmed_exact"},
                    uuid4(),
                )
            assert await db.seen(
                "SELECT spent,balance FROM publication_f6.stock_allowance"
            ) == [(2410, 5770)]
            result = await regrant(
                db.owner, admin, Plan(job.spec, ()), Plan(spec, ()), evidence, operation
            )
            assert (
                await regrant(
                    db.owner,
                    admin,
                    Plan(job.spec, ()),
                    Plan(spec, ()),
                    evidence,
                    operation,
                )
                == result
            )
            with pytest.raises(Exception):
                await regrant(
                    db.owner,
                    admin,
                    Plan(job.spec, ()),
                    Plan(spec, ()),
                    evidence | {"absolute_ceiling": 5770},
                    operation,
                )
            async with db.owner.connect() as conn:
                assert (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.stock_daily_regrant_v2"
                        )
                    )
                ).scalar_one() == 1
            assert await db.seen(
                "SELECT spent,balance FROM publication_f6.stock_allowance"
            ) == [(2410, 5770)]
            p = result["receipt"]
            successor = Appointment(db.worker, spec, spec.prepare_at)
            successor.grant = p["grant_digest"]
            await successor.start()
            await successor.caption()
            for n in range(1, 5):
                await successor.finish(
                    await successor.attempt(n),
                    None,
                    fate="definitive" if n == 4 else "unknown",
                    reason="transport_error",
                )
            from app.publication_queue.prep_worker import PrepBlockedError

            with pytest.raises(PrepBlockedError):
                await successor.attempt(4, 2)
            assert (
                await db.seen(
                    "SELECT spent,balance FROM publication_f6.stock_allowance"
                )
            ) == [(4820, 5770)]
            assert (
                await db.seen("SELECT count(*) FROM publication_f6.stock_attempt")
            ) == [(10,)]

    asyncio.run(scenario())
