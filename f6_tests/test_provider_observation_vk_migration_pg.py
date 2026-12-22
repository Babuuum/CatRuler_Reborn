"""One isolated PG16 fixture for VK-only telemetry constraint migration."""

import asyncio
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.generation.observation import (
    VK_ONLY_STAGES,
    Channel,
    Model,
    Observer,
    Route,
    Scope,
    Signal,
    Stage,
    StorageScope,
)
from app.publication_queue.observation_lane import Store, _decode
from f6_tests.test_modelscope_ranked_durable import PROMPT, provider, ranked, wire
from f6_tests.test_provider_observation_cf_migration_pg import (
    acl_and_other_constraints,
    persisted,
)
from f6_tests.test_provider_observation_persistence_pg import (
    apply,
    business_snapshot,
    setup,
)
from f6_tests.test_provider_observation_pg import generator
from f6_tests.test_vk_durable import cluster as source_cluster
from f6_tests.test_vk_durable import scenario

cluster = source_cluster
ROOT = Path("deploy/provider-observation")
OLD_PAIRS = (
    (Route.QUEUE, None, Stage.OPERATION),
    (Route.CF_CAPTION, Model.CF_GLM, Stage.CF_CAPTION),
    (Route.CF_IMAGE, Model.CF_KLEIN, Stage.CF_IMAGE),
    (Route.CF_BILLING, None, Stage.BILLING_MARKER),
    (Route.MODELSCOPE_RANKED, Model.QWEN, Stage.OPERATION),
    (Route.MODELSCOPE_LEGACY, Model.QWEN, Stage.OPERATION),
    (Route.GIGACHAT_PERS, Model.GIGA_LITE, Stage.OPERATION),
)
EXCLUSIVE = tuple(sorted(VK_ONLY_STAGES, key=lambda stage: stage.value))


def records(binding, triples):
    ch = Channel(
        binding.release,
        capacity=len(triples),
        storage_scope=StorageScope(binding.scope, binding.epoch),
    )
    operation = uuid4()
    for route, model, stage in triples:
        Observer(ch, Scope(operation, binding.epoch), route, model).emit(
            stage, Signal.STARTED
        )
    values, dropped = ch.drain()
    result = tuple(_decode(row, ch.storage_scope, binding) for row in values)
    assert len(result) == len(triples) and all(result) and not dropped
    return result


async def unchanged_permissions(engine):
    return [
        row
        for row in await acl_and_other_constraints(engine)
        if row[2] not in {"entry_vk_stage_route_check", "entry_vk_route_model_check"}
    ]


async def metadata(engine):
    """Read back all actual installed checks and effective role privileges."""
    async with engine.connect() as conn:
        return (
            await conn.exec_driver_sql(
                """
                SELECT conname,pg_get_constraintdef(oid,true)
                FROM pg_constraint WHERE conrelid='provider_observation.entry'::regclass
                ORDER BY conname
                """
            )
        ).all()


async def snapshot(engine):
    async with engine.connect() as conn:
        all_rows = (
            await conn.exec_driver_sql(
                """
                SELECT ARRAY(
                    SELECT to_jsonb(e)::text FROM provider_observation.entry e
                    ORDER BY e.scope_id,e.epoch,e.session_id,e.seq
                ),ARRAY(
                    SELECT to_jsonb(w)::text FROM provider_observation.watermark w
                    ORDER BY w.scope_id,w.epoch,w.session_id
                ),ARRAY(
                    SELECT to_jsonb(s)::text FROM provider_observation.scope s
                    ORDER BY s.scope_id,s.epoch
                )
                """
            )
        ).one()
        effective = (
            await conn.exec_driver_sql(
                """
                SELECT s.scope_id,s.epoch,r.role::text,
                    has_schema_privilege(r.role::name,'provider_observation','USAGE'),
                    has_table_privilege(r.role::name,'provider_observation.entry','SELECT'),
                    has_table_privilege(r.role::name,'provider_observation.entry','UPDATE'),
                    has_table_privilege(r.role::name,'provider_observation.operator_entries','SELECT'),
                    has_function_privilege(r.role::name,f.oid,'EXECUTE')
                FROM provider_observation.scope s,
                     LATERAL (VALUES(s.writer),(s.reader),(s.pruner)) r(role),
                     pg_proc f JOIN pg_namespace n ON n.oid=f.pronamespace
                WHERE n.nspname='provider_observation' AND f.proname='offer'
                ORDER BY 1,2,3
                """
            )
        ).all()
    return all_rows, effective


async def expect_native_pair_denials(engine, binding):
    async with engine.connect() as conn:
        native = (await conn.get_raw_connection()).driver_connection
        async with native.transaction():
            for route, _, previous in OLD_PAIRS:
                for stage in EXCLUSIVE:
                    with pytest.raises(asyncpg.CheckViolationError) as failed:
                        async with native.transaction():
                            await native.execute(
                                """
                                UPDATE provider_observation.entry SET stage=$1
                                WHERE scope_id=$2 AND route=$3 AND stage=$4
                                """,
                                stage.value,
                                binding.scope,
                                route.value,
                                previous.value,
                            )
                    assert failed.value.sqlstate == "23514"
                    assert failed.value.constraint_name == "entry_vk_stage_route_check"


async def reject_nonnull_model(engine, binding):
    async with engine.connect() as conn:
        native = (await conn.get_raw_connection()).driver_connection
        async with native.transaction():
            with pytest.raises(asyncpg.CheckViolationError) as failed:
                async with native.transaction():
                    await native.execute(
                        """
                        UPDATE provider_observation.entry SET model='GigaChat-2'
                        WHERE scope_id=$1 AND route='vk_queue' AND stage='vk_wall'
                        """,
                        binding.scope,
                    )
            assert failed.value.sqlstate == "23514"
            assert failed.value.constraint_name == "entry_vk_route_model_check"


def test_vk_telemetry_constraint_forward_and_revert(cluster):
    async def run():
        model_engine, (dispatch,) = await ranked(cluster)
        try:
            _, _, factory = wire()
            assert (
                await generator().generate_ranked_images(
                    PROMPT, dispatch=dispatch, provider=provider(model_engine, factory)
                )
            ).ready
        finally:
            await model_engine.dispose()

        async def check(f):
            initial = await business_snapshot(f.engine)
            await apply(f.engine, ROOT / "schema.sql")
            await apply(f.engine, ROOT / "runtime-projection.sql")
            await apply(f.engine, ROOT / "cloudflare-stages.sql")
            old_checks = await metadata(f.engine)
            empty = await snapshot(f.engine)
            await apply(f.engine, ROOT / "vk-stages.sql")
            assert await snapshot(f.engine) == empty
            await apply(f.engine, ROOT / "vk-stages-revert.sql")
            assert (
                await snapshot(f.engine) == empty
                and await metadata(f.engine) == old_checks
            )

            binding, urls = await setup(
                f.engine, cluster[0], install=False, capacity=32
            )
            foreign, other_urls = await setup(
                f.engine, cluster[0], install=False, epoch=2
            )
            benign_acl = await unchanged_permissions(f.engine)
            store = Store.open(urls[0], binding)
            impostor = Store.open(urls[3], binding)
            wrong = Store.open(other_urls[0], binding)
            reader = create_async_engine(urls[1], hide_parameters=True)
            other_reader = create_async_engine(other_urls[1], hide_parameters=True)
            try:
                legacy = records(binding, OLD_PAIRS)
                assert await store._append(legacy) == ("accepted",) * len(legacy)
                base = await snapshot(f.engine)
                old_view = await persisted(reader)
                assert len(old_view) == len(legacy)
                assert await persisted(other_reader) == []
                assert await business_snapshot(f.engine) == initial

                await apply(f.engine, ROOT / "vk-stages.sql")
                new_checks = await metadata(f.engine)
                assert new_checks != old_checks
                assert await snapshot(f.engine) == base
                await expect_native_pair_denials(f.engine, binding)
                assert await snapshot(f.engine) == base
                await apply(f.engine, ROOT / "vk-stages-revert.sql")
                assert await snapshot(f.engine) == base
                assert await metadata(f.engine) == old_checks
                assert await unchanged_permissions(f.engine) == benign_acl

                await apply(f.engine, ROOT / "vk-stages.sql")
                triples = tuple(
                    (Route.VK_QUEUE, None, stage)
                    for stage in (*EXCLUSIVE, Stage.CLAIM, Stage.HANDOFF)
                )
                known = records(binding, triples)
                assert foreign.epoch == 2
                assert (
                    await impostor._append(known)
                    == await wrong._append(known)
                    == ("denied",) * len(known)
                )
                assert await store._append(known) == ("accepted",) * len(known)
                final = await snapshot(f.engine)
                await reject_nonnull_model(f.engine, binding)
                assert await snapshot(f.engine) == final
                final_view = await persisted(reader)
                assert {
                    (row[3], row[4], row[5]) for row in set(final_view) - set(old_view)
                } == {(stage.value, "vk_queue", None) for _, _, stage in triples}
                assert await persisted(other_reader) == []

                with pytest.raises(asyncpg.CheckViolationError) as failed_revert:
                    await apply(f.engine, ROOT / "vk-stages-revert.sql")
                assert failed_revert.value.sqlstate == "23514"
                assert failed_revert.value.constraint_name in {
                    "entry_stage_check",
                    "entry_route_check",
                }
                assert await snapshot(f.engine) == final
                assert await metadata(f.engine) == new_checks
                assert await persisted(reader) == final_view
                assert await unchanged_permissions(f.engine) == benign_acl
                assert await business_snapshot(f.engine) == initial
                assert await store._append(known) == ("duplicate",) * len(known)
                assert await snapshot(f.engine) == final
            finally:
                await store.close()
                await impostor.close()
                await wrong.close()
                await reader.dispose()
                await other_reader.dispose()
            # Preserve the new evidence through owned database teardown.

        await scenario(cluster, check)

    asyncio.run(run())
