"""One independently owned PG16 fixture for CF telemetry allowlists only."""

import asyncio
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.generation.observation import (
    Channel,
    Method,
    Mode,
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
from f6_tests.test_provider_observation_persistence_pg import (
    apply,
    business_snapshot,
    record,
    setup,
)
from f6_tests.test_provider_observation_pg import generator
from f6_tests.test_vk_durable import cluster as source_cluster
from f6_tests.test_vk_durable import scenario

cluster = source_cluster
ROOT = Path("deploy/provider-observation")


async def acl_and_other_constraints(engine):
    async with engine.connect() as conn:
        return (
            await conn.exec_driver_sql(
                """
            SELECT 'relation', nspname, relname, coalesce(relacl::text,''), relowner::text
               FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE nspname='provider_observation'
            UNION ALL
            SELECT 'function', nspname, proname, coalesce(proacl::text,''), proowner::text
               FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
               WHERE nspname='provider_observation'
            UNION ALL
            SELECT 'schema', nspname, nspname, coalesce(nspacl::text,''), nspowner::text
               FROM pg_namespace WHERE nspname='provider_observation'
            UNION ALL
            SELECT 'other-check', nspname, conname, pg_get_constraintdef(c.oid,true), ''
               FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace
               WHERE nspname='provider_observation' AND conname NOT IN
                 ('entry_route_check','entry_model_check','entry_stage_check','entry_cf_route_model_check')
            ORDER BY 1,2,3
            """
            )
        ).all()


async def persisted(engine):
    async with engine.connect() as conn:
        return (
            await conn.execute(
                text(
                    """
                SELECT session_id,seq,operation,stage,route,model,method,signal
                FROM provider_observation.operator_entries
                ORDER BY session_id,seq
                """
                )
            )
        ).all()


def cf_records(binding):
    channel = Channel(
        binding.release,
        capacity=4,
        storage_scope=StorageScope(binding.scope, binding.epoch),
    )
    cases = (
        (Stage.CF_CAPTION, Route.CF_CAPTION, Model.CF_GLM, None, Method.POST),
        (Stage.CF_IMAGE, Route.CF_IMAGE, Model.CF_KLEIN, 0, Method.POST),
        (Stage.BILLING_SUBSCRIPTION, Route.CF_BILLING, None, None, Method.GET),
    )
    operation, attempt = uuid4(), uuid4()
    for stage, route, model, frame, method in cases:
        scope = Scope(
            operation,
            binding.epoch,
            operation,
            attempt,
            frame,
            0 if frame is not None else None,
        )
        observer = Observer(channel, scope, route, model, Mode.SYNTHETIC_FIXTURE)
        observer.emit(stage, Signal.HANDLER_ENTERED, method=method)
    data, dropped = channel.drain()
    assert len(data) == 3 and not dropped
    result = tuple(_decode(row, channel.storage_scope, binding) for row in data)
    assert all(result)
    return result


def test_cf_telemetry_constraint_forward_and_revert(cluster):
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
            binding, urls = await setup(f.engine, cluster[0])
            await apply(f.engine, ROOT / "runtime-projection.sql")
            acl = await acl_and_other_constraints(f.engine)
            store = Store.open(urls[0], binding)
            reader = create_async_engine(urls[1], hide_parameters=True)
            impostor = Store.open(urls[3], binding)
            try:
                assert await store._append(record(binding)) == ("accepted",)
                old = await persisted(reader)
                events = cf_records(binding)
                assert len(old) == 1
                assert await store._append(events) == ("invalid",) * 3

                await apply(f.engine, ROOT / "cloudflare-stages.sql")
                assert await persisted(reader) == old
                assert await acl_and_other_constraints(f.engine) == acl
                assert await business_snapshot(f.engine) == initial

                await apply(f.engine, ROOT / "cloudflare-stages-revert.sql")
                assert await persisted(reader) == old
                assert await store._append(events) == ("invalid",) * 3
                assert await acl_and_other_constraints(f.engine) == acl
                assert await business_snapshot(f.engine) == initial

                await apply(f.engine, ROOT / "cloudflare-stages.sql")
                assert await impostor._append(events) == ("denied",) * 3
                bad_pairs = (
                    replace(events[0], model=Model.CF_KLEIN),
                    replace(events[0], model=None),
                    replace(events[1], model=Model.CF_GLM),
                    replace(events[2], model=Model.CF_GLM),
                    replace(events[0], route=Route.QUEUE),
                )
                assert await store._append(bad_pairs) == ("invalid",) * len(bad_pairs)
                assert await persisted(reader) == old
                assert await store._append(events) == ("accepted",) * 3
                final = await persisted(reader)
                assert len(final) == 4 and set(old) <= set(final)
                assert {tuple(row[3:7]) for row in set(final) - set(old)} == {
                    ("cf_caption", "cf_glm_flash", "@cf/zai-org/glm-4.7-flash", "POST"),
                    (
                        "cf_image",
                        "cf_flux_klein",
                        "@cf/black-forest-labs/flux-2-klein-4b",
                        "POST",
                    ),
                    ("billing_subscription", "cf_billing_subscriptions", None, "GET"),
                }

                with pytest.raises(Exception) as failed_revert:
                    await apply(f.engine, ROOT / "cloudflare-stages-revert.sql")
                assert getattr(failed_revert.value, "sqlstate", None) == "23514"
                assert await persisted(reader) == final
                assert await store._append(events) == ("duplicate",) * 3
                assert await acl_and_other_constraints(f.engine) == acl
                assert await business_snapshot(f.engine) == initial
            finally:
                await store.close()
                await impostor.close()
                await reader.dispose()
            # New evidence is intentionally kept until the owned database is removed.

        await scenario(cluster, check)

    asyncio.run(run())
