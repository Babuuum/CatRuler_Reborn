"""Owned synthetic B2 preparation fixture. Never invokes a real provider or VK."""

# ruff: noqa: E402
import asyncio
import hashlib
import importlib.util
import json
import sys
from base64 import b64encode
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email import policy as email_policy
from email.parser import BytesParser
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
import httpx
from PIL import Image
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue import derivative_regenerate_r4b2 as b2
from app.publication_queue.derivative_admission import materialize_derivative_v2
from app.publication_queue.derivative_regenerate_r4a import (
    RegenerationScopeTicketV4,
    _configure,
    claim_regeneration_r4a,
    reconcile_regeneration_r4a,
    seal_regeneration_scope_r4a,
)
from app.publication_queue.derivative_regenerate_r4b1 import _claim_params
from app.publication_queue.domain import Evidence
from app.publication_queue.generation_adapter import image_fingerprint
from app.publication_queue.prep_worker import DirectFreeAuthority
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import DeploymentProof, RoleBindings, Runtime
from app.services.cloudflare_billing_evidence import BillingFreeProof

sp = importlib.util.spec_from_file_location(
    "b1_fixture", D.parent / "derivative-regenerate-r4b1-fixture/test_b1.py"
)
b1 = importlib.util.module_from_spec(sp)
sp.loader.exec_module(b1)
r4a = b1.r4a
common = b1.common
NAMES = b1.NAMES + (
    "b2-marker-fault",
    "b2-marker-old",
    "b2-start-elapsed",
    "b2-load-only",
    "b2-origin-elapsed",
    "b2-stage-deferred",
    "b2-start-immediate",
    "b2-fence-short",
    "b2-start-lost",
    "b2-wrong-wire",
    "b2-body-read",
    "b2-body-close",
    "b2-cancel",
    "b2-start-before-expired",
    "b2-reserve-fault",
    "b2-creator-race",
    "b2-reserve-fence-race",
    "b2-origin-short",
    "b2-ready-ack",
    "b2-store-fault",
    "b2-proof-cross",
    "b2-pre-drift",
    "b2-delayed-fence-ack",
)
r4a.NAMES = b1.r1.NAMES = common.NAMES = NAMES
ACCOUNT = b1.ACCOUNT


def output_image(k, fmt="PNG", *, different_encoding=False):
    with Image.new("RGB", (8, 8), (k * 31, k * 13, k * 17)) as image, BytesIO() as data:
        image.save(
            data, format=fmt, **({"compress_level": 0} if different_encoding else {})
        )
        return data.getvalue()


def response(k, *, malformed=False, duplicate=False):
    if k == 0:
        return httpx.Response(
            200,
            json={
                "success": True,
                "result": {
                    "choices": [
                        {
                            "message": {"content": "Кот и дебют."},
                            "finish_reason": "stop",
                        }
                    ]
                },
            },
        )
    image = (
        output_image(1, different_encoding=k == 2)
        if duplicate
        else output_image(k, "JPEG" if k == 2 else "PNG")
    )
    if malformed:
        image = b"not an image"
    return httpx.Response(
        200, json={"success": True, "result": {"image": b64encode(image).decode()}}
    )


def runtime(
    w,
    plan,
    scope,
    stamp,
    handler,
    *,
    proof_change=None,
    observation_change=None,
    billing_change=None,
    authority_change=None,
):
    spec = plan.destination
    poison = AsyncMock(side_effect=AssertionError("generic role reached"))

    async def prove(wanted):
        assert wanted == spec
        result = DeploymentProof(
            spec.plan_hash(),
            spec.source,
            spec.image,
            spec.host,
            spec.restore_floor,
            True,
            True,
            datetime.now(UTC) + timedelta(minutes=4),
            spec.identity_source_tree,
        )
        return replace(result, **proof_change) if proof_change else result

    def deny_transport():
        raise AssertionError("generic or real transport reached")

    rt = Runtime(
        spec,
        w,
        prove,
        RoleBindings(poison, poison, poison, poison),
        transport_factory=deny_transport,
    )
    obs = b2.SyntheticBillingObservationV4(
        "cloudflare", ACCOUNT, "free", "unverified", stamp, False
    )
    if observation_change:
        obs = replace(obs, **observation_change)
    billing = BillingFreeProof(
        ACCOUNT, spec.plan_hash(), stamp, stamp + timedelta(minutes=4)
    )
    authority = DirectFreeAuthority(
        ACCOUNT, stamp + timedelta(minutes=4), True, True, True, True
    )
    if billing_change:
        billing = replace(billing, **billing_change)
    if authority_change:
        authority = replace(authority, **authority_change)
    fixture = b2.SyntheticB2Fixture(obs, billing, authority, handler)
    rt.bind_regeneration_b2_scope(scope, fixture)
    return rt, poison


async def rows(e, scope):
    async with e.begin() as c:
        condition = "WHERE (target,due)=(:target,:due)"
        params = scope.params()
        names = (
            "regeneration_b2_scope_protocol_v4",
            "regeneration_claim_witness_v4",
            "regeneration_b2_prepare_attempt_v4",
            "regeneration_b2_start_witness_v4",
            "regeneration_b2_reservation_v4",
            "regeneration_b2_wire_v4",
            "regeneration_b2_result_v4",
            "regeneration_generated_origin_v4",
            "generation_item",
            "caption_attempt",
            "regeneration_prepare_attempt_v4",
            "reuse_material_origin_v2",
            "vk_run",
            "vk_item",
            "vk_intent",
        )
        result = []
        for table in names:
            result.append(
                (
                    await c.execute(
                        text(
                            f"SELECT count(*) FROM publication_f6.{table} " + condition
                        ),
                        params,
                    )
                ).scalar_one()
            )
        return tuple(result)


def unique_json(raw):
    def pairs(xs):
        result = dict(xs)
        assert len(result) == len(xs)
        return result

    return json.loads(raw, object_pairs_hook=pairs)


def independent_pixel(raw):
    with Image.open(BytesIO(raw)) as im:
        im.load()
        with im.convert("RGBA") as rgba:
            return hashlib.sha256(
                rgba.width.to_bytes(4, "big")
                + rgba.height.to_bytes(4, "big")
                + rgba.tobytes()
            ).hexdigest()


async def independent_request(req, k, account, prompts, seeds):
    model = (
        "@cf/zai-org/glm-4.7-flash"
        if k == 0
        else "@cf/black-forest-labs/flux-2-klein-4b"
    )
    assert req.method == "POST"
    assert (
        str(req.url)
        == f"https://api.cloudflare.com/client/v4/accounts/{account}/ai/run/{model}"
    )
    assert req.headers.get_list("Authorization") == [
        "Bearer synthetic-only-b2-no-real-credential"
    ]
    raw = await req.aread()
    if k == 0:
        assert req.headers.get_list("content-type") == ["application/json"]
        doc = unique_json(raw)
        assert doc == {
            "messages": [{"role": "user", "content": prompts[k]}],
            "chat_template_kwargs": {"enable_thinking": False},
            "max_completion_tokens": 160,
        }
        assert doc["chat_template_kwargs"]["enable_thinking"] is False
        assert type(doc["max_completion_tokens"]) in (int,)
    else:
        ct = req.headers.get("content-type", "")
        assert ct.startswith("multipart/form-data; boundary=")
        message = BytesParser(policy=email_policy.default).parsebytes(
            b"Content-Type: "
            + ct.encode("ascii")
            + b"\r\nMIME-Version: 1.0\r\n\r\n"
            + raw
        )
        assert message.is_multipart() and not message.defects
        fields = {}
        parts = list(message.iter_parts())
        assert len(parts) == 2
        for part in parts:
            assert (
                not part.defects
                and part.get_content_disposition() == "form-data"
                and part.get_filename() is None
            )
            name = part.get_param("name", header="Content-Disposition")
            assert name in ("prompt", "seed") and name not in fields
            fields[name] = part.get_payload(decode=True)
        assert fields == {
            "prompt": prompts[k].encode("utf-8"),
            "seed": str(seeds[k - 1]).encode("ascii"),
        }


async def scoped_digest(e, scope):
    tables = (
        "appointment",
        "event",
        "generation_item",
        "caption_attempt",
        "regeneration_claim_witness_v4",
        "regeneration_b2_scope_protocol_v4",
        "regeneration_b2_prepare_attempt_v4",
        "regeneration_b2_start_witness_v4",
        "regeneration_b2_reservation_v4",
        "regeneration_b2_wire_v4",
        "regeneration_b2_result_v4",
        "regeneration_generated_origin_v4",
        "expiry_audit",
        "retired_control",
        "vk_run",
        "vk_item",
        "vk_intent",
    )
    parts = [
        "SELECT to_jsonb(x) AS item FROM publication_f6."
        + name
        + " x WHERE (target,due)=(:target,:due)"
        for name in tables
    ]
    return await b1.scalar(
        e,
        "SELECT encode(sha256(convert_to(jsonb_agg(item ORDER BY item::text)::text,'UTF8')),'hex') FROM ("
        + " UNION ALL ".join(parts)
        + ") r",
        scope.params(),
    )


async def expect_deferred(call):
    try:
        await call
    except DBAPIError as err:
        assert getattr(
            err.orig, "sqlstate", None
        ) == "23514" and "B2 deferred stage HOLD" in str(err.orig)
    else:
        raise AssertionError("B2 deferred stage unexpectedly committed")


async def short_params(e, claim, **extra):
    until = await b1.now(e) + timedelta(seconds=5)
    return (
        _claim_params(claim)
        | dict(deployment_until=until, free_until=until, billing_until=until)
        | extra
    )


async def raw_deferred(
    w, sql_name, args, params, *, row=False, immediate=False, finish=None
):
    """Actual PostgreSQL deferred check, exact cleanup of failed commit."""
    async with w.connect() as c:
        tx = await c.begin()
        try:
            await _configure(c, worker=True, catalog_version="r4b2")
            if immediate:
                await c.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
            call = c.execute(
                text(
                    f"SELECT {'* FROM ' if row else ''}publication_f6.{sql_name}({args})"
                ),
                params,
            )
            if immediate:
                await expect_deferred(call)
                return
            result = await call
            value = result.one_or_none() if row else result.scalar_one()
            assert value is not None
            if callable(finish):
                await finish(c, value)
            if finish is not False:
                await asyncio.sleep(
                    max(
                        0,
                        (
                            min(
                                params[x]
                                for x in (
                                    "deployment_until",
                                    "free_until",
                                    "billing_until",
                                )
                            )
                            - datetime.now(UTC)
                        ).total_seconds(),
                    )
                    + 0.3
                )
            await expect_deferred(tx.commit())
        finally:
            await c.rollback()
            assert c.get_transaction() is None and not c.in_transaction()


async def claim_cap(rt):
    status, cap = await rt.prepare_claim()
    assert status == "prep_claimed"
    return cap


async def staged(rt, stop):
    """Actual local pipeline to a known committed intermediate cap."""
    c = rt._regeneration_b2
    cap = await claim_cap(rt)
    if stop == "claim":
        return cap
    step = await c.start(cap)
    if stop == "start":
        return step
    if stop == "reserve":
        return await c.reserve(step)
    if stop == "parsed":
        return await c.generate(await c.reserve(step))
    assert stop == "all"
    for _ in range(5):
        step = await c.store(await c.generate(await c.reserve(step)))
        assert step is not None
    return step


async def scoped_mock(rt, operation, *, fault_name):
    """Discard a known committed ACK at the exact SQL routine boundary."""
    c = rt._regeneration_b2
    real = c._tx

    async def lost(name, args, params, **kwargs):
        result = await real(name, args, params, **kwargs)
        if name == fault_name:
            raise ConnectionError("synthetic committed ACK loss")
        return result

    with patch.object(c, "_tx", lost):
        try:
            await operation
        except ConnectionError as err:
            assert str(err) == "synthetic committed ACK loss"
        except Exception:
            # Stock typed adapter wraps underlying transport failure; test
            # actual durable stage/zero handler below, not exception text.
            assert fault_name == "fence_regeneration_wire_b2_v4"
        else:
            raise AssertionError("lost ACK accepted")


async def exercise(socket, due):
    e = b1.engine(socket)
    w = None
    granted = False
    acl = None
    try:
        common.golden()
        await b1.wait_until(e, due + timedelta(seconds=31), 45)
        old = await b1.old_history(e, due)
        await b1.exec_sql(
            e,
            "UPDATE publication_f6.free_policy SET daily_prep_limit=50 WHERE account=:a",
            {"a": ACCOUNT},
        )
        quota_before = await b1.quota(e)
        future = await b1.now(e) + timedelta(minutes=11)
        scopes, plans = {}, {}
        for n in (
            1,
            2,
            6,
            7,
            8,
            10,
            12,
            13,
            14,
            15,
            16,
            17,
            18,
            19,
            20,
            *range(21, len(NAMES) + 1),
        ):
            orig = r4a.original(due, n)
            plan, proof = await r4a.make_request(e, orig, "regenerate", n, future)
            a = await r4a.adjunct(e, proof, n)
            assert (
                await materialize_derivative_v2(e, plan, b1.authority(proof))
                == "materialized_dormant"
            )
            await b1.rejected(seal_regeneration_scope_r4a(e, plan, b1.authority(a)))
            await b1.rejected(
                seal_regeneration_scope_r4a(
                    e, plan, b1.authority(a), catalog_version="r4b1"
                )
            )
            if orig.target == "b2-marker-old":
                # Fabricate an exact old owner-sealed R4A scope WITHOUT protocol
                # marker in the disposable fixture, using the exact candidate
                # insert captured from the independently typed owner seal attempt.
                from sqlalchemy.ext.asyncio import AsyncConnection

                actual = AsyncConnection.execute
                captured = {}

                async def capture_old(conn, statement, *args, **kwargs):
                    sql = str(statement)
                    if "INSERT INTO publication_f6.regeneration_scope_v4(" in sql:
                        captured["scope"] = (statement, args, kwargs)
                    if (
                        "INSERT INTO publication_f6.regeneration_b2_scope_protocol_v4"
                        in sql
                    ):
                        captured["marker"] = (statement, args, kwargs)
                        raise RuntimeError("synthetic capture old exact scope")
                    return await actual(conn, statement, *args, **kwargs)

                with patch.object(AsyncConnection, "execute", capture_old):
                    try:
                        await seal_regeneration_scope_r4a(
                            e, plan, b1.authority(a), catalog_version="r4b2"
                        )
                    except RuntimeError as err:
                        assert str(err) == "synthetic capture old exact scope"
                    else:
                        raise AssertionError("old fixture capture failed")
                async with e.begin() as q:
                    await _configure(q, worker=False, catalog_version="r4b2")
                    stmt, args, kwargs = captured["scope"]
                    sid, sd = (await q.execute(stmt, *args, **kwargs)).one()
                old_scope = RegenerationScopeTicketV4(
                    orig.target,
                    future,
                    UUID(str(sid)),
                    plan.destination.occurrence,
                    plan.destination.plan_hash(),
                    plan.destination.derivative_request_id,
                    plan.destination.derivative_approval_id,
                    sd,
                )
                stmt, args, kwargs = captured["marker"]
                marker_params = args[0] | dict(sid=sid, sd=sd)
                async with e.begin() as q:
                    await _configure(q, worker=False, catalog_version="r4b2")
                    try:
                        async with q.begin_nested():
                            await q.execute(stmt, marker_params)
                    except DBAPIError as err:
                        assert getattr(
                            err.orig, "sqlstate", None
                        ) == "23514" and "newly sealed same transaction" in str(
                            err.orig
                        )
                    else:
                        raise AssertionError("older scope adopted")
                await b1.rejected(
                    seal_regeneration_scope_r4a(
                        e, plan, b1.authority(a), catalog_version="r4b2"
                    )
                )
                assert await rows(e, old_scope) == (0,) * 15
                continue
            if orig.target == "b2-marker-fault":
                from sqlalchemy.ext.asyncio import AsyncConnection

                execute = AsyncConnection.execute

                async def marker_fault(conn, statement, *args, **kwargs):
                    if (
                        "INSERT INTO publication_f6.regeneration_b2_scope_protocol_v4"
                        in str(statement)
                    ):
                        raise RuntimeError("synthetic marker transaction fault")
                    return await execute(conn, statement, *args, **kwargs)

                with patch.object(AsyncConnection, "execute", marker_fault):
                    try:
                        await seal_regeneration_scope_r4a(
                            e, plan, b1.authority(a), catalog_version="r4b2"
                        )
                    except RuntimeError as err:
                        assert str(err) == "synthetic marker transaction fault"
                    else:
                        raise AssertionError("marker fault must abort the scope")
                assert (
                    await b1.scalar(
                        e,
                        "SELECT count(*) FROM publication_f6.regeneration_scope_v4 WHERE (target,due)=(:target,:due)",
                        dict(target=orig.target, due=future),
                    )
                    == 0
                )
            scopes[orig.target] = await seal_regeneration_scope_r4a(
                e, plan, b1.authority(a), catalog_version="r4b2"
            )
            plans[orig.target] = plan
            assert await rows(e, scopes[orig.target]) == (1,) + (0,) * 14
        assert await b1.quota(e) == quota_before and await b1.old_history(e, due) == old
        acl = await b1.catalog_counter(e)
        await b1.exec_sql(
            e, "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker"
        )
        granted = True
        after = await b1.catalog_counter(e)
        removed = list((acl - after).elements())
        added = list((after - acl).elements())
        assert len(removed) == len(added) == 1
        x, y = json.loads(removed[0]), json.loads(added[0])
        assert (
            x[:3] == y[:3] == ["schema", "publication_f6", "cancellation_fixture_owner"]
        )
        assert (
            y[3] == x[3][:-1] + ",catruler_queue_worker=U/cancellation_fixture_owner}"
        )
        w = b1.engine(socket, "catruler_queue_worker")
        await b1.wait_until(
            e, future - timedelta(minutes=10) + timedelta(seconds=1), 120
        )
        old_until = await b1.now(e) + timedelta(seconds=30)
        assert await claim_regeneration_r4a(
            w, old_scope, old_until, catalog_version="r4b2"
        ) == ("regeneration_hold", None)
        assert await rows(e, old_scope) == (0,) * 15
        print("D01_EXACT_FRESH_B2_MARKERS_NAMESPACE", flush=True)
        calls = []
        scope = scopes["exact"]
        plan = plans["exact"]
        async with e.begin() as q:
            archived = (
                await q.execute(
                    text(
                        "SELECT old_prompts,old_prompt_sha,old_seeds,source_recipe_sha,new_recipe_sha FROM publication_f6.regeneration_scope_v4 WHERE (target,due)=(:target,:due)"
                    ),
                    scope.params(),
                )
            ).one()
        expected_new_seeds = r4a.independent_seeds(
            scope.occurrence, archived.source_recipe_sha, archived.old_seeds
        )

        async def handler(req):
            k = len(calls)
            await independent_request(
                req, k, ACCOUNT, archived.old_prompts, expected_new_seeds
            )
            calls.append(req.url.path)
            return response(k)

        stamp = await b1.now(e)
        rt, poison = runtime(w, plan, scope, stamp, handler)
        with (
            patch.object(
                httpx,
                "AsyncHTTPTransport",
                side_effect=AssertionError("real transport constructor"),
            ),
            patch.object(
                b2.PostGenerator,
                "_make_client",
                side_effect=AssertionError("stock outer constructor"),
            ),
        ):
            for changes in (
                {"exclusive_authority": False},
                {"restore_generation": -1},
                {"source": "wrong"},
                {"image": "wrong"},
                {"host": "wrong"},
                {"identity_source_tree": "wrong"},
                {"old_publisher_disabled": False},
                {"valid_until": stamp - timedelta(seconds=1)},
                {"valid_until": stamp + timedelta(minutes=6)},
            ):
                bad, p = runtime(w, plan, scope, stamp, handler, proof_change=changes)
                assert await bad.prepare_claim() == ("prep_unresolved", None)
                assert p.await_count == 0
            for changes in (
                {"dashboard_status": "paid"},
                {"machine_status": "paid"},
                {"machine_status": "unknown"},
                {"zero_cost_guaranteed": True},
            ):
                bad, p = runtime(
                    w, plan, scope, stamp, handler, observation_change=changes
                )
                assert await bad.prepare_claim() == ("prep_unresolved", None)
                assert p.await_count == 0
            for change in (
                {"account": "b" * 32},
                {"plan_hash": "a" * 64},
                {"expires": stamp},
                {"observed": stamp + timedelta(minutes=1)},
                {"expires": stamp + timedelta(minutes=6)},
            ):
                bad, p = runtime(w, plan, scope, stamp, handler, billing_change=change)
                assert await bad.prepare_claim() == ("prep_unresolved", None)
                assert p.await_count == 0
            for change in (
                {"hard_free_cap": False},
                {"direct_only": False},
                {"plan_change_controlled": False},
                {"allow_unknown_headroom": False},
                {"known_exhausted": True},
                {"account": "b" * 32},
                {"valid_until": stamp},
            ):
                bad, p = runtime(
                    w, plan, scope, stamp, handler, authority_change=change
                )
                assert await bad.prepare_claim() == ("prep_unresolved", None)
                assert p.await_count == 0
            negatives = (
                dict(provider="wrong"),
                dict(account_id="b" * 32),
                dict(dashboard_observed_at=stamp + timedelta(minutes=1)),
                dict(
                    machine_status="free",
                    zero_cost_guaranteed=True,
                    machine_verified_at=stamp - timedelta(minutes=2),
                    machine_expires_at=stamp - timedelta(minutes=1),
                ),
            )
            with (
                patch.object(
                    b2.MockOnlyPostGenerator,
                    "_make_client",
                    side_effect=AssertionError("ineligible outer construction"),
                ) as outer,
                patch.object(
                    httpx,
                    "MockTransport",
                    side_effect=AssertionError("ineligible mock leaf construction"),
                ) as leaf,
            ):
                for change in negatives:
                    bad, p = runtime(
                        w, plan, scope, stamp, handler, observation_change=change
                    )
                    assert await bad.prepare_claim() == ("prep_unresolved", None)
                    assert p.await_count == 0
                for error in (False, True):
                    bad, p = runtime(w, plan, scope, stamp, handler)
                    reader = (
                        AsyncMock(side_effect=RuntimeError("synthetic read failure"))
                        if error
                        else AsyncMock(return_value=None)
                    )
                    bad._regeneration_b2.policy._read_evidence = reader
                    assert await bad.prepare_claim() == ("prep_unresolved", None)
                    assert p.await_count == 0 and reader.await_count > 0
                assert outer.call_count == leaf.call_count == 0
            assert not calls and await rows(e, scope) == (1,) + (0,) * 14
            assert await rt.preparation_preflight() == "preflight_ok"
            status, cap = await rt.prepare_claim()
            assert status == "prep_claimed"
            assert await rt.verify_prepare_claim(cap) == "prep_claim_current"
            assert (await rt.prepare_from_claim(cap)) == "prepared"
            assert await rt.prepare_from_claim(cap) == "prep_unresolved"
        assert poison.await_count == 0 and len(calls) == 5
        assert await rows(e, scope) == (1, 1, 1, 1, 5, 5, 5, 1, 5, 1, 0, 0, 0, 0, 0)
        assert (await rt._regeneration_b2.report()).stage == "ready"
        with patch.object(
            rt._regeneration_b2.policy,
            "status",
            side_effect=AssertionError("READY proof is not spending"),
        ):
            assert await rt.preparation_ready_proof() == "ready_proven"
        assert output_image(1) != output_image(1, different_encoding=True)
        assert image_fingerprint(output_image(1)) == image_fingerprint(
            output_image(1, different_encoding=True)
        )
        assert await rt.publication_proof() != "confirmed"
        assert await rt.publish_once() != "published"
        assert poison.await_count == 0 and len(calls) == 5
        async with e.begin() as c:
            r = (
                await c.execute(
                    text(
                        "SELECT state,caption,frames,frame_hashes FROM publication_f6.appointment WHERE (target,due)=(:target,:due)"
                    ),
                    scope.params(),
                )
            ).one()
            assert r.state == "ready" and r.caption == "Кот и дебют."
            assert tuple(bytes(v) for v in r.frames) == tuple(
                output_image(k, "JPEG" if k == 2 else "PNG") for k in range(1, 5)
            )
            assert len({image_fingerprint(bytes(v)) for v in r.frames}) == 4
        async with e.begin() as q:
            sealed = (
                (
                    await q.execute(
                        text(
                            "SELECT * FROM publication_f6.regeneration_scope_v4 WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                )
                .mappings()
                .one()
            )
            expected_seeds = r4a.independent_seeds(
                scope.occurrence, sealed["source_recipe_sha"], sealed["old_seeds"]
            )
            assert tuple(sealed["new_seeds"]) == expected_seeds
            descriptors = (
                await q.execute(
                    text(
                        "SELECT ordinal,route,model,seed,prompt,recipe_hash,status,payload,payload_hash FROM publication_f6.generation_item WHERE (target,due)=(:target,:due) ORDER BY ordinal"
                    ),
                    scope.params(),
                )
            ).all()
            assert len(descriptors) == 5
            for k, row in enumerate(descriptors):
                item = (
                    ["text", "cf_glm_flash", "@cf/zai-org/glm-4.7-flash", None]
                    if k == 0
                    else [
                        "image",
                        "cf_flux_klein",
                        "@cf/black-forest-labs/flux-2-klein-4b",
                        expected_seeds[k - 1],
                    ]
                )
                assert (
                    row.ordinal,
                    row.route,
                    row.model,
                    row.seed,
                    row.prompt,
                    row.status,
                ) == (k, item[1], item[2], item[3], sealed["old_prompts"][k], "ready")
                assert row.recipe_hash == r4a.compact(
                    [
                        "catruler-derivative-regeneration-item-v4",
                        4,
                        sealed["new_recipe_sha"],
                        str(scope.occurrence),
                        scope.plan_hash,
                        k,
                        sealed["old_prompt_sha"][k],
                        ACCOUNT,
                        item,
                    ]
                )
            witness = (
                await q.execute(
                    text(
                        "SELECT w.ordinal,w.request_sha,w.item_hash,w.fence_id,r.fence_id AS result_fence,r.payload_sha,r.payload_length,r.pixel_sha,r.mock_handler_entered,r.http_status FROM publication_f6.regeneration_b2_wire_v4 w JOIN publication_f6.regeneration_b2_result_v4 r USING(target,due,ordinal) WHERE (w.target,w.due)=(:target,:due) ORDER BY w.ordinal"
                    ),
                    scope.params(),
                )
            ).all()
            assert len(witness) == 5
            for k, (g, wr) in enumerate(zip(descriptors, witness, strict=True)):
                route = g.route
                model = g.model
                seed = g.seed
                literal = r4a.compact(
                    [
                        "catruler-derivative-regeneration-wire-v4",
                        4,
                        sealed["new_recipe_sha"],
                        str(scope.occurrence),
                        scope.plan_hash,
                        k,
                        g.recipe_hash,
                        sealed["old_prompt_sha"][k],
                        ACCOUNT,
                        route,
                        model,
                        seed,
                        "POST",
                        "https://api.cloudflare.com",
                    ]
                )
                assert (
                    wr.request_sha == literal
                    and wr.item_hash == g.recipe_hash
                    and wr.fence_id == wr.result_fence
                )
                raw = bytes(g.payload)
                assert wr.payload_sha == g.payload_hash == hashlib.sha256(
                    raw
                ).hexdigest() and wr.payload_length == len(raw)
                assert wr.pixel_sha == (independent_pixel(raw) if k else None)
                assert wr.mock_handler_entered is True and wr.http_status == 200
            origin = (
                await q.execute(
                    text(
                        "SELECT source_recipe_sha,new_recipe_sha,plan_hash,occurrence,item_hashes,payload_hashes,payload_lengths,pixel_hashes FROM publication_f6.regeneration_generated_origin_v4 WHERE (target,due)=(:target,:due)"
                    ),
                    scope.params(),
                )
            ).one()
            assert tuple(origin[:4]) == (
                sealed["source_recipe_sha"],
                sealed["new_recipe_sha"],
                scope.plan_hash,
                scope.occurrence,
            )
            assert tuple(origin.item_hashes) == tuple(w.item_hash for w in witness)
            assert tuple(origin.payload_hashes) == tuple(w.payload_sha for w in witness)
            assert tuple(origin.payload_lengths) == tuple(
                w.payload_length for w in witness
            )
            assert tuple(origin.pixel_hashes) == tuple(w.pixel_sha for w in witness[1:])
            caption = (
                await q.execute(
                    text(
                        "SELECT rank,state,atomic_rank0,profile_hash FROM publication_f6.caption_attempt WHERE (target,due)=(:target,:due)"
                    ),
                    scope.params(),
                )
            ).one()
            assert caption[:3] == (0, "winner", True)
            assert caption.profile_hash == r4a.compact(
                [
                    "catruler-derivative-regeneration-direct-caption-v4",
                    4,
                    sealed["new_recipe_sha"],
                    str(scope.occurrence),
                    scope.plan_hash,
                    0,
                    ACCOUNT,
                    "cloudflare",
                    "cf_glm_flash",
                    "@cf/zai-org/glm-4.7-flash",
                    "no_fallback",
                ]
            )
        print(
            "D05_INDEPENDENT_EXACT_ARCHIVED_PROMPTS_NEW_SEED_ITEM_AND_PROFILE",
            flush=True,
        )
        print("D02_D05_D07_ACTUAL_RUNTIME_MOCK_PARSE_READY_5_REQUESTS", flush=True)
        # Negative output: actual parser refusal; prior caption only durable prefix.
        other = [k for k in scopes if k != "exact"]
        for key, mode in zip(
            other[:3], ("malformed", "duplicate", "unknown"), strict=True
        ):
            reached = []

            async def fail_handler(req):
                k = len(reached)
                reached.append(req.url.path)
                if mode == "unknown" and k == 1:
                    raise httpx.ReadTimeout("synthetic unknown")
                return response(
                    k,
                    malformed=mode == "malformed" and k == 1,
                    duplicate=mode == "duplicate",
                )

            rt, p = runtime(w, plans[key], scopes[key], await b1.now(e), fail_handler)
            st, cap = await rt.prepare_claim()
            assert st == "prep_claimed"
            if mode == "duplicate":
                controller = rt._regeneration_b2
                next_cap = await controller.start(cap)
                for _ in range(2):
                    next_cap = await controller.store(
                        await controller.generate(await controller.reserve(next_cap))
                    )
                reserved = await controller.reserve(next_cap)
                claim, nonce, start, recipe, k, rn = reserved.values
                assert k == 2
                await b1.rejected(controller.generate(reserved))
                assert len(reached) == 3
                fence = await b1.scalar(
                    e,
                    "SELECT fence_id FROM publication_f6.regeneration_b2_wire_v4 WHERE (target,due,ordinal)=(:target,:due,2)",
                    claim.scope.params(),
                )
                vals = (
                    _claim_params(claim)
                    | await controller.gate("possible_wire", 2)
                    | dict(
                        attempt_nonce=nonce,
                        start_id=start,
                        reservation_nonce=rn,
                        fence_id=fence,
                        request_sha=recipe.wire_sha(k),
                        ordinal=k,
                        status="ready",
                        payload=output_image(1, different_encoding=True),
                        pixel_sha=image_fingerprint(output_image(1)),
                        handler=True,
                        http=200,
                    )
                )
                async with w.begin() as q:
                    await _configure(q, worker=True, catalog_version="r4b2")
                    assert (
                        await controller._call(
                            q,
                            "store_regeneration_result_b2_v4",
                            b2._RESULT + ",:status,:payload,:pixel_sha,:handler,:http",
                            vals,
                        )
                        is None
                    )
                assert (await rows(e, scopes[key]))[4:8] == (3, 3, 2, 0)
            else:
                assert await rt.prepare_from_claim(cap) == "prep_unresolved"
            assert await rt.prepare_from_claim(cap) == "prep_unresolved"
            assert (
                len(reached) == (3 if mode == "duplicate" else 2) and p.await_count == 0
            )
            counts = await rows(e, scopes[key])
            assert counts[7] == 0 and counts[-5:] == (0, 0, 0, 0, 0)
        print("D06_OUTPUT_UNKNOWN_MALFORMED_DUPLICATE_NO_SUCCESSOR", flush=True)
        assert await b1.old_history(e, due) == old
        # D03 actual duplicate claim race under independent worker connections.
        race_key = other[3]
        mock_calls = []

        async def mock(req):
            k = len(mock_calls)
            mock_calls.append(req.url.path)
            return response(k)

        w2 = b1.engine(socket, "catruler_queue_worker")
        try:
            a, ap = runtime(w, plans[race_key], scopes[race_key], await b1.now(e), mock)
            b, bp = runtime(
                w2, plans[race_key], scopes[race_key], await b1.now(e), mock
            )
            barrier = asyncio.Event()

            async def compete(r):
                await barrier.wait()
                return await r.prepare_claim()

            # Real target row contention, distinct fresh worker connections
            # while owner transaction holds NOWAIT-relevant target lock.
            async with e.begin() as hold:
                await hold.execute(
                    text(
                        "SELECT name FROM publication_f6.target WHERE name=:target FOR UPDATE"
                    ),
                    dict(target=race_key),
                )
                assert await asyncio.gather(a.prepare_claim(), b.prepare_claim()) == [
                    ("prep_unresolved", None),
                    ("prep_unresolved", None),
                ]
                assert (await rows(e, scopes[race_key]))[1] == 0
            a, ap = runtime(w, plans[race_key], scopes[race_key], await b1.now(e), mock)
            b, bp = runtime(
                w2, plans[race_key], scopes[race_key], await b1.now(e), mock
            )
            pair = [asyncio.create_task(compete(r)) for r in (a, b)]
            barrier.set()
            result = await asyncio.gather(*pair)
            assert sorted(x[0] for x in result) == ["prep_claimed", "prep_unresolved"]
            assert (await rows(e, scopes[race_key]))[1] == 1 and not mock_calls
            # Discard successful claim cap; generic read-only proof is not a local cap.
            status, ticket = await reconcile_regeneration_r4a(
                w, scopes[race_key], catalog_version="r4b2"
            )
            assert status == "regen-prep-current-r4a"
            fresh, p = runtime(
                w, plans[race_key], scopes[race_key], await b1.now(e), mock
            )
            with patch.object(
                type(w), "begin", side_effect=AssertionError("readback must not mint")
            ) as db:
                assert await fresh.prepare_from_claim(ticket) == "prep_unresolved"
                assert db.call_count == 0
            assert ap.await_count == bp.await_count == p.await_count == 0
        finally:
            await w2.dispose()
        print("D03_ACTUAL_CLAIM_RACE_ONE_WITNESS_READBACK_NO_CAP", flush=True)

        # D03/D04/D06 actual committed ACK dropped at each independent protocol stage.
        for key, stage, stop, routine, delta in zip(
            other[4:8],
            ("begin", "reserve", "fence", "store"),
            ("claim", "start", "reserve", "parsed"),
            (
                "begin_regeneration_prepare_b2_v4",
                "reserve_regeneration_item_b2_v4",
                "fence_regeneration_wire_b2_v4",
                "store_regeneration_result_b2_v4",
            ),
            (2, 4, 5, 6),
            strict=True,
        ):
            reached = []

            async def handle(req):
                k = len(reached)
                reached.append(req.url.path)
                return response(k)

            rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), handle)
            cap = await staged(rr, stop)
            controller = rr._regeneration_b2
            operation = {
                "begin": controller.start,
                "reserve": controller.reserve,
                "fence": controller.generate,
                "store": controller.store,
            }[stage]
            before = await rows(e, scopes[key])
            await scoped_mock(rr, operation(cap), fault_name=routine)
            after = await rows(e, scopes[key])
            assert after[delta] == before[delta] + 1
            assert len(reached) == (1 if stage == "store" else 0)
            # Original one-shot local capability cannot touch DB or provider again.
            from app.publication_queue.derivative_admission import (
                DerivativeAdmissionError,
            )

            with patch.object(
                type(w),
                "begin",
                side_effect=AssertionError("consumed capability replay"),
            ) as db:
                try:
                    await operation(cap)
                except DerivativeAdmissionError:
                    pass
                else:
                    raise AssertionError("consumed capability reused")
                assert db.call_count == 0
            assert (
                p.await_count == 0 and after[7] == 0 and after[-5:] == (0, 0, 0, 0, 0)
            )
        print(
            "D03_D04_D06_BEGIN_RESERVE_FENCE_STORE_COMMITTED_ACK_LOSS_ZERO_REPLAY",
            flush=True,
        )

        # Definitive stock typed CF cap vs generic 429, no successor/mock fallback.
        for key, qualified in zip(other[8:10], (True, False), strict=True):
            reached = []

            async def quota_handler(req):
                reached.append(req.url.path)
                return httpx.Response(
                    429,
                    json={
                        "success": False,
                        "result": None,
                        "errors": [{"code": 3036 if qualified else "3036"}],
                    },
                )

            rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), quota_handler)
            cap = await claim_cap(rr)
            assert await rr.prepare_from_claim(cap) == (
                "free_cap_exhausted" if qualified else "prep_unresolved"
            )
            assert len(reached) == 1 and p.await_count == 0
            cs = await rows(e, scopes[key])
            assert cs[4:8] == (1, 1, int(qualified), 0)
        print("D06_STOCK_TYPED_QUOTA429_VS_UNKNOWN_NO_SUCCESSOR", flush=True)

        # B2 starts differ by exact reserved xid and actual DB clock.
        for key, mode in (
            ("b2-start-elapsed", "elapsed"),
            ("b2-start-immediate", "immediate"),
            ("b2-start-before-expired", "expired-before"),
        ):
            rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), mock)
            cap = await claim_cap(rr)
            claim = cap.values[0]
            vals = await short_params(e, claim)
            controller = rr._regeneration_b2
            async with w.connect() as c:
                tx = await c.begin()
                try:
                    await _configure(c, worker=True, catalog_version="r4b2")
                    ident = await b1.identity(c)
                    nonce = await controller._tx(
                        "begin_regeneration_prepare_b2_v4",
                        b2._CLAIM + b2._LIMITS + ",:pid,:xid,:backend_start",
                        vals | ident,
                    )
                    if mode == "expired-before":
                        await b1.wait_until(
                            e,
                            vals["deployment_until"] + timedelta(milliseconds=100),
                            10,
                        )
                        assert (
                            await controller._call(
                                c,
                                "start_regeneration_prepare_b2_v4",
                                b2._START,
                                vals | dict(attempt_nonce=nonce),
                                row=True,
                            )
                            is None
                        )
                    elif mode == "immediate":
                        await c.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                        await expect_deferred(
                            controller._call(
                                c,
                                "start_regeneration_prepare_b2_v4",
                                b2._START,
                                vals | dict(attempt_nonce=nonce),
                                row=True,
                            )
                        )
                    else:
                        r = await controller._call(
                            c,
                            "start_regeneration_prepare_b2_v4",
                            b2._START,
                            vals | dict(attempt_nonce=nonce),
                            row=True,
                        )
                        assert r is not None
                        await b1.wait_until(
                            e,
                            vals["deployment_until"] + timedelta(milliseconds=100),
                            10,
                        )
                        await expect_deferred(tx.commit())
                finally:
                    await c.rollback()
                    assert c.get_transaction() is None and not c.in_transaction()
                async with c.begin():
                    await _configure(c, worker=True, catalog_version="r4b2")
                    new_ident = await b1.identity(c)
                    assert (
                        new_ident["pid"] == ident["pid"]
                        and new_ident["xid"] != ident["xid"]
                    )
                    assert (
                        await controller._call(
                            c,
                            "start_regeneration_prepare_b2_v4",
                            b2._START,
                            vals | dict(attempt_nonce=nonce),
                            row=True,
                        )
                        is None
                    )
            async with w.begin() as q:
                await _configure(q, worker=True, catalog_version="r4b2")
                assert (
                    await controller._call(
                        q,
                        "start_regeneration_prepare_b2_v4",
                        b2._START,
                        vals | dict(attempt_nonce=nonce),
                        row=True,
                    )
                    is None
                )
            assert (await rows(e, scopes[key]))[1:4] == (1, 1, 0)
            assert (await rows(e, scopes[key]))[8:10] == (0, 0) and p.await_count == 0
            assert await rr.prepare_from_claim(cap) == "prep_unresolved"
        print("D03_ACTUAL_START_IMMEDIATE_AND_ELAPSED_DEFERRED_ROLLBACK", flush=True)

        # Actual each stage deferred rollback short restriction, then normal local flow.
        key = "b2-stage-deferred"
        stage_calls = []

        async def stage_mock(req):
            k = len(stage_calls)
            stage_calls.append(req.url.path)
            return response(k)

        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), stage_mock)
        c = rr._regeneration_b2
        nxt = await staged(rr, "start")
        claim, nonce, start, recipe, k = nxt.values
        vals = await short_params(
            e, claim, attempt_nonce=nonce, start_id=start, ordinal=k
        )
        await raw_deferred(w, "reserve_regeneration_item_b2_v4", b2._RESERVE, vals)
        assert (await rows(e, scopes[key]))[4:7] == (0, 0, 0)
        reserved = await c.reserve(nxt)
        rn = reserved.values[-1]
        vals = await short_params(
            e,
            claim,
            attempt_nonce=nonce,
            start_id=start,
            ordinal=k,
            reservation_nonce=rn,
        )
        await raw_deferred(w, "fence_regeneration_wire_b2_v4", b2._FENCE, vals)
        assert (await rows(e, scopes[key]))[4:7] == (1, 0, 0) and not stage_calls
        parsed = await c.generate(reserved)
        _, _, _, _, _, _, f, status, payload, pixel, http_status = parsed.values
        vals = await short_params(
            e,
            claim,
            attempt_nonce=nonce,
            start_id=start,
            ordinal=k,
            reservation_nonce=rn,
            fence_id=f,
            request_sha=recipe.wire_sha(k),
            status=status,
            payload=payload,
            pixel_sha=pixel,
            handler=True,
            http=http_status,
        )
        await raw_deferred(
            w,
            "store_regeneration_result_b2_v4",
            b2._RESULT + ",:status,:payload,:pixel_sha,:handler,:http",
            vals,
        )
        assert (await rows(e, scopes[key]))[4:7] == (1, 1, 0) and len(stage_calls) == 1
        await c.store(parsed)
        assert (await rows(e, scopes[key]))[4:7] == (1, 1, 1) and len(stage_calls) == 1
        print("D04_D06_ACTUAL_RESERVE_FENCE_RESULT_DEFERRED_ROLLBACK", flush=True)

        # Destination generated origin load-only (no READY) and normal finish
        # before actual bound then delayed COMMIT both must roll back.
        for key, mode in (
            ("b2-load-only", "load-only"),
            ("b2-origin-elapsed", "elapsed"),
        ):
            reached = []

            async def origin_mock(req):
                k = len(reached)
                reached.append(req.url.path)
                return response(k)

            rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), origin_mock)
            nxt = await staged(rr, "all")
            assert len(reached) == 5
            claim, nonce, start, recipe, k = nxt.values
            vals = await short_params(e, claim, attempt_nonce=nonce, start_id=start)

            async def finish(c, row):
                assert tuple(row.item_sha) == recipe.item_hashes
                assert (
                    len(set(image_fingerprint(bytes(v)) for v in row.frame_bytes)) == 4
                )
                assert (
                    await rr._regeneration_b2._call(
                        c,
                        "finish_regeneration_ready_b2_v4",
                        b2._SLOT + ",:origin_id",
                        vals | dict(origin_id=row.origin_id),
                    )
                    is True
                )

            if mode == "load-only":
                await raw_deferred(
                    w,
                    "load_regeneration_ready_b2_v4",
                    b2._SLOT,
                    vals,
                    row=True,
                    immediate=True,
                )
                assert (await rows(e, scopes[key]))[7] == 0
                vals = await short_params(e, claim, attempt_nonce=nonce, start_id=start)
            await raw_deferred(
                w,
                "load_regeneration_ready_b2_v4",
                b2._SLOT,
                vals,
                row=True,
                finish=finish if mode == "elapsed" else False,
            )
            assert (await rows(e, scopes[key]))[4:10] == (5, 5, 5, 0, 5, 1)
            assert (await rr._regeneration_b2.report()).stage == "all_stored"
            assert len(reached) == 5 and p.await_count == 0
        print("D07_ACTUAL_LOAD_ONLY_AND_READY_ELAPSED_DEFERRED_ROLLBACK", flush=True)

        # Actual wrong request reaches only inert mock leaf, never the controlled handler.
        key = "b2-wrong-wire"
        reached = []

        async def never_handler(req):
            reached.append(req.url.path)
            raise AssertionError("forged request entered controlled mock handler")

        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        cap = await claim_cap(rr)
        real = httpx.MockTransport.handle_async_request

        async def altered(mock, req):
            raw = json.loads(await req.aread())
            raw["max_completion_tokens"] = 161
            bad = httpx.Request(
                "POST",
                req.url,
                headers={"Authorization": req.headers["Authorization"]},
                json=raw,
            )
            return await real(mock, bad)

        with patch.object(httpx.MockTransport, "handle_async_request", altered):
            assert await rr.prepare_from_claim(cap) == "prep_unresolved"
        assert not reached and p.await_count == 0
        assert (await rows(e, scopes[key]))[4:8] == (1, 1, 0, 0)
        print("D04_FORGED_LEAF_BODY_BEFORE_CONTROLLED_HANDLER", flush=True)

        class BrokenBody(httpx.AsyncByteStream):
            def __init__(self, mode):
                self.mode = mode

            async def __aiter__(self):
                if self.mode == "read":
                    raise httpx.ReadError("synthetic body read")
                yield json.dumps(
                    {
                        "success": True,
                        "result": {
                            "choices": [
                                {
                                    "message": {"content": "Кот и дебют."},
                                    "finish_reason": "stop",
                                }
                            ]
                        },
                    }
                ).encode()

            async def aclose(self):
                if self.mode == "close":
                    raise httpx.ReadError("synthetic body close")

        for key, mode in (
            ("b2-body-read", "read"),
            ("b2-body-close", "close"),
            ("b2-cancel", "cancel"),
        ):
            reached = []

            async def broken(req):
                reached.append(req.url.path)
                if mode == "cancel":
                    raise asyncio.CancelledError
                return httpx.Response(
                    200,
                    headers={"content-type": "application/json"},
                    stream=BrokenBody(mode),
                )

            rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), broken)
            cap = await claim_cap(rr)
            try:
                result = await rr.prepare_from_claim(cap)
                assert mode != "cancel" and result == "prep_unresolved"
            except asyncio.CancelledError:
                assert mode == "cancel"
            assert len(reached) == 1 and p.await_count == 0
            assert await rr.prepare_from_claim(cap) == "prep_unresolved"
            assert (await rows(e, scopes[key]))[4:8] == (1, 1, 0, 0)
        print("D06_ACTUAL_READ_CLOSE_CANCEL_NO_SUCCESSOR", flush=True)

        # Actual start ACK discarded, no report can recreate a local reserve cap.
        key = "b2-start-lost"
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        known = await staged(rr, "start")
        assert known.stage == "next"
        del known
        assert (await rr._regeneration_b2.report()).stage == "planned"
        fresh, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        assert await fresh.prepare_claim() == ("prep_unresolved", None)
        assert (await rows(e, scopes[key]))[1:8] == (1, 1, 1, 0, 0, 0, 0)
        print("D03_START_COMMITTED_ACK_DISCARD_NO_READBACK_MINT", flush=True)

        key = "b2-fence-short"
        reached = []
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        cap = await claim_cap(rr)
        claim = cap.values[0]
        vals = await short_params(e, claim)
        async with w.connect() as c:
            tx = await c.begin()
            try:
                await _configure(c, worker=True, catalog_version="r4b2")
                ident = await b1.identity(c)
                try:
                    await rr._regeneration_b2._tx(
                        "begin_regeneration_prepare_b1_v4",
                        b2._CLAIM + b2._LIMITS + ",:pid,:xid,:backend_start",
                        vals | ident,
                    )
                except DBAPIError as err:
                    assert getattr(
                        err.orig, "sqlstate", None
                    ) == "23514" and "B1 cannot adopt B2 scope" in str(err.orig)
                else:
                    raise AssertionError("B1 direct adoption unexpectedly accepted")
            finally:
                await tx.rollback()
        nxt = await rr._regeneration_b2.start(cap)
        res = await rr._regeneration_b2.reserve(nxt)
        claim, nonce, start, recipe, k, rn = res.values
        vals = (
            _claim_params(claim)
            | await rr._regeneration_b2.gate("reserved", 0)
            | dict(attempt_nonce=nonce, start_id=start, ordinal=k, reservation_nonce=rn)
        )
        for override in (
            dict(reservation_nonce=b1.uid(999)),
            dict(attempt_nonce=b1.uid(998)),
            dict(ordinal=1),
            dict(deployment_until=await b1.now(e) - timedelta(seconds=1)),
        ):
            async with w.begin() as worker:
                await _configure(worker, worker=True, catalog_version="r4b2")
                assert (
                    await rr._regeneration_b2._call(
                        worker,
                        "fence_regeneration_wire_b2_v4",
                        b2._FENCE,
                        vals | override,
                    )
                    is None
                )
        async with e.begin() as q:
            day = (
                await q.execute(
                    text(
                        "SELECT utc_day,(reserved_at AT TIME ZONE 'UTC')::date FROM publication_f6.regeneration_b2_reservation_v4 WHERE (target,due,ordinal)=(:target,:due,0)"
                    ),
                    claim.scope.params(),
                )
            ).one()
            assert day[0] == day[1]
        # Exact expired proof after known reserve; no fence/outer/leaf handler.
        stamp = await b1.now(e)
        rr.prove = AsyncMock(
            return_value=DeploymentProof(
                rr.spec.plan_hash(),
                rr.spec.source,
                rr.spec.image,
                rr.spec.host,
                rr.spec.restore_floor,
                True,
                True,
                stamp - timedelta(seconds=1),
                rr.spec.identity_source_tree,
            )
        )
        with patch.object(
            b2.MockOnlyPostGenerator,
            "_make_client",
            side_effect=AssertionError("invalid proof outer construction"),
        ):
            await b1.rejected(rr._regeneration_b2.generate(res))
        assert not reached and p.await_count == 0
        assert (await rows(e, scopes[key]))[4:8] == (1, 0, 0, 0)
        print("D01_D04_B1_DIRECT_ADOPTION_AND_FRESH_WIRE_PROOF_DENIED", flush=True)

        from app.publication_queue.derivative_reuse_r1 import _catalog as legacy_catalog
        from tools import catruler_queue_run as cli
        from tools import catruler_queue_supervisor as supervisor

        deny = AsyncMock(side_effect=AssertionError("unexpected provisioning"))
        with (
            patch.object(cli, "read_spec", return_value=plans["exact"].destination),
            patch.object(cli, "_diagnostic_sender", return_value=None),
            patch.object(cli, "resolve_runtime", deny),
        ):
            assert (
                await cli.execute(
                    SimpleNamespace(
                        mode="run-once",
                        spec_fd=3,
                        provision_fd=4,
                        resolver=None,
                        ticks=1,
                    )
                )
                == "not_admitted"
            )
            assert deny.await_count == 0
        with patch.object(
            supervisor,
            "_effect_fence",
            side_effect=AssertionError("unexpected supervisor fence"),
        ):
            assert supervisor.run_tick(plans["exact"].destination) == "not_admitted"
        async with e.connect() as cc:
            await cc.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
            for version in (1, 2, 3):
                await b1.rejected(legacy_catalog(cc, version=version))
        admin = b1.engine(socket, "catruler_queue_admin")
        try:
            d = plans["exact"].destination
            assert (
                await b1.scalar(
                    admin,
                    "SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)",
                    dict(
                        approval=b1.uid(801),
                        occurrence=d.occurrence,
                        target=d.target,
                        due=d.due,
                        epoch=d.epoch,
                        group=d.group,
                        account=ACCOUNT,
                        sha=d.source,
                        image=d.image,
                        config="f" * 64,
                        plan=d.plan_hash(),
                        deadline=d.deadline,
                    ),
                )
                is False
            )
        finally:
            await admin.dispose()
        print("D08_GENERIC_CLI_SUPERVISOR_ADMIN_OLD_CATALOG_HOLD", flush=True)

        key = "b2-reserve-fault"
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        controller = rr._regeneration_b2
        nxt = await staged(rr, "start")
        actual = controller._call

        async def reservation_fault(conn, name, args, params, **kwargs):
            result = await actual(conn, name, args, params, **kwargs)
            if name == "reserve_regeneration_item_b2_v4":
                assert result is not None
                await conn.execute(text("SELECT 1/0"))
            return result

        with patch.object(controller, "_call", reservation_fault):
            await b1.expect_sqlstate(controller.reserve(nxt), "22012")
        assert (await rows(e, scopes[key]))[4:7] == (0, 0, 0)
        with patch.object(
            type(w), "begin", side_effect=AssertionError("known rollback cap reused")
        ) as db:
            await b1.rejected(controller.reserve(nxt))
            assert db.call_count == 0
        print("D04_KNOWN_SQL_ROLLBACK_ONE_SHOT_CAP_CONSUMED", flush=True)

        # Actual unique B2 creator contention with two preallocated start xids,
        # distinct worker sessions and one durable attempt. No mock/provider.
        key = "b2-creator-race"
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        cap = await claim_cap(rr)
        claim = cap.values[0]
        controller = rr._regeneration_b2
        limits = await controller.gate("claimed", 0)
        vals = _claim_params(claim) | limits
        w2 = b1.engine(socket, "catruler_queue_worker")
        try:
            async with w.connect() as c1, w2.connect() as c2:
                t1 = await c1.begin()
                await c2.begin()
                try:
                    await _configure(c1, worker=True, catalog_version="r4b2")
                    await _configure(c2, worker=True, catalog_version="r4b2")
                    ids = await asyncio.gather(b1.identity(c1), b1.identity(c2))
                    assert (
                        ids[0]["pid"] != ids[1]["pid"]
                        and ids[0]["xid"] != ids[1]["xid"]
                    )
                    async with e.begin() as source_lock:
                        # Old generation row is deliberately locked; creator
                        # is metadata-only and cannot take that source lock.
                        await source_lock.execute(
                            text(
                                "SELECT ordinal FROM publication_f6.generation_item WHERE target=:target AND due=:source_due AND ordinal=0 FOR UPDATE"
                            ),
                            dict(target=key, source_due=due),
                        )
                        async with w.begin() as creator1:
                            await _configure(
                                creator1, worker=True, catalog_version="r4b2"
                            )
                            pid1 = (
                                await creator1.execute(text("SELECT pg_backend_pid()"))
                            ).scalar_one()
                            nonce = await controller._call(
                                creator1,
                                "begin_regeneration_prepare_b2_v4",
                                b2._CLAIM + b2._LIMITS + ",:pid,:xid,:backend_start",
                                vals | ids[0],
                            )
                            assert nonce is not None
                            # This exact INSERT is still uncommitted. A separate
                            # creator must encounter real unique-index lock wait.
                            async with w2.connect() as creator2:
                                await creator2.begin()
                                try:
                                    await _configure(
                                        creator2, worker=True, catalog_version="r4b2"
                                    )
                                    pid2 = (
                                        await creator2.execute(
                                            text("SELECT pg_backend_pid()")
                                        )
                                    ).scalar_one()
                                    assert (
                                        len({pid1, pid2, ids[0]["pid"], ids[1]["pid"]})
                                        == 4
                                    )
                                    await b1.expect_sqlstate(
                                        controller._call(
                                            creator2,
                                            "begin_regeneration_prepare_b2_v4",
                                            b2._CLAIM
                                            + b2._LIMITS
                                            + ",:pid,:xid,:backend_start",
                                            vals | ids[1],
                                        ),
                                        "55P03",
                                    )
                                finally:
                                    await creator2.rollback()
                            assert (await rows(e, scopes[key]))[2:4] == (0, 0)
                        assert (await rows(e, scopes[key]))[2:4] == (1, 0)
                    assert (
                        await controller._call(
                            c1,
                            "start_regeneration_prepare_b2_v4",
                            b2._START,
                            vals | dict(attempt_nonce=nonce),
                            row=True,
                        )
                        is not None
                    )
                    await t1.commit()
                finally:
                    await c1.rollback()
                    await c2.rollback()
            assert (await rows(e, scopes[key]))[1:4] == (1, 1, 1)
        finally:
            await w2.dispose()
        assert p.await_count == 0
        print("D03_ACTUAL_DISTINCT_B2_CREATOR_UNIQUE_CONTENTION", flush=True)

        # Real target/destination locks held by local wrapper reservation/fence
        # while independent worker uses exact same arguments. No fake success.
        key = "b2-reserve-fence-race"
        reached = []

        async def race_mock(req):
            reached.append(req.url.path)
            return response(0)

        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), race_mock)
        controller = rr._regeneration_b2
        cap = await staged(rr, "start")
        w2 = b1.engine(socket, "catruler_queue_worker")
        identities = []
        try:
            for routine, operation in (
                ("reserve_regeneration_item_b2_v4", controller.reserve),
                ("fence_regeneration_wire_b2_v4", controller.generate),
            ):
                entered = asyncio.Event()
                release = asyncio.Event()
                real = controller._call
                captured = {}

                async def pause(q, name, args, params, **kwargs):
                    value = await real(q, name, args, params, **kwargs)
                    if name == routine:
                        assert value is not None
                        captured.update(
                            args=args,
                            params=params,
                            pid=(
                                await q.execute(text("SELECT pg_backend_pid()"))
                            ).scalar_one(),
                        )
                        entered.set()
                        await asyncio.wait_for(release.wait(), 5)
                    return value

                with patch.object(controller, "_call", pause):
                    job = asyncio.create_task(operation(cap))
                    try:
                        await asyncio.wait_for(entered.wait(), 5)
                        async with w2.begin() as q:
                            await _configure(q, worker=True, catalog_version="r4b2")
                            pid = (
                                await q.execute(text("SELECT pg_backend_pid()"))
                            ).scalar_one()
                            assert pid != captured["pid"]
                            identities.append((captured["pid"], pid))
                            try:
                                async with q.begin_nested():
                                    other = await real(
                                        q, routine, captured["args"], captured["params"]
                                    )
                                    assert other is None
                            except DBAPIError as err:
                                assert getattr(err.orig, "sqlstate", None) == "55P03"
                        assert not reached
                    finally:
                        release.set()
                        cap = await job
            assert len(identities) == 2 and len(reached) == 1
            assert (await rows(e, scopes[key]))[4:7] == (1, 1, 0)
            await controller.store(cap)
            assert (await rows(e, scopes[key]))[4:7] == (1, 1, 1)
        finally:
            await w2.dispose()
        assert p.await_count == 0
        print(
            "D04_ACTUAL_RESERVATION_FENCE_LOCK_COMPETITION_ONE_MOCK_HANDLER", flush=True
        )

        # Short proof expires DURING actual policy await, before any claim or
        # inert constructor. No caller-supplied clock.
        key = "b2-proof-cross"
        reached = []
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        short = await b1.now(e) + timedelta(seconds=2)
        d = rr.spec
        rr.prove = AsyncMock(
            return_value=DeploymentProof(
                d.plan_hash(),
                d.source,
                d.image,
                d.host,
                d.restore_floor,
                True,
                True,
                short,
                d.identity_source_tree,
            )
        )
        real = rr._regeneration_b2.policy.status
        entered = []

        async def slow_policy(cfg):
            before = await b1.now(e)
            if not entered:
                assert before < short
            await b1.wait_until(e, short + timedelta(milliseconds=100), 5)
            after = await b1.now(e)
            assert after >= short
            entered.append((before, after))
            return await real(cfg)

        with (
            patch.object(rr._regeneration_b2.policy, "status", slow_policy),
            patch.object(
                b2.MockOnlyPostGenerator,
                "_make_client",
                side_effect=AssertionError("expired outer"),
            ) as outer,
            patch.object(
                httpx, "MockTransport", side_effect=AssertionError("expired leaf")
            ) as leaf,
        ):
            assert await rr.prepare_claim() == ("prep_unresolved", None)
            assert outer.call_count == leaf.call_count == 0
        assert entered and entered[0][0] < short <= entered[0][1]
        assert (await rows(e, scopes[key])) == (1,) + (0,) * 14 and p.await_count == 0
        print("D02_REAL_POLICY_AWAIT_CROSSES_FRESH_PROOF_EXPIRY", flush=True)

        # Actual result store precommit fault: parsed cap consumed, durable
        # possible-wire retained, no result/successor/re-wire.
        key = "b2-store-fault"
        reached = []

        async def store_mock(req):
            reached.append(req.url.path)
            return response(0)

        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), store_mock)
        cap = await staged(rr, "parsed")
        controller = rr._regeneration_b2
        real = controller._call

        async def store_fault(q, name, args, params, **kwargs):
            result = await real(q, name, args, params, **kwargs)
            if name == "store_regeneration_result_b2_v4":
                assert result is not None
                await q.execute(text("SELECT 1/0"))
            return result

        with patch.object(controller, "_call", store_fault):
            await b1.expect_sqlstate(controller.store(cap), "22012")
        with patch.object(
            type(w), "begin", side_effect=AssertionError("rollback receipt reused")
        ) as db:
            await b1.rejected(controller.store(cap))
            assert db.call_count == 0
        assert (
            (await rows(e, scopes[key]))[4:8] == (1, 1, 0, 0)
            and len(reached) == 1
            and p.await_count == 0
        )
        print("D06_ACTUAL_STORE_PRECOMMIT_ROLLBACK_CONSUMED_NO_REWIRE", flush=True)

        # Real post-decode proof shortening rolls back same-transaction origin;
        # known final READY COMMIT ACK loss cannot re-enter any work.
        for key, mode in (("b2-origin-short", "short"), ("b2-ready-ack", "lost")):
            reached = []

            async def ready_mock(req):
                k = len(reached)
                reached.append(req.url.path)
                return response(k)

            rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), ready_mock)
            cap = await staged(rr, "all")
            controller = rr._regeneration_b2
            if mode == "short":
                original = b2.image_fingerprint
                async_short = DeploymentProof(
                    rr.spec.plan_hash(),
                    rr.spec.source,
                    rr.spec.image,
                    rr.spec.host,
                    rr.spec.restore_floor,
                    True,
                    True,
                    await b1.now(e) + timedelta(seconds=8),
                    rr.spec.identity_source_tree,
                )

                pre_load = await controller.report()
                assert (
                    pre_load.stage == "all_stored"
                    and pre_load.current_until > async_short.valid_until
                )
                decoded = []

                def shorten(raw):
                    value = original(raw)
                    decoded.append(value)
                    rr.prove = AsyncMock(return_value=async_short)
                    return value

                with patch.object(b2, "image_fingerprint", shorten):
                    await b1.rejected(controller.finish(cap))
                assert len(decoded) == 4
                assert (await rows(e, scopes[key]))[7] == 0
                assert (await controller.report()).stage == "all_stored"
            else:
                tagged = set()
                real_call = controller._call
                real_begin = type(w).begin

                async def mark(q, name, args, params, **kwargs):
                    value = await real_call(q, name, args, params, **kwargs)
                    if name == "finish_regeneration_ready_b2_v4":
                        assert value is True
                        tagged.add(id(q))
                    return value

                @asynccontextmanager
                async def lost_begin(engine):
                    async with real_begin(engine) as q:
                        yield q
                    if id(q) in tagged:
                        raise ConnectionError("synthetic READY committed ACK loss")

                with (
                    patch.object(controller, "_call", mark),
                    patch.object(type(w), "begin", lost_begin),
                ):
                    try:
                        await controller.finish(cap)
                    except ConnectionError as err:
                        assert str(err) == "synthetic READY committed ACK loss"
                    else:
                        raise AssertionError("READY success ACK unexpectedly delivered")
                assert (await rows(e, scopes[key]))[7] == 1
                assert (await controller.report()).stage == "ready"
                assert await rr.preparation_ready_proof() == "ready_proven"
            with patch.object(
                type(w), "begin", side_effect=AssertionError("origin cap reused")
            ) as db:
                await b1.rejected(controller.finish(cap))
                assert db.call_count == 0
            assert len(reached) == 5 and p.await_count == 0
        print("D07_SHORTENED_POST_DECODE_PROOF_AND_LOST_READY_COMMIT_ACK", flush=True)

        key = "b2-pre-drift"
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        cap = await claim_cap(rr)
        claim = cap.values[0]
        controller = rr._regeneration_b2
        limits = await controller.gate("claimed", 0)
        async with w.connect() as start_conn:
            tx = await start_conn.begin()
            try:
                await _configure(start_conn, worker=True, catalog_version="r4b2")
                ident = await b1.identity(start_conn)
                async with e.connect() as owner:
                    dirty = await owner.begin()
                    try:
                        await owner.execute(
                            text(
                                "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                            ),
                            claim.scope.params(),
                        )
                        await owner.execute(
                            text(
                                "SET LOCAL SESSION AUTHORIZATION catruler_queue_worker"
                            )
                        )
                        assert (
                            await controller._call(
                                owner,
                                "begin_regeneration_prepare_b2_v4",
                                b2._CLAIM + b2._LIMITS + ",:pid,:xid,:backend_start",
                                _claim_params(claim) | limits | ident,
                            )
                            is None
                        )
                    finally:
                        await dirty.rollback()
            finally:
                await tx.rollback()
        assert (await rows(e, scopes[key]))[2:4] == (0, 0)
        # Exact restored scope and one local known claim may start normally;
        # the failed raw precreator read had no fence and no provider effect.
        started = await controller.start(cap)
        assert started.stage == "next" and (await rows(e, scopes[key]))[2:4] == (1, 1)
        assert p.await_count == 0
        print("D03_PREEXISTING_CHILD_DRIFT_CREATOR_FAILS_WITHOUT_FENCE", flush=True)

        # Delayed, known possible-wire COMMIT ACK is distinct from lost ACK.
        # The post-commit fresh gate must prevent even mock leaf construction.
        key = "b2-delayed-fence-ack"
        reached = []
        rr, p = runtime(w, plans[key], scopes[key], await b1.now(e), never_handler)
        cap = await staged(rr, "reserve")
        controller = rr._regeneration_b2
        short = await b1.now(e) + timedelta(seconds=6)
        d = rr.spec
        rr.prove = AsyncMock(
            return_value=DeploymentProof(
                d.plan_hash(),
                d.source,
                d.image,
                d.host,
                d.restore_floor,
                True,
                True,
                short,
                d.identity_source_tree,
            )
        )
        real = controller._tx
        committed = []

        async def delayed_ack(name, args, params, **kwargs):
            result = await real(name, args, params, **kwargs)
            if name == "fence_regeneration_wire_b2_v4":
                before = await b1.now(e)
                assert before < short and result is not None
                assert (await rows(e, scopes[key]))[5] == 1
                await b1.wait_until(e, short + timedelta(milliseconds=100), 10)
                after = await b1.now(e)
                assert after >= short
                committed.append((before, after))
            return result

        mock_class = httpx.MockTransport
        constructions = []

        def construct(handler):
            constructions.append(handler.__name__)
            return mock_class(handler)

        with (
            patch.object(controller, "_tx", delayed_ack),
            patch.object(httpx, "MockTransport", side_effect=construct),
        ):
            await b1.rejected(controller.generate(cap))
        assert committed and committed[0][0] < short <= committed[0][1]
        assert constructions == ["deny_all"] and not reached and p.await_count == 0
        assert (await rows(e, scopes[key]))[4:8] == (1, 1, 0, 0)
        with patch.object(
            type(w), "begin", side_effect=AssertionError("delayed ACK cap reused")
        ) as db:
            await b1.rejected(controller.generate(cap))
            assert db.call_count == 0
        print(
            "D04_KNOWN_DELAYED_POSSIBLE_WIRE_ACK_EXPIRES_BEFORE_MOCK_LEAF", flush=True
        )

        # D09 private table rights, exact body/role/census, metadata-only proof.
        for table in (
            "regeneration_b2_scope_protocol_v4",
            "regeneration_b2_prepare_attempt_v4",
            "regeneration_b2_start_witness_v4",
            "regeneration_b2_reservation_v4",
            "regeneration_b2_wire_v4",
            "regeneration_b2_result_v4",
            "regeneration_generated_origin_v4",
            "generation_item",
        ):
            for statement in (
                "SELECT count(*) FROM publication_f6." + table,
                "DELETE FROM publication_f6." + table,
                "TRUNCATE publication_f6." + table,
                "INSERT INTO publication_f6."
                + table
                + "(target,due) VALUES(:target,:due)",
                "UPDATE publication_f6."
                + table
                + " SET target=target WHERE (target,due)=(:target,:due)",
            ):
                await b1.expect_sqlstate(
                    b1.exec_sql(w, statement, scope.params()), "42501"
                )
        for table in (
            "regeneration_b2_scope_protocol_v4",
            "regeneration_b2_prepare_attempt_v4",
            "regeneration_b2_start_witness_v4",
            "regeneration_b2_reservation_v4",
            "regeneration_b2_wire_v4",
            "regeneration_b2_result_v4",
            "regeneration_generated_origin_v4",
        ):
            await b1.expect_sqlstate(
                b1.exec_sql(
                    e,
                    "DELETE FROM publication_f6."
                    + table
                    + " WHERE (target,due)=(:target,:due)",
                    scope.params(),
                ),
                "23514",
            )
        # No raw old payload loading by direct scoped READY metadata, wrapper
        # catalogue deliberately fails closed under same rollback-only body drift.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='forbidden old payload helper'; END $$"
                    )
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                report = (
                    await c.execute(
                        text(
                            f"SELECT * FROM publication_f6.report_regeneration_b2_v4({b2._ARGS})"
                        ),
                        scope.params(),
                    )
                ).one()
                assert (
                    report.stage == "ready" and report.prefix == 5 and len(report) == 5
                )
                await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
                await b1.rejected(b1._catalog(c, worker=True, catalog_version="r4b2"))
            finally:
                await tx.rollback()
        # Prior stock and R4A modes remain dormant for exact B2 keys.
        for key in scopes:
            await b1.r1.no_runtime(e, plans[key])
        # Ordinary worker cannot call owner-only archive metadata.
        await b1.expect_sqlstate(
            b1.scalar(
                w,
                "SELECT count(*) FROM publication_f6.regeneration_archive_meta_v4(:target,:due)",
                dict(target="exact", due=due),
            ),
            "42501",
        )
        assert await b1.old_history(e, due) == old
        print("D09_PRIVATE_ACL_METADATA_ONLY_NO_ADOPTION_RAW_PAYLOAD", flush=True)

        # D08 real mixed stock sweep. Seed a distinct ordinary stock target and
        # claim/start it using unchanged Queue. Derivatives never transition.
        stock = dict(
            target="b2-stock",
            due=future,
            prepare=future - timedelta(minutes=10),
            deadline=future + timedelta(minutes=1),
        )
        stock_account = "e" * 32
        async with e.begin() as c:
            await c.execute(
                text("INSERT INTO publication_f6.free_policy VALUES(:account,3)"),
                {"account": stock_account},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('b2-stock',1,true,true,true,:account,'cf_flux_klein',990)"
                ),
                {"account": stock_account},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(:target,:due,:prepare,:deadline)"
                ),
                stock,
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                ),
                stock,
            )
        ev = Evidence(
            "b2-stock", 1, stock_account, "cf_flux_klein", future, True, True, 990
        )
        stock_claim = await Queue(e).claim_prep(ev, lease=timedelta(seconds=30))
        assert stock_claim is not None and await Queue(e).prep_fence(stock_claim, ev)
        durable = {key: await scoped_digest(e, s) for key, s in scopes.items()}
        current = await b1.now(e)
        last_lease = await b1.scalar(
            e,
            "SELECT max(lease_until) FROM publication_f6.appointment WHERE due=:due AND state='preparing'",
            dict(due=future),
        )
        assert current < future and last_lease < future
        await b1.wait_until(e, last_lease + timedelta(seconds=1), 175)
        assert await b1.now(e) < future
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await b1.scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='b2-stock'",
            )
            == "prep_unknown"
        )
        assert (
            await b1.scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='b2-stock' AND kind='prep_unknown'",
            )
            == 1
        )
        assert {key: await scoped_digest(e, s) for key, s in scopes.items()} == durable
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES('exact',:due,clock_timestamp(),'scheduled')"
                    ),
                    dict(due=future),
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (
                    await c.execute(
                        text(
                            f"SELECT * FROM publication_f6.report_regeneration_b2_v4({b2._ARGS})"
                        ),
                        scope.params(),
                    )
                ).one_or_none() is None
            finally:
                await tx.rollback()
        await b1.expect_sqlstate(
            b1.exec_sql(
                e,
                "UPDATE publication_f6.appointment SET state='missed',prep_attempts=2 WHERE (target,due)=(:target,:due)",
                scope.params(),
            ),
            "23514",
        )
        print("D08_ACTUAL_LEASE_ONLY_MIXED_STOCK_SWEEP_RAW_DRIFT_HOLD", flush=True)
        await b1.wait_until(e, stock["deadline"] + timedelta(seconds=1), 700)
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        async with e.connect() as q:
            tx = await q.begin()
            try:
                await q.execute(
                    text(
                        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES('exact',:due,clock_timestamp(),'scheduled')"
                    ),
                    dict(due=future),
                )
                before = (
                    await q.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                ).scalar_one()
                assert (
                    await q.execute(
                        text(
                            "UPDATE publication_f6.appointment SET state='missed' WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                ).rowcount == 0
                assert (
                    await q.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.event WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                ).scalar_one() == before
                assert (
                    await q.execute(
                        text(
                            "SELECT count(*) FROM publication_f6.expiry_audit WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                ).scalar_one() == 0
                await q.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (
                    await q.execute(
                        text(
                            f"SELECT * FROM publication_f6.report_regeneration_b2_v4({b2._ARGS})"
                        ),
                        scope.params(),
                    )
                ).one_or_none() is None
            finally:
                await tx.rollback()
        assert await scoped_digest(e, scope) == durable["exact"]
        expiry = b1.engine(socket, "catruler_queue_expiry")
        try:
            for key, sp in scopes.items():
                d = plans[key].destination
                assert (
                    await b1.scalar(
                        expiry,
                        "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                        dict(
                            target=d.target,
                            due=d.due,
                            prepare=d.prepare_at,
                            deadline=d.deadline,
                            plan=d.plan_hash(),
                            epoch=d.epoch,
                            occurrence=d.occurrence,
                        ),
                    )
                    == "expiry_deferred"
                )
        finally:
            await expiry.dispose()
        assert {key: await scoped_digest(e, s) for key, s in scopes.items()} == durable
        consumed = 0
        for s in scopes.values():
            counts = await rows(e, s)
            consumed += counts[1]
            assert counts[-5:] == (0, 0, 0, 0, 0)
        assert await b1.quota(e) == quota_before + consumed
        assert await b1.old_history(e, due) == old
        print(
            "D08_D09_ACTUAL_DEADLINE_READY_AND_STARTED_NO_OP_HISTORY_QUOTA_PARITY",
            flush=True,
        )
    finally:
        if w is not None:
            await w.dispose()
        try:
            if granted:
                await b1.exec_sql(
                    e,
                    "REVOKE USAGE ON SCHEMA publication_f6 FROM catruler_queue_worker",
                )
                assert await b1.catalog_counter(e) == acl
        finally:
            await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(r4a.seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        with common.exact_socket_fence(sys.argv[2]):
            asyncio.run(exercise(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    else:
        raise SystemExit(2)
