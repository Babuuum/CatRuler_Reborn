"""Actual guarded caption routes with independent PostgreSQL wire oracle."""

import asyncio
import json
import socket
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from time import time

import httpx
import pytest

from app.publication_queue.caption_fallback import (
    CHAT_URL,
    KEY_URL,
    MODEL_URL,
    OPEN_MODEL,
    CaptionFallback,
    CaptionRole,
)
from app.publication_queue.domain import digest
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN, response
from f6_tests.test_generation_pg import setup
from f6_tests.test_vk_durable import cluster as _pg16_fixture
from f6_tests.test_vk_durable import scenario

cluster = _pg16_fixture

GIGA_KEY = "SYNTHETIC-only-gigachat"
OR_KEY = "SYNTHETIC-only-openrouter"


class JsonStream(httpx.AsyncByteStream):
    def __init__(self, value):
        self._data = json.dumps(value).encode()

    async def __aiter__(self):
        yield self._data


def json_reply(value, status=200):
    return httpx.Response(
        status,
        stream=JsonStream(value),
        headers={
            "Content-Type": "application/json",
            "Date": format_datetime(datetime.now(UTC), usegmt=True),
        },
    )


def test_caption_migration_matches_fresh_schema():
    fresh = Path("app/publication_queue/schema.sql").read_text()
    upgrade = Path("deploy/catruler-queue/caption-fallback.sql").read_text()

    def ddl(s):
        return s.split("-- BEGIN CAPTION FALLBACK SCHEMA")[1].split(
            "-- END CAPTION FALLBACK SCHEMA"
        )[0]

    assert ddl(fresh) == ddl(upgrade)


@pytest.mark.parametrize(
    "case",
    [
        "first_wins",
        "giga_wins",
        "openrouter_wins",
        "giga_unknown_then_openrouter",
        "pers_and_uncapped",
        "wrong_model_price",
        "wrong_key_scope",
        "zero_counter",
        "cloudflare_pool_exhausted",
        "lost_rank_ack",
        "rank0_tx_rollback",
        "rank0_stale_owner",
        "rank0_prior_day_valid",
        "rank0_prior_day_stale",
        "rank0_cross_midnight_before_wire",
        "rank0_expiry_closure",
        "legacy_expiry_unchanged",
        "rank0_concurrent_tx",
        "old_migration",
        "vk_drift",
        "late_value",
        "no_image_reserve",
        "v2_119",
        "v2_120",
        "v2_121",
        "v2_301",
        "v2_bad_shape",
        "v2_errors",
        "v2_conflicting_response",
        "v2_duplicate_keys",
        "v2_cap_exhausted",
        "v2_empty",
        "v2_length",
        "v2_unknown_finish",
        "v2_migration",
        "v2_legacy_no_replay",
    ],
)
def test_ordered_durable_caption_routes(
    cluster,
    case,
    caplog,
    capsys,
    monkeypatch,
):
    original_dns = socket.getaddrinfo

    def fixture_dns(host, *args, **kwargs):
        if host != "127.0.0.1":
            pytest.fail("unapproved DNS in disposable caption fixture")
        return original_dns(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", fixture_dns)

    async def check(f):
        from app.core.services.generation.credential_routes.text import (
            GIGACHAT_CHAT_URL,
            GIGACHAT_OAUTH_URL,
        )

        calls, opens = [], []
        now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
        due = now + (
            timedelta(seconds=30)
            if case == "no_image_reserve"
            else timedelta(minutes=5)
        )
        if case == "late_value":
            from app.publication_queue import prep_worker

            monkeypatch.setattr(prep_worker, "RANK_BUDGET_SECONDS", 0.5)
        image_calls = 0

        async def physical(req):
            nonlocal image_calls
            url = str(req.url)
            if req.method == "POST" and url not in (GIGACHAT_OAUTH_URL,):
                async with f.observer.begin() as conn:
                    # No queue DB lock is held across any inference boundary.
                    from sqlalchemy import text

                    await conn.execute(
                        text(
                            "SELECT * FROM publication_f6.caption_attempt FOR UPDATE NOWAIT"
                        )
                    )
                    rows = (
                        await conn.execute(
                            text(
                                "SELECT rank,state FROM publication_f6.caption_attempt ORDER BY rank"
                            )
                        )
                    ).all()
                    if url.endswith("/@cf/zai-org/glm-4.7-flash"):
                        rank0 = (
                            await conn.execute(
                                text(
                                    """
                            SELECT c.atomic_rank0,c.owner,g.status,g.reserved_owner,
                                   g.utc_day=(c.reserved_at AT TIME ZONE 'UTC')::date
                            FROM publication_f6.caption_attempt c
                            JOIN publication_f6.generation_item g USING(target,due,ordinal)
                            WHERE c.rank=0
                        """
                                )
                            )
                        ).one()
                        assert rank0[0] is True and rank0[1] == rank0[3]
                        assert rank0[2] == "reserved" and rank0[4] is True
                if (
                    url.endswith("/@cf/zai-org/glm-4.7-flash")
                    or url == GIGACHAT_CHAT_URL
                    or url == CHAT_URL
                ):
                    assert rows[-1][1] == "reserved"
                else:
                    assert rows[-1][1] == "winner"

            if url.endswith("/@cf/zai-org/glm-4.7-flash"):
                calls.append("cf")
                payload = json.loads(req.content)
                assert payload["chat_template_kwargs"] == {"enable_thinking": False}
                assert payload["max_completion_tokens"] == 160
                if case == "v2_cap_exhausted":
                    return httpx.Response(
                        429,
                        json={
                            "success": False,
                            "errors": [{"code": 3036}],
                        },
                    )
                if case == "v2_duplicate_keys":
                    return httpx.Response(
                        200, content=b'{"success":false,"success":true,"result":{}}'
                    )
                if case.startswith("v2_"):
                    assert "не больше 120 символов" in payload["messages"][0]["content"]
                    n = int(case[3:]) if case[3:].isdigit() else 120
                    content = "К" * (n - 1) + "."
                    choice = {
                        "message": {"content": "" if case == "v2_empty" else content},
                        "finish_reason": {
                            "v2_length": "length",
                            "v2_unknown_finish": "other",
                        }.get(case, "stop"),
                    }
                    result = {
                        "choices": (
                            [choice, choice] if case == "v2_bad_shape" else [choice]
                        )
                    }
                    envelope = {"success": True, "result": result}
                    if case == "v2_errors":
                        envelope["errors"] = [{"code": 3036}]
                    if case == "v2_conflicting_response":
                        result["response"] = "Другая подпись."
                    return json_reply(envelope)
                if case in (
                    "first_wins",
                    "old_migration",
                    "rank0_concurrent_tx",
                    "rank0_prior_day_valid",
                ):
                    return response(0)
                if case == "late_value":
                    try:
                        await asyncio.sleep(10)
                    except asyncio.CancelledError:
                        return response(0)
                if case == "vk_drift":
                    await f.sql(
                        """
                        INSERT INTO publication_f6.event(target,due,at,kind)
                        VALUES('one',:due,clock_timestamp(),'intent')
                    """,
                        due=due,
                    )
                if case == "cloudflare_pool_exhausted":
                    return httpx.Response(
                        429, json={"success": False, "errors": [{"code": 3036}]}
                    )
                raise httpx.ReadTimeout(TOKEN)
            if "flux-2-klein-4b" in url:
                calls.append("image")
                image_calls += 1
                return response(image_calls)
            if url == GIGACHAT_OAUTH_URL:
                calls.append("giga_auth")
                assert req.headers["authorization"] == "Basic " + GIGA_KEY
                assert req.content == b"scope=GIGACHAT_API_B2B"
                return json_reply(
                    {
                        "access_token": "synthetic-giga-temp",
                        "expires_at": int(time() + 1000) * 1000,
                    }
                )
            if url == GIGACHAT_CHAT_URL:
                calls.append("giga")
                assert req.headers["authorization"] == "Bearer synthetic-giga-temp"
                assert json.loads(req.content)["model"] == "GigaChat-2"
                if case == "giga_unknown_then_openrouter":
                    raise httpx.ReadTimeout(GIGA_KEY)
                return json_reply(
                    {
                        "choices": [
                            {
                                "finish_reason": "stop",
                                "message": {"content": "Кот в синем шарфе."},
                            }
                        ]
                    }
                )
            assert req.headers["authorization"] == "Bearer " + OR_KEY
            if url == KEY_URL:
                calls.append("or_key")
                return json_reply(
                    {
                        "data": {
                            "label": "test-scope",
                            "limit": 0,
                            "limit_remaining": (
                                None if case == "pers_and_uncapped" else 0
                            ),
                            "is_free_tier": True,
                            "free_model_daily_requests": {
                                "remaining": 0 if case == "zero_counter" else 2,
                                "used": 2 if case == "zero_counter" else 0,
                                "limit": 2,
                            },
                        }
                    }
                )
            if url == MODEL_URL:
                calls.append("or_model")
                return json_reply(
                    {
                        "data": {
                            "id": OPEN_MODEL,
                            "pricing": {
                                "prompt": "0",
                                "completion": (
                                    "0.001" if case == "wrong_model_price" else "0"
                                ),
                            },
                        }
                    }
                )
            assert url == CHAT_URL and req.method == "POST"
            calls.append("or")
            payload = json.loads(req.content)
            assert payload["model"] == OPEN_MODEL and "models" not in payload
            assert payload["provider"] == {
                "only": ["approved-provider"],
                "allow_fallbacks": False,
                "require_parameters": True,
                "max_price": {"prompt": 0, "completion": 0},
            }
            return json_reply(
                {
                    "model": OPEN_MODEL,
                    "choices": [
                        {
                            "finish_reason": "stop",
                            "message": {"content": "Кот на крыше."},
                        }
                    ],
                }
            )

        q, worker = await setup(f, physical)
        await f.sql("DELETE FROM publication_f6.appointment")
        await f.sql(
            """
            INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
            VALUES('one',:due,:prep,:end)
        """,
            due=due,
            prep=now - timedelta(seconds=5),
            end=due + timedelta(minutes=1),
        )
        if case == "old_migration":
            from sqlalchemy import text

            async with f.engine.begin() as conn:
                await conn.execute(
                    text(
                        "DROP FUNCTION publication_f6.close_expired_atomic_caption(text,timestamptz,uuid)"
                    )
                )
                await conn.execute(text("DROP TABLE publication_f6.caption_attempt"))
                await conn.execute(
                    text("DROP FUNCTION publication_f6.seal_caption_attempt()")
                )
            async with f.engine.connect() as conn:
                raw = await conn.get_raw_connection()
                await raw.driver_connection.execute(
                    Path("deploy/catruler-queue/caption-fallback.sql").read_text()
                )
                for migration in (
                    "caption-projection-v2.sql",
                    "caption-body-v3.sql",
                    "caption-admission-diagnostics.sql",
                ):
                    await raw.driver_connection.execute(
                        Path("deploy/catruler-queue", migration).read_text()
                    )

        if case.startswith("v2_"):
            worker.caption_version = 2
        if case == "v2_migration":
            from sqlalchemy import text

            async with f.engine.begin() as conn:
                await conn.execute(
                    text(
                        """
                    ALTER TABLE publication_f6.caption_attempt
                    DROP CONSTRAINT caption_attempt_reason_check,
                    ADD CONSTRAINT caption_attempt_reason_check CHECK (reason IS NULL OR reason != 'caption_too_long')
                """
                    )
                )
            async with f.engine.connect() as conn:
                raw = await conn.get_raw_connection()
                await raw.driver_connection.execute(
                    Path("deploy/catruler-queue/caption-projection-v2.sql").read_text()
                )
        if case == "v2_legacy_no_replay":
            from app.publication_queue.generation_adapter import Recipe

            legacy = Recipe.from_due(ACCOUNT, due)
            await f.sql(
                """
                INSERT INTO publication_f6.generation_item
                    (target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
                VALUES ('one',:due,:n,:fingerprint,:account,:prompt,:route,:model,:seed)
            """,
                due=due,
                **q._plan(legacy, 0),
            )

        def role(name, key, scope):
            def secret():
                opens.append(name)
                return key

            return CaptionRole(
                name + "-account",
                digest(
                    (
                        key
                        if not (case == "wrong_key_scope" and name == "or")
                        else "different-test-key"
                    ).encode()
                ),
                secret,
                now,
                now + timedelta(minutes=4),
                True,
                True,
                True,
                scope,
                "approved-provider",
                True,
                True,
                "test-scope",
            )

        giga = role(
            "giga",
            GIGA_KEY,
            (
                "GIGACHAT_API_B2B"
                if case in ("giga_wins", "giga_unknown_then_openrouter")
                else "GIGACHAT_API_PERS"
            ),
        )
        router = role("or", OR_KEY, "openrouter_zero_cap")

        async def gate():
            return None

        worker.caption = CaptionFallback(
            ACCOUNT, giga, router, lambda: httpx.MockTransport(physical), gate
        )
        if case == "rank0_tx_rollback":

            async def fail(*args, **kwargs):
                raise TimeoutError("synthetic rollback before intent")

            q._caption_context = fail
        if case == "rank0_stale_owner":
            from dataclasses import replace
            from uuid import uuid4

            original_begin = q.begin_caption

            async def stale(claim, *args, **kwargs):
                return await original_begin(
                    replace(claim, owner=uuid4()), *args, **kwargs
                )

            q.begin_caption = stale
        if case in {
            "rank0_prior_day_valid",
            "rank0_prior_day_stale",
            "rank0_cross_midnight_before_wire",
        }:
            from dataclasses import replace

            from app.publication_queue import prep_worker as prep

            real_begin = q.begin_caption

            class FollowingMidnight(datetime):
                @classmethod
                def now(cls, tz=None):
                    next_day = datetime.now(UTC).date() + timedelta(days=1)
                    instant = datetime.combine(
                        next_day, datetime.min.time(), tzinfo=UTC
                    )
                    return (
                        instant.astimezone(tz) if tz else instant.replace(tzinfo=None)
                    )

            async def simulated_midnight(claim, evidence, recipe, authority, **kwargs):
                if kwargs["choice"].rank != 0:
                    return await real_begin(
                        claim, evidence, recipe, authority, **kwargs
                    )
                if case.startswith("rank0_prior_day"):
                    # Reconstruct the prior-day admission ledger from a real claim
                    # in this disposable DB, without changing PostgreSQL clocks.
                    await f.sql(
                        "UPDATE publication_f6.prep_budget SET utc_day=utc_day-1"
                    )
                    await f.sql(
                        "UPDATE publication_f6.event SET at=at-interval '1 day' WHERE kind='preparing'"
                    )
                if case == "rank0_prior_day_stale":
                    authority = replace(
                        authority, valid_until=datetime.now(UTC) - timedelta(seconds=1)
                    )
                admitted = await real_begin(
                    claim, evidence, recipe, authority, **kwargs
                )
                if case == "rank0_cross_midnight_before_wire":
                    monkeypatch.setattr(prep, "datetime", FollowingMidnight)
                return admitted

            q.begin_caption = simulated_midnight
            if case == "rank0_cross_midnight_before_wire":
                worker.caption = CaptionFallback(
                    ACCOUNT, None, None, lambda: httpx.MockTransport(physical), gate
                )
        if case in ("rank0_expiry_closure", "legacy_expiry_unchanged"):
            worker.caption.deadline = lambda _: datetime.now(UTC) + timedelta(seconds=1)
        if case in ("lost_rank_ack", "rank0_expiry_closure", "legacy_expiry_unchanged"):
            begin = q.begin_caption

            async def lost(*args, **kwargs):
                if case == "legacy_expiry_unchanged":
                    # Preserve the old two-commit seam and old marker for comparison.
                    await q.reserve_generation(*args, 0)
                    kwargs["rank0_atomic"] = False
                await begin(*args, **kwargs)
                raise TimeoutError(TOKEN)

            q.begin_caption = lost

        expected = {
            "vk_drift": ("prep_unresolved", ["cf"], ["reserved"]),
            "late_value": (
                "ready",
                ["cf", "or_key", "or_model", "or"],
                ["unknown", "skipped", "winner"],
            ),
            "no_image_reserve": ("prep_unresolved", [], []),
            "first_wins": ("ready", ["cf"], ["winner"]),
            "old_migration": ("ready", ["cf"], ["winner"]),
            "giga_wins": ("ready", ["cf", "giga_auth", "giga"], ["unknown", "winner"]),
            "openrouter_wins": (
                "ready",
                ["cf", "or_key", "or_model", "or"],
                ["unknown", "skipped", "winner"],
            ),
            "giga_unknown_then_openrouter": (
                "ready",
                ["cf", "giga_auth", "giga", "or_key", "or_model", "or"],
                ["unknown", "unknown", "winner"],
            ),
            "pers_and_uncapped": (
                "prep_unresolved",
                ["cf", "or_key"],
                ["unknown", "skipped", "skipped"],
            ),
            "wrong_model_price": (
                "prep_unresolved",
                ["cf", "or_key", "or_model"],
                ["unknown", "skipped", "skipped"],
            ),
            "wrong_key_scope": (
                "prep_unresolved",
                ["cf"],
                ["unknown", "skipped", "skipped"],
            ),
            "zero_counter": (
                "prep_unresolved",
                ["cf", "or_key"],
                ["unknown", "skipped", "skipped"],
            ),
            "cloudflare_pool_exhausted": (
                "free_cap_exhausted",
                ["cf"],
                ["pool_exhausted"],
            ),
            "lost_rank_ack": ("prep_unresolved", [], ["reserved"]),
            "rank0_tx_rollback": ("prep_unresolved", [], []),
            "rank0_stale_owner": ("prep_unresolved", [], []),
            "rank0_prior_day_valid": ("ready", ["cf"], ["winner"]),
            "rank0_prior_day_stale": ("prep_unresolved", [], []),
            "rank0_cross_midnight_before_wire": (
                "prep_unresolved",
                [],
                ["unknown", "skipped", "skipped"],
            ),
            "rank0_expiry_closure": ("prep_unresolved", [], ["reserved"]),
            "legacy_expiry_unchanged": ("prep_unresolved", [], ["reserved"]),
            "rank0_concurrent_tx": ("ready", ["cf"], ["winner"]),
        }
        rejections = {
            "v2_121": "caption_too_long",
            "v2_301": "caption_too_long",
            "v2_bad_shape": "caption_shape",
            "v2_errors": "caption_shape",
            "v2_conflicting_response": "caption_shape",
            "v2_duplicate_keys": "caption_shape",
            "v2_empty": "caption_content_missing",
            "v2_length": "caption_finish_length",
            "v2_unknown_finish": "caption_finish_unconfirmed",
        }
        if case in rejections:
            # Disable alternates for rejection cases; assert zero physical image calls.
            worker.caption = CaptionFallback(
                ACCOUNT, None, None, lambda: httpx.MockTransport(physical), gate
            )
            expected[case] = (
                "prep_unresolved",
                ["cf"],
                ["unknown", "skipped", "skipped"],
            )
        if case == "v2_cap_exhausted":
            expected[case] = ("free_cap_exhausted", ["cf"], ["pool_exhausted"])
        if case in ("v2_119", "v2_120", "v2_migration"):
            expected[case] = ("ready", ["cf"], ["winner"])
        if case == "v2_legacy_no_replay":
            expected[case] = ("prep_unresolved", [], [])
        status, prefix, states = expected[case]
        if case == "rank0_concurrent_tx":
            from copy import copy

            rival = copy(worker)
            rival.queue = type(q)(f.observer)
            assert sorted(
                await asyncio.gather(worker.prep_once(), rival.prep_once())
            ) == ["idle", "ready"]
        else:
            assert await worker.prep_once() == status
        assert calls == prefix + (["image"] * 4 if status == "ready" else [])
        if case in {
            "rank0_concurrent_tx",
            "rank0_prior_day_valid",
            "rank0_prior_day_stale",
            "rank0_cross_midnight_before_wire",
        }:
            used = (
                await f.sql(
                    "SELECT used FROM publication_f6.prep_budget WHERE account=:account",
                    account=ACCOUNT,
                )
            ).scalar_one()
            assert used == 1
        if case in {
            "rank0_prior_day_valid",
            "rank0_prior_day_stale",
            "rank0_cross_midnight_before_wire",
        }:
            budget = (
                await f.sql(
                    "SELECT utc_day FROM publication_f6.prep_budget WHERE account=:account",
                    account=ACCOUNT,
                )
            ).scalar_one()
            generation = (
                await f.sql(
                    "SELECT status,utc_day FROM publication_f6.generation_item WHERE ordinal=0"
                )
            ).one()
            today = (
                await f.sql("SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date")
            ).scalar_one()
            if case.startswith("rank0_prior_day"):
                assert budget == today - timedelta(days=1)
            if case == "rank0_prior_day_stale":
                assert tuple(generation) == ("planned", None)
            elif case == "rank0_prior_day_valid":
                assert tuple(generation) == ("ready", today)
            else:
                assert budget == today and tuple(generation) == ("reserved", today)
        if case in rejections:
            diag = (
                await f.sql(
                    "SELECT reason,handler_entered,http_status FROM publication_f6.caption_attempt WHERE rank=0"
                )
            ).one()
            assert tuple(diag) == (rejections[case], True, 200)
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
            ).scalar_one() == 0
        assert (
            await f.sql(
                "SELECT state FROM publication_f6.caption_attempt ORDER BY rank"
            )
        ).scalars().all() == states
        if case in {
            "lost_rank_ack",
            "rank0_tx_rollback",
            "rank0_stale_owner",
            "rank0_expiry_closure",
            "legacy_expiry_unchanged",
        }:
            generation = (
                await f.sql(
                    "SELECT status FROM publication_f6.generation_item WHERE ordinal=0"
                )
            ).scalar_one()
            assert generation == (
                "planned"
                if case in {"rank0_tx_rollback", "rank0_stale_owner"}
                else "reserved"
            )
        if case in {"rank0_expiry_closure", "legacy_expiry_unchanged"}:
            from sqlalchemy import text

            from app.publication_queue.prep_worker import close_expired_atomic_caption

            assert not (
                await f.sql(
                    "SELECT publication_f6.close_expired_atomic_caption('one',:due,owner) FROM publication_f6.appointment",
                    due=due,
                )
            ).scalar_one()
            await f.sql("SELECT pg_sleep(1.05)")
            await f.sql(
                "UPDATE publication_f6.appointment SET lease_until=clock_timestamp()-interval '1 second'"
            )
            async with f.observer.begin() as conn:
                owner = (
                    await conn.execute(
                        text("SELECT owner FROM publication_f6.appointment FOR UPDATE")
                    )
                ).scalar_one()
                closed = await close_expired_atomic_caption(
                    conn, target="one", due=due, owner=owner
                )
                assert closed is (case == "rank0_expiry_closure")
                assert not await close_expired_atomic_caption(
                    conn, target="one", due=due, owner=owner
                )
            proof = (
                await f.sql(
                    "SELECT state,reason,handler_entered FROM publication_f6.caption_attempt"
                )
            ).one()
            assert tuple(proof) == (
                ("unknown", "atomic_rank0_expired_unknown", None)
                if closed
                else ("reserved", None, None)
            )
        if case in {"zero_counter", "wrong_model_price", "pers_and_uncapped"}:
            reason = (
                await f.sql(
                    "SELECT reason FROM publication_f6.caption_attempt WHERE rank=2"
                )
            ).scalar_one()
            assert reason == (
                "caption_free_quota_empty"
                if case == "zero_counter"
                else "caption_metadata_unverified"
            )
        if status == "ready":
            assert (
                await f.sql("SELECT caption FROM publication_f6.appointment")
            ).scalar_one()
        if "giga_auth" not in prefix:
            assert "giga" not in opens
        if case not in ("wrong_key_scope",) and "or_key" not in prefix:
            assert "or" not in opens
        assert await worker.prep_once() == "idle"
        assert calls == prefix + (["image"] * 4 if status == "ready" else [])
        streams = capsys.readouterr()
        assert all(
            secret not in caplog.text + streams.out + streams.err
            for secret in (TOKEN, GIGA_KEY, OR_KEY)
        )

    asyncio.run(scenario(cluster, check))


def test_standalone_preflight_never_opens_caption_role(monkeypatch):
    from contextlib import ExitStack

    from f6_tests.test_queue_supervisor import plans
    from tools import catruler_queue_supervisor as supervisor

    now = datetime.now(UTC)
    spec = plans(now)[0].control
    calls = []
    record = {
        "queue_db": {"marker": "synthetic-marker", "password_fd": "queue-password"},
        "app_db": {"password_fd": "app-password"},
        "photo": {"path": "/not-opened"},
        "provider": "provider",
        "reader": {"token_fd": "reader"},
        "community_key_fd": "community-key",
        "billing_evidence": {
            "mode": "free_inferred_no_subscription",
            "account": spec.generation_account,
            "plan_change_controlled": True,
        },
        "caption_fallback": {
            "gigachat": {"no": "credential material must not be accessed"},
            "openrouter": None,
        },
    }

    def config(path, *args):
        return {
            "local.json": {"queue_marker": "synthetic-marker", "restore_generation": 1},
            "bundle.json": {},
        }[path.name]

    def role(ref, stack):
        calls.append(ref)
        assert ref == "queue-password"
        return 42

    monkeypatch.setattr(supervisor, "read_json", config)
    monkeypatch.setattr(supervisor, "check_local", lambda *args: None)
    monkeypatch.setattr(supervisor, "_role", role)
    with ExitStack() as stack:
        payload, fds = supervisor._provision(
            spec, stack, now, preflight=True, role_record=record
        )
    assert payload["caption_fallback"] == {"gigachat": None, "openrouter": None}
    assert fds == {42}
    assert calls == ["queue-password"]


@pytest.mark.parametrize(
    "role_lifetime,expected",
    [(30, "caption_proof_failed"), (11, "caption_role_expired")],
)
def test_expired_local_metadata_lease_is_not_mislabeled_as_role_expiry(
    monkeypatch, role_lifetime, expected
):
    from app.publication_queue import caption_fallback as mod

    start = datetime(2030, 1, 1, tzinfo=UTC)
    seen = iter((start, start, start + timedelta(seconds=11)))
    calls = []

    async def fixed_gate():
        calls.append("gate")

    async def observe_once(factory, key, role):
        calls.append("metadata")
        assert key == "fixture-only"
        assert role.expires_at == start + timedelta(seconds=role_lifetime)

    monkeypatch.setattr(mod, "_open_metadata", observe_once)
    role = mod.CaptionRole(
        "fixture-account",
        digest(b"fixture-only"),
        lambda: "fixture-only",
        start,
        start + timedelta(seconds=role_lifetime),
        True,
        True,
        True,
        "openrouter_zero_cap",
        "fixture-provider",
        True,
        True,
        "fixture-label",
    )
    chain = mod.CaptionFallback(
        ACCOUNT,
        None,
        role,
        lambda: pytest.fail("live transport"),
        fixed_gate,
        clock=lambda: next(seen),
    )
    result = asyncio.run(chain.admission(2))
    assert result.authorization is None and result.reason.value == expected
    assert calls == ["gate", "metadata"]
