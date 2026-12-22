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
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401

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
    cluster, case, caplog, capsys, monkeypatch  # noqa: F811
):  # noqa: F811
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
                if case in ("first_wins", "old_migration"):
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
                await conn.execute(text("DROP TABLE publication_f6.caption_attempt"))
                await conn.execute(
                    text("DROP FUNCTION publication_f6.seal_caption_attempt()")
                )
            async with f.engine.connect() as conn:
                raw = await conn.get_raw_connection()
                await raw.driver_connection.execute(
                    Path("deploy/catruler-queue/caption-fallback.sql").read_text()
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
        if case == "lost_rank_ack":
            begin = q.begin_caption

            async def lost(*args, **kwargs):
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
        assert await worker.prep_once() == status
        assert calls == prefix + (["image"] * 4 if status == "ready" else [])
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
