"""Actual Runtime, real PG queue and genuinely streamed fake providers."""

import asyncio
import base64
import socket
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image
from sqlalchemy import text

from f6_tests.test_caption_body_v3 import PAYLOAD, SENTINEL
from f6_tests.test_expiry_caption_composite import seed_slot
from f6_tests.test_generation_adapter import TOKEN, provider_image
from f6_tests.test_queue_supervisor import plans
from f6_tests.test_runtime_queue import PHOTO, READER, WALL, provision
from f6_tests.test_shared_response_body import streamed
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401


def image_json(data):
    return {"success": True, "result": {"image": base64.b64encode(data).decode()}}


@pytest.mark.parametrize(
    "case",
    [
        "gzip",
        "deflate",
        "identity",
        "bad_body",
        "bad_envelope",
        "bad_base64",
        "bad_signature",
        "bad_bounds",
        "duplicate",
        "read",
        "close",
        "timeout",
        "quota",
        "binding",
    ],
)
def test_shared_image_runtime_no_replay(
    cluster, case, capsys, caplog, monkeypatch  # noqa: F811
):  # noqa: F811
    original_dns = socket.getaddrinfo

    def fixture_dns(host, *args, **kwargs):
        assert host == "127.0.0.1"
        return original_dns(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", fixture_dns)

    async def check(f):
        wire = []
        bodies = []
        encoding = case if case in ("gzip", "deflate", "identity") else "gzip"

        def physical(req):
            wire.append(req)
            assert req.url.host == "api.cloudflare.com"
            assert req.headers["Accept-Encoding"] == "identity"
            ordinal = len(wire) - 1
            if ordinal == 0:
                reply, raw = streamed(PAYLOAD, "gzip")
            else:
                assert req.headers["Content-Type"].startswith("multipart/form-data;")
                assert b'name="seed"' in req.content
                data = provider_image(ordinal)
                if case == "duplicate" and ordinal == 2:
                    data = provider_image(1)
                if case == "bad_bounds":
                    output = BytesIO()
                    with Image.new("RGB", (2049, 8)) as wide:
                        wide.save(output, format="PNG")
                    data = output.getvalue()
                payload = image_json(data)
                if case == "bad_body":
                    reply, raw = streamed(payload, encoding)
                    raw.value = raw.value[:-2] + SENTINEL.encode()
                elif case == "bad_envelope":
                    reply, raw = streamed(
                        {"success": False, "error": SENTINEL}, encoding
                    )
                elif case == "bad_base64":
                    reply, raw = streamed(
                        {"success": True, "result": {"image": SENTINEL + "!"}}, encoding
                    )
                elif case == "bad_signature":
                    reply, raw = streamed(image_json(SENTINEL.encode()), encoding)
                elif case == "quota":
                    reply, raw = streamed(
                        {"success": False, "errors": [{"code": 3036}]},
                        encoding,
                        status=429,
                    )
                else:
                    reply, raw = streamed(
                        payload,
                        encoding,
                        fault=case if case in ("read", "close", "timeout") else None,
                    )
            bodies.append(raw)
            return reply

        if case == "binding":
            from app.core.services.generation.post_generator import PostGenerator

            generate_image = PostGenerator.generate_image

            async def wrong_binding(self, *args, **kwargs):
                content, _ = await generate_image(self, *args, **kwargs)
                return content, "unbound-fixture"

            monkeypatch.setattr(PostGenerator, "generate_image", wrong_binding)

        runtime = await provision(f, physical, seconds=110)
        provider = runtime.roles.provider.side_effect

        async def ranked():
            return replace(await provider(), caption_roles=(None, None))

        runtime.roles.provider.side_effect = ranked
        assert await runtime.preflight() == "preflight_ok"
        assert not wire
        answer = await runtime.once()
        states = (
            await f.sql(
                "SELECT ordinal,status FROM publication_f6.generation_item ORDER BY ordinal"
            )
        ).all()
        caption = (
            await f.sql(
                "SELECT state,http_status FROM publication_f6.caption_attempt WHERE rank=0"
            )
        ).one()
        assert tuple(caption) == ("winner", 200)
        diagnostics = (
            await f.sql(
                """
           SELECT ordinal,stage,reason,handler_entered,http_status
           FROM publication_f6.generation_diagnostic ORDER BY ordinal
        """
            )
        ).all()
        success = case in ("gzip", "deflate", "identity")
        if success:
            assert answer == "ready" and len(wire) == 5
            assert list(map(tuple, states)) == [(n, "ready") for n in range(5)]
            assert not diagnostics
            stored = (
                (
                    await f.sql(
                        "SELECT payload FROM publication_f6.generation_item WHERE ordinal>0 ORDER BY ordinal"
                    )
                )
                .scalars()
                .all()
            )
            assert stored == [provider_image(n) for n in range(1, 5)]
        else:
            assert answer == (
                "free_cap_exhausted" if case == "quota" else "prep_unresolved"
            )
            ordinal = 2 if case == "duplicate" else 1
            assert len(wire) == ordinal + 1
            assert list(map(tuple, states)) == [
                (
                    n,
                    (
                        "ready"
                        if n < ordinal
                        else (
                            ("free_cap_exhausted" if case == "quota" else "reserved")
                            if n == ordinal
                            else "planned"
                        )
                    ),
                )
                for n in range(5)
            ]
            reasons = {
                "bad_body": "body_decode",
                "bad_envelope": "provider_envelope_invalid",
                "bad_base64": "image_base64_invalid",
                "bad_signature": "image_signature_or_mime_invalid",
                "bad_bounds": "image_decode_or_bounds",
                "binding": "generation_result_binding",
                "duplicate": "image_duplicate_pixels",
                "read": "body_read",
                "close": "body_close",
                "timeout": "read_timeout",
                "quota": "free_cap_exhausted",
            }
            assert list(map(tuple, diagnostics)) == [
                (
                    ordinal,
                    "transport" if case in ("read", "close", "timeout") else "response",
                    reasons[case],
                    True,
                    429 if case == "quota" else 200,
                )
            ]
            prior = len(wire)
            # Same exact runtime invocation, and again past the sealed local
            # window. The real PG ledger is not reset for either check.
            await runtime.once()
            runtime.clock = lambda: runtime.spec.deadline + timedelta(seconds=1)
            assert await runtime.once() == "closed"
            assert len(wire) == prior
            assert (
                await f.sql(
                    "SELECT ordinal,status FROM publication_f6.generation_item ORDER BY ordinal"
                )
            ).all() == states
        assert all(raw.closes == 1 for raw in bodies)
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
        ).scalar_one() == 0
        captured = capsys.readouterr()
        evidence = str(diagnostics) + captured.out + captured.err + caplog.text
        assert not any(
            secret in evidence for secret in (TOKEN, SENTINEL, PHOTO, WALL, READER)
        )

    asyncio.run(scenario(cluster, check))


def test_shared_diagnostic_migration_actual_populated_prior_schema(
    cluster,  # noqa: F811
):  # noqa: F811
    async def check(f):
        schema = Path("app/publication_queue/schema.sql").read_text()
        migration = Path(
            "deploy/catruler-queue/provider-response-diagnostics.sql"
        ).read_text()
        start, end = (
            "-- BEGIN SHARED RESPONSE DIAGNOSTICS",
            "-- END SHARED RESPONSE DIAGNOSTICS",
        )
        assert (
            schema.split(start)[1].split(end)[0]
            == migration.split(start)[1].split(end)[0]
        )
        async with f.engine.begin() as conn:
            await conn.execute(text("DROP SCHEMA publication_f6 CASCADE"))
            raw = (await conn.get_raw_connection()).driver_connection
            await raw.execute(schema.split(start)[0])
        await f.seed()
        old = plans(datetime.now(UTC) - timedelta(days=1))[0].control
        owner = await seed_slot(f, old)
        await f.sql(
            """
           INSERT INTO publication_f6.generation_diagnostic
              (target,due,ordinal,claim_owner,observed_at,stage,reason,handler_entered,http_status)
           VALUES ('one',:due,0,:owner,clock_timestamp(),'response','response_invalid_or_unconfirmed',true,200)
        """,
            due=old.due,
            owner=owner,
        )
        query = "SELECT to_jsonb(g)::text FROM publication_f6.generation_diagnostic g"
        before = (await f.sql(query)).scalars().all()
        async with f.engine.connect() as conn:
            raw = (await conn.get_raw_connection()).driver_connection
            await raw.execute(migration)
        assert (await f.sql(query)).scalars().all() == before
        definition = (
            await f.sql(
                """
           SELECT pg_get_constraintdef(oid) FROM pg_constraint
           WHERE conrelid='publication_f6.generation_diagnostic'::regclass
             AND conname='generation_diagnostic_reason_check'
        """
            )
        ).scalar_one()
        assert (
            "image_duplicate_pixels" in definition
            and "response_invalid_or_unconfirmed" in definition
        )
        assert not f.calls

    asyncio.run(scenario(cluster, check))
