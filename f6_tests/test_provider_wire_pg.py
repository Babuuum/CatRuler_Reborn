"""T30/T32 actual isolated queue transaction ACK correlation, fake provider leaf."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest

from app.publication_queue import caption_fallback as cf
from app.publication_queue.domain import digest
from app.publication_queue.generation_adapter import DailyGeneration
from app.publication_queue.provider_wire_trace import WireScope
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN, runtime_response
from f6_tests.test_generation_pg import setup
from f6_tests.test_provider_wire_integration import SECRET, TEXT, Leaf, Sink, encoded
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401


@pytest.mark.parametrize(
    "mode", ["stock", "fallback", "lost_store_ack", "quota429", "duplicate"]
)
def test_t30_t32_actual_queue_provider_terminal_after_ack(cluster, mode):  # noqa: F811
    async def check(f):
        events, calls, commits, emitted = [], [], [], []
        now = datetime.now(UTC)
        due = now + timedelta(minutes=5)
        queue, worker = await setup(
            f, lambda *_: pytest.fail("original leaf must not run")
        )
        await f.sql("DELETE FROM publication_f6.appointment")
        await f.sql(
            """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
               VALUES ('one',:due,:prep,:end)""",
            due=due,
            prep=now - timedelta(seconds=1),
            end=due + timedelta(minutes=1),
        )
        base = WireScope(uuid4(), due, f.e.epoch, "a" * 64, uuid4())
        sink = Sink(events)
        sink.allowed = True
        image_count = 0

        def answer(request):
            nonlocal image_count
            url = str(request.url)
            if url.endswith("/@cf/zai-org/glm-4.7-flash"):
                if mode == "fallback":
                    raise httpx.ReadTimeout(TOKEN)
                if mode == "quota429":
                    return 429, encoded({"success": False, "errors": [{"code": 3036}]})
                n = 0
            elif "flux-2-klein-4b" in url:
                image_count += 1
                n = 1 if mode == "duplicate" and image_count == 2 else image_count
            elif url == cf.KEY_URL:
                return 200, encoded(
                    dict(
                        data=dict(
                            label="test-scope",
                            limit=0,
                            limit_remaining=0,
                            is_free_tier=True,
                            free_model_daily_requests=dict(
                                remaining=2, used=0, limit=2
                            ),
                        )
                    )
                )
            elif url == cf.MODEL_URL:
                return 200, encoded(
                    dict(
                        data=dict(
                            id=cf.OPEN_MODEL, pricing=dict(prompt="0", completion="0")
                        )
                    )
                )
            elif url == cf.CHAT_URL:
                return 200, encoded(
                    dict(
                        model=cf.OPEN_MODEL,
                        choices=[
                            dict(finish_reason="stop", message=dict(content=TEXT))
                        ],
                    )
                )
            else:
                pytest.fail("unapproved provider leaf")
            reply = runtime_response(n)
            return reply.status_code, reply.content

        def terminal(packet):
            assert sink(packet)
            rec = sink.records[-1]
            phase, ordinal, rank = (
                rec["phase"],
                rec["scope"]["ordinal"],
                rec["scope"]["rank"],
            )
            assert rec["scope"]["occurrence"] == base.occurrence.hex
            assert rec["scope"]["invocation"] == base.invocation.hex
            if phase in ("or_key", "or_model"):
                assert commits[-1] == ("begin", rank, "ack")
            elif ordinal == 0:
                assert commits[-1] == ("caption", rank, "ack")
            elif mode == "duplicate" and ordinal == 2:
                assert commits[-1] == ("duplicate", ordinal, "recorded")
                assert rec["http_status"] == 200 and rec["wire_evidence"] == "complete"
                assert (
                    rec["parser"] == "accepted"
                )  # physically valid image, not a valid new frame
                assert (
                    rec["authority"]
                    == rec["terminal"]
                    == rec["business_decision"]
                    == "unknown"
                )
            elif mode == "lost_store_ack" and ordinal == 1:
                assert commits[-1] == ("store", ordinal, "lost_ack")
                assert rec["authority"] == rec["terminal"] == "unknown"
            else:
                assert commits[-1] == ("store", ordinal, "ack")
            emitted.append(phase)
            return True

        old = worker.generator
        worker.generator = DailyGeneration(
            old._settings,
            old.policy,
            transport_factory=lambda: Leaf(answer, events, calls),
            trace_scope=base,
            trace_sink=terminal,
        )
        worker.caption_version = 2

        def role(name, scope):
            return cf.CaptionRole(
                name,
                digest(SECRET.encode()),
                lambda: SECRET,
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

        async def gate():
            pass

        worker.caption = cf.CaptionFallback(
            ACCOUNT,
            role("giga", "GIGACHAT_API_PERS"),
            role("or", "openrouter_zero_cap"),
            lambda: Leaf(answer, events, calls),
            gate,
            trace_scope=base,
            trace_sink=terminal,
        )
        begin, end, store = (
            queue.begin_caption,
            queue.end_caption,
            queue.store_generation,
        )

        async def begin_ack(*args, **kwargs):
            result = await begin(*args, **kwargs)
            rank = kwargs["choice"].rank
            assert (
                await f.sql(
                    "SELECT state FROM publication_f6.caption_attempt WHERE rank=:r",
                    r=rank,
                )
            ).scalar_one() in ("reserved", "skipped")
            commits.append(("begin", rank, "ack"))
            return result

        async def end_ack(*args, **kwargs):
            result = await end(*args, **kwargs)
            rank = kwargs["choice"].rank
            assert (
                await f.sql(
                    "SELECT state FROM publication_f6.caption_attempt WHERE rank=:r",
                    r=rank,
                )
            ).scalar_one() == kwargs["result"]
            commits.append(("caption", rank, "ack"))
            return result

        async def store_ack(*args):
            result = await store(*args)
            ordinal = args[-2]
            assert (
                await f.sql(
                    "SELECT status FROM publication_f6.generation_item WHERE ordinal=:n",
                    n=ordinal,
                )
            ).scalar_one() == "ready"
            if mode == "lost_store_ack" and ordinal == 1:
                commits.append(("store", ordinal, "lost_ack"))
                raise TimeoutError("synthetic postcommit ACK loss")
            commits.append(("store", ordinal, "ack"))
            return result

        real_failure = queue.record_generation_failure

        async def record_failure(claim, ordinal, observation):
            await real_failure(claim, ordinal, observation)
            if mode == "duplicate":
                assert ordinal == 2
                result = (
                    await f.sql(
                        """SELECT stage,reason,handler_entered,http_status,claim_owner
                    FROM publication_f6.generation_diagnostic WHERE ordinal=2"""
                    )
                ).one()
                assert tuple(result) == (
                    "response",
                    "image_duplicate_pixels",
                    True,
                    200,
                    claim.owner,
                )
                commits.append(("duplicate", ordinal, "recorded"))

        queue.record_generation_failure = record_failure
        queue.begin_caption, queue.end_caption, queue.store_generation = (
            begin_ack,
            end_ack,
            store_ack,
        )
        state = await worker.prep_once()
        rows = (
            await f.sql(
                "SELECT ordinal,status FROM publication_f6.generation_item ORDER BY ordinal"
            )
        ).all()
        if mode == "quota429":
            assert state == "free_cap_exhausted" and len(calls) == 1
            assert rows == [
                (0, "free_cap_exhausted"),
                *[(i, "planned") for i in range(1, 5)],
            ]
            expected = ["cf_caption"]
            row = (
                await f.sql(
                    "SELECT rank,state,stage,reason,handler_entered,http_status FROM publication_f6.caption_attempt"
                )
            ).one()
            assert tuple(row) == (
                0,
                "pool_exhausted",
                "response",
                "free_cap_exhausted",
                True,
                429,
            )
            rec = sink.records[0]
            assert (
                rec["http_status"],
                rec["wire_evidence"],
                rec["parser"],
                rec["authority"],
                rec["terminal"],
                rec["business_decision"],
            ) == (429, "complete", "denied", "denied", "denied", "denied")
            assert (rec["scope"]["ordinal"], rec["scope"]["rank"]) == (0, 0)
        elif mode == "duplicate":
            assert state == "prep_unresolved" and len(calls) == 3
            assert rows == [
                (0, "ready"),
                (1, "ready"),
                (2, "reserved"),
                (3, "planned"),
                (4, "planned"),
            ]
            expected = ["cf_caption", "cf_image", "cf_image"]
            assert sink.records[-1]["wire_evidence"] == "complete"
            assert (
                await f.sql("SELECT state FROM publication_f6.appointment")
            ).scalar_one() != "ready"
        elif mode == "lost_store_ack":
            assert state == "prep_unresolved" and len(calls) == 2
            assert rows == [
                (0, "ready"),
                (1, "ready"),
                (2, "planned"),
                (3, "planned"),
                (4, "planned"),
            ]
            expected = ["cf_caption", "cf_image"]
            assert sink.records[-1]["wire_evidence"] == "complete"
        else:
            assert state == "ready" and rows == [(i, "ready") for i in range(5)]
            expected = (
                ["cf_caption"]
                + (
                    ["or_key", "or_model", "or_completion"]
                    if mode == "fallback"
                    else []
                )
                + ["cf_image"] * 4
            )
            assert len(calls) == len(expected)
        assert emitted == expected and [r["phase"] for r in sink.records] == expected
        assert len({r["nonce"] for r in sink.records}) == len(expected)
        assert len({r["scope"]["claim_owner"] for r in sink.records}) == 1
        assert all(
            r["wire_evidence"] == "complete"
            for r in sink.records
            if r["phase"] != "cf_caption" or mode != "fallback"
        )
        prior = len(calls)
        assert await worker.prep_once() == "idle"
        assert len(calls) == prior and len(sink.records) == len(expected)

    asyncio.run(scenario(cluster, check))
