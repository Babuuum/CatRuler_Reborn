"""S1 and S7: synthetic transport and clock, no provider or deployment access."""

import asyncio
import base64
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest
from PIL import Image

from app.publication_queue.generation_adapter import DailyGeneration, Recipe
from app.publication_queue.runtime import RuntimeSpec
from app.publication_queue.stock_ticket import MARKER, StockTicket
from app.publication_queue.stock_timing import cutoff, schedule_images
from app.publication_queue.stock_worker import StockOperation
from app.services.catruler_workers_free import DailyWorkersFreePolicy
from tools.catruler_queue_run import parse_spec

ACCOUNT = "a" * 32


def stock_spec(due, *, target="synthetic-stock", group=7):
    return RuntimeSpec(
        source="a" * 40,
        image="sha256:" + "b" * 64,
        host="synthetic",
        schema="publication_f6",
        database="vk_test",
        db_role="catruler_queue_worker",
        restore_floor=1,
        target=target,
        owner=UUID(int=1),
        channel=UUID(int=2),
        group=group,
        photo_account="9",
        generation_account=ACCOUNT,
        occurrence=uuid4(),
        due=due,
        deadline=due + timedelta(seconds=180),
        epoch=1,
        photo_source="fixture-photo",
        wall_source="fixture-wall",
        reader_source="fixture-read",
        entry_source="app.publication_queue.deployment_resolver:resolve_runtime",
        enabled=True,
        identity_policy_version=1,
        identity_source_tree="c" * 40,
        stock_version=MARKER,
    )


def frame(ordinal, *, compress_level=6):
    out = BytesIO()
    Image.new("RGB", (64, 64), (ordinal, 85, 172)).save(
        out, "PNG", compress_level=compress_level
    )
    return out.getvalue()


class FakeClock:
    def __init__(self):
        self.now = 0
        self.sleepers = []

    async def sleep(self, seconds):
        future = asyncio.get_running_loop().create_future()
        self.sleepers.append((self.now + seconds, future))
        await future

    async def run(self, run):
        task = asyncio.create_task(run)
        try:
            for _ in range(100):
                for _ in range(30):
                    await asyncio.sleep(0)
                if task.done():
                    return task.result()
                self.sleepers = [(at, f) for at, f in self.sleepers if not f.done()]
                assert self.sleepers, "scheduler stalled without a timer or result"
                self.now = min(at for at, _ in self.sleepers)
                for at, future in self.sleepers:
                    if at == self.now:
                        future.set_result(None)
            raise AssertionError("scheduler did not terminate")
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("delay", [0, 15])
def test_s1_stagger_from_actual_transport_entry(delay):
    async def scenario():
        clock = FakeClock()
        log = []
        active = set()

        async def dispatch(ordinal, number, started, stop):
            assert ordinal not in active
            active.add(ordinal)
            assert len(active) <= 4
            if (ordinal, number) == (2, 1):
                await clock.sleep(delay)
            log.append((ordinal, number, clock.now))
            started()
            await clock.sleep(299)
            await clock.sleep(1)  # Durable terminal ACK after the complete reply.
            active.remove(ordinal)
            return "definitive" if number < 3 else "winner"

        assert await clock.run(
            schedule_images(dispatch, clock=lambda: clock.now, sleep=clock.sleep)
        )
        assert [x[:2] for x in log[:4]] == [(1, 1), (2, 1), (3, 1), (4, 1)]
        assert [x[2] for x in log[:4]] == [0, 60 + delay, 120 + delay, 180 + delay]
        if delay == 0:
            assert [x[2] for x in log] == [
                0,
                60,
                120,
                180,
                300,
                360,
                420,
                480,
                600,
                660,
                720,
                780,
            ]
        assert all(b[2] - a[2] >= 60 for a, b in zip(log, log[1:]))
        assert not active

    asyncio.run(scenario())


@pytest.mark.parametrize("elapsed", [31, 299, 300, 301])
@pytest.mark.parametrize("boundary", ["stream", "decode"])
def test_s1_actual_inner_postgenerator_stream_deadline(elapsed, boundary, monkeypatch):
    async def scenario():
        from app.publication_queue import generation_adapter

        loop = asyncio.get_running_loop()
        original_time = loop.time
        base = original_time()
        shift = 0
        wall = datetime(2030, 2, 1, tzinfo=UTC)
        log = []
        encoded = base64.b64encode(frame(1)).decode()

        class Stream(httpx.AsyncByteStream):
            async def __aiter__(self):
                nonlocal shift
                yield b'{"success":true,"result":'
                if boundary == "stream":
                    shift = elapsed
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                yield ('{"image":"' + encoded + '"}}').encode()

        class Transport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                log.append((request.method, loop.time()))
                timeout = request.extensions["timeout"]
                assert timeout["read"] == 300
                assert timeout["connect"] == 5
                return httpx.Response(
                    200, headers={"content-type": "application/json"}, stream=Stream()
                )

        async def read_billing(account):
            return SimpleNamespace(
                provider="cloudflare",
                account_id=account,
                dashboard_status="free",
                machine_status="free",
                dashboard_observed_at=wall,
            )

        async def fence(_request_hash):
            return SimpleNamespace(
                deadline=wall + timedelta(seconds=400)
            ), SimpleNamespace(until=wall + timedelta(seconds=5))

        operation = StockOperation(
            fence,
            cutoff=base + 400,
            seconds=300,
            clock=lambda: wall,
            started=lambda: None,
            stopped=lambda: False,
        )
        policy = DailyWorkersFreePolicy(ACCOUNT, read_billing, clock=lambda: wall)
        generator = DailyGeneration(
            SimpleNamespace(
                CLOUDFLARE_ACCOUNT_ID=ACCOUNT,
                CLOUDFLARE_API_TOKEN="synthetic-token",
                OPEN_ROUTER_API_KEY="",
                HUGGING_FACE_API_KEY="",
                POLLEN_API_KEY="",
            ),
            policy,
            transport_factory=Transport,
        )
        recipe = Recipe.from_due(ACCOUNT, wall, caption_version=2)

        async def admit():
            return True

        if boundary == "decode":
            decode = generation_adapter.item_bytes

            def finish_decode(*args, **kwargs):
                nonlocal shift
                data = decode(*args, **kwargs)
                shift = elapsed
                return data

            monkeypatch.setattr(generation_adapter, "item_bytes", finish_decode)

        loop.time = lambda: base + shift
        try:
            if elapsed < 300:
                async with operation.timer:
                    result = await generator.generate(
                        recipe, 1, admit, operation=operation
                    )
                assert result == frame(1)
                assert generator.observation.body_complete
            else:
                with pytest.raises(TimeoutError):
                    async with operation.timer:
                        await generator.generate(recipe, 1, admit, operation=operation)
        finally:
            loop.time = original_time
        assert log == [("POST", base)]

    asyncio.run(scenario())


def test_s7_plan_ticket_and_absolute_shutdown_offsets():
    due = datetime(2030, 2, 1, 12, tzinfo=UTC)
    spec = stock_spec(due)
    legacy = replace(spec, stock_version=None)

    def protected(value):
        return {
            key: str(field) if isinstance(field, UUID | datetime) else field
            for key, field in value.protected_fields().items()
        }

    assert spec.valid() and parse_spec(protected(spec)) == spec
    assert parse_spec(protected(legacy)) == legacy
    assert "stock_version" not in legacy.protected_fields()
    assert spec.plan_hash() != legacy.plan_hash()
    assert (due - spec.prepare_at).total_seconds() == 1320
    assert (due - legacy.prepare_at).total_seconds() == 600
    assert [
        int((due - cutoff(spec, phase)).total_seconds())
        for phase in ("worker", "runtime", "child", "supervisor", "lease")
    ] == [60, 45, 30, 20, 10]
    assert 30 + 58 + 1080 + 92 + 60 == 1320
    ticket = StockTicket(
        spec.plan_hash(),
        spec.occurrence,
        spec.prepare_at.date(),
        uuid4(),
        cutoff(spec, "lease"),
    )
    assert StockTicket.decode(ticket.encode()).matches(spec)
    assert not ticket.matches(legacy)


@pytest.mark.parametrize(
    "fate,expected", [("unknown", 1), ("definitive", 3), ("hold", 1)]
)
def test_s3_unknown_or_ambiguous_never_reenters_same_ordinal(fate, expected):
    async def scenario():
        clock = FakeClock()
        log = []

        async def dispatch(ordinal, number, started, stop):
            log.append((ordinal, number))
            started()
            return fate if ordinal == 1 else "winner"

        assert not await clock.run(
            schedule_images(dispatch, clock=lambda: clock.now, sleep=clock.sleep)
        )
        assert [number for ordinal, number in log if ordinal == 1] == list(
            range(1, expected + 1)
        )
        if fate == "hold":
            assert log == [(1, 1)]
        else:
            assert log[:4] == [(1, 1), (2, 1), (3, 1), (4, 1)]

    asyncio.run(scenario())


@pytest.mark.parametrize("case", ["exact", "swapped", "repeated", "missing", "foreign"])
def test_s6_exact_id_reader_observes_only_the_original_order(case):
    from app.publication_queue import vk_identity
    from app.publication_queue.domain import Material
    from app.publication_queue.runtime_vk import WallRead
    from app.publication_queue.vk_contract import Attempt, KnownPost, PhotoRef

    async def scenario():
        group, post = 78, 304
        now = datetime.now(UTC)
        fixture_ids = ((-78, 19), (45, 32), (-47, 82), (-78, 90))
        expected = tuple(PhotoRef(*pair) for pair in fixture_ids)
        actual = {
            "exact": fixture_ids,
            "swapped": (fixture_ids[1], fixture_ids[0], *fixture_ids[2:]),
            "repeated": (fixture_ids[0], fixture_ids[0], *fixture_ids[2:]),
            "missing": fixture_ids[:3],
            "foreign": ((-78, 20), *fixture_ids[1:]),
        }[case]
        material = Material(
            tuple(frame(i) for i in range(1, 5)), "Кот выбирает маршрут."
        )
        known = KnownPost(Attempt(uuid4(), group, material), post, expected)
        payload = {
            "response": [
                dict(
                    owner_id=-group,
                    id=post,
                    date=int(now.timestamp()),
                    text=material.caption,
                    attachments=[
                        {"type": "photo", "photo": {"owner_id": owner, "id": photo}}
                        for owner, photo in actual
                    ],
                )
            ]
        }
        log = []

        raw = json.dumps(payload).encode()

        class ReaderStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield raw

        class ReaderTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                log.append((request.method, request.url.path))
                vk_identity.enter_inner(self, request)
                return httpx.Response(
                    200,
                    headers={"content-length": str(len(raw))},
                    stream=ReaderStream(),
                )

        reader = WallRead(
            group,
            "synthetic-reader",
            ReaderTransport,
            lambda: int(now.timestamp()),
            current=lambda: True,
        )
        auth = vk_identity.ReadAuthority()
        ticket = auth.issue(
            (object(), known),
            uuid4(),
            now,
            now,
            now,
            now,
            now + timedelta(seconds=30),
            asyncio.get_running_loop().time() + 30,
        )
        receipt = await reader.read_identity(ticket)
        assert receipt is not None
        assert (receipt.refs == expected) == (case == "exact")
        assert log == [("POST", "/method/wall.getById")]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "cut", ["fence_ack", "cancel_after_fence", "expired_before_entry"]
)
def test_s3_stock_operation_never_reports_an_unstarted_wire(cut):
    async def scenario():
        loop = asyncio.get_running_loop()
        wall = datetime.now(UTC)
        called = []

        async def fence(_request_hash):
            if cut == "fence_ack":
                raise OSError("synthetic missing fence ACK")
            if cut == "cancel_after_fence":
                raise asyncio.CancelledError
            return (
                SimpleNamespace(deadline=wall + timedelta(seconds=400)),
                SimpleNamespace(until=wall - timedelta(microseconds=1)),
            )

        operation = StockOperation(
            fence,
            cutoff=loop.time() + 400,
            seconds=300,
            clock=lambda: wall,
            started=lambda: called.append("transport"),
            stopped=lambda: False,
        )
        request = httpx.Request(
            "POST", "https://example.invalid/synthetic", content=b"fixture"
        )
        from app.publication_queue.prep_worker import PrepBlockedError

        expected = {
            "fence_ack": OSError,
            "cancel_after_fence": asyncio.CancelledError,
            "expired_before_entry": PrepBlockedError,
        }
        with pytest.raises(expected[cut]):
            async with operation.timer:
                await operation.fence(request)
                operation.enter(request)
        assert not called and operation.entered_at is None

    asyncio.run(scenario())


def test_s7_marked_prepare_keeps_shared_photo_dormant(monkeypatch):
    import json
    import socket

    from app.publication_queue import deployment_resolver as resolver
    from app.publication_queue.runtime import RuntimeDeniedError
    from app.publication_queue.stock_authority import StockAuthorityClient

    async def scenario():
        now = datetime.now(UTC)
        spec = stock_spec(now + timedelta(minutes=22), group=209710041)
        db = dict(
            host="/tmp/synthetic-socket",
            port=5432,
            database=spec.database,
            role=spec.db_role,
            password_fd=None,
            marker="synthetic-stock-fixture",
        )
        provision = dict(
            plan_hash=spec.plan_hash(),
            source=spec.source,
            image=spec.image,
            host=spec.host,
            restore_generation=1,
            old_publisher_disabled=True,
            exclusive_authority=True,
            verified_at=now.isoformat(),
            valid_until=(now + timedelta(minutes=2)).isoformat(),
            identity_source_tree=spec.identity_source_tree,
            queue_db=db,
            app_db=db,
            photo=dict(
                path="/tmp/synthetic-private", uid=1, dev=1, ino=1, initial=True
            ),
            provider=dict(
                account=spec.generation_account,
                token_fd=7,
                direct_workers_ai=True,
                hard_free_cap=10_000,
                plan_change_controlled=True,
                allow_unknown_headroom=False,
                known_exhausted=False,
                verified_at=now.isoformat(),
                valid_until=(now + timedelta(minutes=2)).isoformat(),
                billing_mode=resolver.MODE,
                billing_fd=None,
            ),
            community_key_fd=8,
            reader=dict(
                group=spec.group,
                anchor=193,
                source=spec.reader_source,
                token_fd=None,
                shared_photo=True,
            ),
        )

        def unexpected(*_):
            pytest.fail("dormant photo path was activated")

        monkeypatch.setattr(
            resolver, "read_protected_fd", lambda *_: json.dumps(provision).encode()
        )
        monkeypatch.setattr(resolver.socket, "gethostname", lambda: spec.host)
        monkeypatch.setattr(resolver, "_engine", lambda _: object())
        monkeypatch.setattr(resolver, "_photo_directory", unexpected)
        monkeypatch.setattr(resolver, "WallRead", unexpected)
        with pytest.raises(RuntimeDeniedError):
            await resolver.resolve_runtime(spec, 3)
        with pytest.raises(RuntimeDeniedError):
            await resolver.resolve_runtime(spec, 3, stock_authority=object())
        local_photo = provision["photo"]
        provision["photo"] = dict(broker_fd=9, ticket="a" * 32, initial=True)
        runtime = await resolver.resolve_runtime(spec, 3)
        assert runtime._shared_photo and runtime._bind_photo is not None
        provision["photo"] = local_photo
        child = SimpleNamespace(
            family=socket.AF_UNIX,
            getsockopt=lambda *_: socket.SOCK_SEQPACKET,
            getsockname=lambda: "",
            getpeername=lambda: "",
            setblocking=lambda _: None,
        )
        client = StockAuthorityClient(child, spec)
        runtime = await resolver.resolve_runtime(spec, 3, stock_authority=client)
        assert runtime._shared_photo and runtime._bind_photo is None
        assert runtime._stock_authority is client
        with pytest.raises(RuntimeDeniedError):
            await runtime.roles.photo()
        with pytest.raises(RuntimeDeniedError):
            await runtime.roles.reader()

    asyncio.run(scenario())
