"""T07–T10/T17: independent no-wire oracle through the actual gated reader."""

import asyncio
import hashlib
import json
import logging
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import pytest

from app.publication_queue import runtime, runtime_vk
from app.publication_queue.domain import Material
from app.publication_queue.vk_contract import Attempt, KnownPost, PhotoRef
from app.publication_queue.vk_identity import ReadAuthority, digest_refs
from app.publication_queue.vk_queue import Lease
from tools.catruler_queue_run import parse_spec

BASE = datetime(2026, 12, 26, 3, 0, 0, 300000, tzinfo=UTC)
RESERVE = BASE - timedelta(seconds=2, milliseconds=500)
ACK = BASE - timedelta(seconds=1, milliseconds=500)
EXPECTED = ((-7, 101), (8, 102), (-9, 103), (10, 104))


def known():
    attempt = Attempt(
        UUID(int=2),
        7,
        Material(
            tuple(b"\xff\xd8\xff" + bytes([i]) * 12 for i in range(1, 5)),
            "private caption",
        ),
    )
    lease = Lease(
        "target",
        BASE - timedelta(seconds=10),
        UUID(int=3),
        1,
        BASE + timedelta(seconds=30),
        attempt,
    )
    return (lease, KnownPost(attempt, 195, tuple(PhotoRef(*r) for r in EXPECTED)))


def wall(refs=EXPECTED, **changes):
    item = dict(
        owner_id=-7,
        id=195,
        date=int(ACK.timestamp()),
        text="private caption",
        attachments=[dict(type="photo", photo=dict(owner_id=a, id=b)) for a, b in refs],
    )
    item.update(changes)
    return dict(response=[item])


class Stream(httpx.AsyncByteStream):
    def __init__(self, body, *, read_error=False, close_error=False):
        self.body = body
        self.read_error = read_error
        self.close_error = close_error
        self.closed = False

    async def __aiter__(self):
        if self.read_error:
            raise httpx.ReadError("PRIVATE_CANARY")
        yield self.body

    async def aclose(self):
        if self.close_error:
            raise httpx.CloseError("PRIVATE_CANARY")
        self.closed = True


class Leaf(httpx.AsyncBaseTransport):
    def __init__(self, stream, status, close_error, framing=None):
        self.stream = stream
        self.status = status
        self.close_error = close_error
        self.calls = []
        self.closed = False
        self.framing = framing

    async def handle_async_request(self, request):
        self.calls.append((request.method, str(request.url)))
        return httpx.Response(
            self.status,
            stream=self.stream,
            headers=(
                self.framing
                if self.framing is not None
                else {"content-length": str(len(self.stream.body))}
            ),
        )

    async def aclose(self):
        if self.close_error:
            raise httpx.CloseError("PRIVATE_CANARY")
        self.closed = True


async def run_read(
    body,
    *,
    status=200,
    read_error=False,
    response_close_error=False,
    transport_close_error=False,
    role_loss=False,
    clock_drift=False,
    raw_leaf=False,
    framing=None,
):
    snapshot = known()
    authority = ReadAuthority()
    ticket = authority.issue(
        snapshot,
        UUID(int=4),
        RESERVE,
        ACK,
        ACK,
        ACK,
        BASE + timedelta(seconds=40),
        asyncio.get_running_loop().time() + 12.0,
    )
    stream = Stream(body, read_error=read_error, close_error=response_close_error)
    leaf = Leaf(stream, status, transport_close_error, framing)

    async def gate():
        return None

    def current():
        return not role_loss or not leaf.closed

    def transport():
        return leaf if raw_leaf else runtime._GatedTransport(gate, lambda: leaf)

    read = runtime_vk.WallRead(
        7,
        "PRIVATE_CANARY",
        transport,
        clock=lambda: int(BASE.timestamp()),
        current=current,
    )
    wall_clock = iter((BASE, BASE, BASE + timedelta(seconds=3 if clock_drift else 0.1)))
    mono_clock = iter((10.0, 10.1))
    receipt = await read.read_identity(
        ticket, wall_clock=lambda: next(wall_clock), mono_clock=lambda: next(mono_clock)
    )
    assert leaf.calls == [("POST", "https://api.vk.com/method/wall.getById")]
    return snapshot, authority, ticket, receipt, leaf


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pairs",
    [
        ((-7, 101), (8, 102), (-9, 103), (10, 104)),
        ((10, 104), (-9, 103), (8, 102), (-7, 101)),
        ((-70, 101), (80, 102), (-90, 103), (100, 104)),
        ((7, 501), (7, 502), (7, 503), (7, 504)),
        ((-7, 101), (7, 502), (7, 503), (7, 504)),
        ((-7, 101), (8, 102), (7, 503), (7, 504)),
        ((-7, 101), (8, 102), (-9, 103), (7, 504)),
    ],
)
async def test_t07_positive_known_post_content_distinct(pairs):
    snapshot, authority, ticket, receipt, leaf = await run_read(
        json.dumps(wall(pairs)).encode()
    )
    assert receipt.publication == "confirmed" and receipt.proof_bits == 15
    assert receipt.refs == tuple(PhotoRef(*r) for r in pairs)
    assert (receipt.refs == snapshot[1].refs) == (pairs == EXPECTED)
    assert leaf.closed and leaf.stream.closed
    with pytest.raises(ValueError):
        authority.consume(snapshot, ticket, replace(receipt))
    assert authority.consume(snapshot, ticket, receipt) is receipt
    with pytest.raises(ValueError):
        authority.consume(snapshot, ticket, receipt)


def envelope(refs=EXPECTED, **metadata):
    return {"response": {"items": wall(refs)["response"], **metadata}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "metadata",
    [
        {"feed_session_id": "synthetic-session"},
        {"reaction_sets": [{"id": 1}]},
        {"feed_session_id": "synthetic-session", "reaction_sets": []},
    ],
)
@pytest.mark.parametrize(
    "refs", [EXPECTED, EXPECTED[::-1], ((-7, 501), (-7, 502), (-7, 503), (-7, 504))]
)
async def test_vk_live_envelope_preserves_exact_observation(metadata, refs):
    snapshot, _, _, receipt, _ = await run_read(
        json.dumps(envelope(refs, **metadata)).encode()
    )
    assert receipt.publication == "confirmed" and receipt.proof_bits == 15
    assert receipt.refs == tuple(PhotoRef(*pair) for pair in refs)
    assert (receipt.refs == snapshot[1].refs) == (refs == EXPECTED)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        json.dumps(
            envelope(feed_session_id="synthetic", error={"error_code": 5})
        ).encode(),
        json.dumps(envelope(reaction_sets=[], unknown={"items": []})).encode(),
        json.dumps(envelope(feed_session_id="a" * (256 * 1024))).encode(),
        json.dumps(envelope(reaction_sets=[[]] * 100001)).encode(),
        json.dumps(envelope(reaction_sets={"nested": None}))
        .encode()
        .replace(b'"nested": null', b'"nested": null, "nested": null'),
        json.dumps(envelope(feed_session_id="a"))
        .encode()
        .replace(
            b'"feed_session_id": "a"', b'"feed_session_id": "a", "feed_session_id": "b"'
        ),
        json.dumps(envelope(reaction_sets=[]))
        .encode()
        .replace(
            b'"reaction_sets": []',
            b'"reaction_sets": ' + b"[" * 17 + b"null" + b"]" * 17,
        ),
    ],
)
async def test_vk_live_envelope_rejects_ambiguous_or_over_bound_metadata(body):
    _, _, _, receipt, _ = await run_read(body)
    assert receipt is not None and receipt.publication == "unverified"
    assert receipt.refs is None and receipt.provider_date is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        dict(owner_id=-8),
        dict(id=194),
        dict(text="wrong"),
        dict(date=int(RESERVE.timestamp()) - 1),
        dict(attachments=[]),
        dict(attachments=wall((EXPECTED[0],) * 4)["response"][0]["attachments"]),
    ],
)
async def test_vk_live_envelope_never_waives_identity_guard(change):
    payload = envelope(feed_session_id="synthetic", reaction_sets=[])
    payload["response"]["items"][0].update(change)
    _, _, _, receipt, _ = await run_read(json.dumps(payload).encode())
    assert receipt is not None and receipt.publication == "unverified"
    assert receipt.refs is None and receipt.provider_date is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        json.dumps(wall(owner_id=-8)).encode(),
        json.dumps(wall(id=194)).encode(),
        json.dumps(wall(text="wrong")).encode(),
        json.dumps(wall(is_deleted=1)).encode(),
        json.dumps(wall(is_deleted=False)).encode(),
        json.dumps(wall(is_archived=True)).encode(),
        json.dumps(wall(date=True)).encode(),
        json.dumps(wall(date=float(int(ACK.timestamp())))).encode(),
        json.dumps(wall(date=int(RESERVE.timestamp()) - 1)).encode(),
        json.dumps(wall(date=int(ACK.timestamp()) + 2)).encode(),
        json.dumps(wall(EXPECTED[:3])).encode(),
        json.dumps(wall(EXPECTED + ((7, 106),))).encode(),
        json.dumps(wall((EXPECTED[0],) * 4)).encode(),
        json.dumps(wall(((0, 101),) + EXPECTED[1:])).encode(),
        json.dumps(wall(((True, 101),) + EXPECTED[1:])).encode(),
        json.dumps(wall(((8, 2**63),) + EXPECTED[1:])).encode(),
        json.dumps(wall(attachments=[dict(type="video", photo={})] * 4)).encode(),
        b'{"response":[{"id":195,"id":195}]}',
        b'{"response":[{"x":NaN}]}',
        b'{"response":[{},{}]}',
        json.dumps(
            {"response": {"items": wall()["response"], "error": {"error_code": 5}}}
        ).encode(),
        json.dumps({"response": {"items": wall()["response"], "count": 2}}).encode(),
        json.dumps({"response": {"items": wall()["response"], "count": True}}).encode(),
        json.dumps(
            {"response": {"items": wall()["response"], "response": []}}
        ).encode(),
        json.dumps(wall(error={"error_code": 5})).encode(),
        b"{",
        pytest.param(b"x" * (1024 * 1024 + 1), id="oversize"),
    ],
)
async def test_t08_bad_wall_never_confirms(body):
    _, _, _, receipt, _ = await run_read(body)
    assert receipt is not None and receipt.publication == "unverified"
    assert receipt.refs is None and receipt.provider_date is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs",
    [
        dict(status=302),
        dict(status=500),
        dict(read_error=True),
        dict(response_close_error=True),
        dict(transport_close_error=True),
        dict(role_loss=True),
        dict(raw_leaf=True),
        dict(framing={}),
        dict(framing={"content-length": "10"}),
        dict(framing={"transfer-encoding": "gzip"}),
        dict(framing={"content-length": "100", "transfer-encoding": "chunked"}),
    ],
)
async def test_t08_no_confirm_without_transport_proof(kwargs):
    _, _, _, receipt, _ = await run_read(json.dumps(wall()).encode(), **kwargs)
    assert receipt is not None and receipt.refs is None


@pytest.mark.asyncio
async def test_t08_clock_drift_no_receipt():
    _, _, _, receipt, _ = await run_read(json.dumps(wall()).encode(), clock_drift=True)
    assert receipt is None


def test_t10_digest_canonical_signed_big_endian():
    # Independent byte oracle, not the implementation helper itself.
    raw = b"".join(
        int(x).to_bytes(8, "big", signed=True) for pair in EXPECTED for x in pair
    )
    refs = known()[1].refs
    assert digest_refs(refs) == hashlib.sha256(raw).digest()
    assert digest_refs(refs[::-1]) != digest_refs(refs)
    with pytest.raises(ValueError):
        digest_refs((refs[0],) * 4)


def test_t10_immutable_policy_legacy_hash_and_explicit_new():
    spec = runtime.RuntimeSpec(
        "a" * 40,
        "sha256:" + "b" * 64,
        "host",
        "publication_f6",
        "database",
        "catruler_queue_worker",
        1,
        "target",
        UUID(int=1),
        UUID(int=2),
        7,
        "8",
        "c" * 32,
        UUID(int=3),
        BASE,
        BASE + timedelta(minutes=5),
        1,
        "photo",
        "wall",
        "reader",
        "entry",
        True,
    )
    # Independent pre-derivative d5827590 ABI, not vars(spec) or the new
    # protected_fields implementation: optional later fields cannot change it.
    legacy_fields = (
        "source",
        "image",
        "host",
        "schema",
        "database",
        "db_role",
        "restore_floor",
        "target",
        "owner",
        "channel",
        "group",
        "photo_account",
        "generation_account",
        "occurrence",
        "due",
        "deadline",
        "epoch",
        "photo_source",
        "wall_source",
        "reader_source",
        "entry_source",
        "enabled",
    )
    old = {k: str(getattr(spec, k)) for k in legacy_fields}
    golden = "a3a1cbc38929f62f6e1dddc359abed04e4c91851417400793965d0bd682db965"
    assert (
        hashlib.sha256(
            json.dumps(old, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        == golden
    )
    assert spec.plan_hash() == golden
    for k in ("enabled", "restore_floor", "group", "epoch"):
        old[k] = getattr(spec, k)
    assert parse_spec(old) == spec and spec.identity_policy() is None
    derivative_nulls = dict(
        derivative_version=None,
        derivative_mode=None,
        derivative_request_id=None,
        derivative_request_digest=None,
        derivative_approval_id=None,
    )
    stock_null = parse_spec(old | derivative_nulls)
    assert stock_null == spec and stock_null.plan_hash() == golden
    for malformed in (
        old | {"derivative_version": None},
        old | derivative_nulls | {"derivative_version": 2},
        old | derivative_nulls | {"derivative_extra": None},
        old
        | dict(
            identity_policy_version=1,
            identity_source_tree="d" * 40,
            derivative_version=3,
            derivative_mode="reuse",
            derivative_request_id=str(UUID(int=4)),
            derivative_request_digest="e" * 64,
            derivative_approval_id=str(UUID(int=5)),
        ),
    ):
        with pytest.raises(ValueError):
            parse_spec(malformed)
    new = replace(spec, identity_policy_version=1, identity_source_tree="d" * 40)
    assert new.valid() and new.plan_hash() != spec.plan_hash()
    assert new.identity_policy().source_tree == "d" * 40
    assert not replace(new, identity_policy_version=True).valid()
    assert not replace(new, identity_source_tree=None).valid()
    assert replace(new, identity_source_tree="e" * 40).plan_hash() != new.plan_hash()
    with pytest.raises(ValueError):
        parse_spec(dict(old, identity_policy_version=1))


@pytest.mark.asyncio
@pytest.mark.parametrize("date", [int(RESERVE.timestamp()), int(ACK.timestamp()) + 1])
async def test_t08_inclusive_wall_ack_date_boundaries_and_chunked(date):
    _, _, _, receipt, _ = await run_read(
        json.dumps(wall(date=date)).encode(), framing={"transfer-encoding": "chunked"}
    )
    assert (
        receipt is not None
        and receipt.publication == "confirmed"
        and receipt.provider_date == date
    )


@pytest.mark.asyncio
async def test_t09_new_read_never_spoofs_v3_match_or_content_hash():
    from app.publication_queue import vk_diagnostics as diag

    collector = diag.Collector(
        "target", BASE - timedelta(seconds=10), UUID(int=1), UUID(int=4)
    )
    with diag.collect(collector):
        _, _, _, receipt, _ = await run_read(
            json.dumps(wall(tuple((7, i) for i in range(501, 505)))).encode()
        )
    assert receipt.publication == "confirmed"
    assert receipt.refs != known()[1].refs
    assert not collector.records
    assert "private caption" not in repr(receipt)
    assert "PRIVATE_CANARY" not in repr(receipt)


@pytest.mark.asyncio
async def test_t19_fresh_token_absent_forged_copied_stale_consumed_race():
    from app.publication_queue.vk_worker import VKWorker, _FreshWall

    snapshot = known()

    class Queue:
        identity_policy = object()
        calls = 0

        async def known(self, due):
            return snapshot

        async def identity_read_ticket(self, snap):
            self.calls += 1
            assert snap is snapshot
            # A failed or uncertain START cannot issue a ticket.
            raise RuntimeError("synthetic start unobserved")

    q = Queue()

    def no_transport():
        raise AssertionError("no wire before committed START")

    read = runtime_vk.WallRead(
        7, "PRIVATE_CANARY", no_transport, lambda: 0, lambda: True
    )
    worker = VKWorker(q, None, None, read)
    due = snapshot[0].due
    assert await worker.verify_known(due, "target") == "accepted_unverified"
    forged = _FreshWall(due, "target", snapshot[1])
    assert (
        await worker.verify_known(due, "target", _fresh_wall=forged)
        == "accepted_unverified"
    )
    worker._fresh_wall_token = forged
    assert (
        await worker.verify_known(due, "target", _fresh_wall=replace(forged))
        == "accepted_unverified"
    )
    stale = _FreshWall(due + timedelta(seconds=1), "target", snapshot[1])
    worker._fresh_wall_token = stale
    assert (
        await worker.verify_known(due, "target", _fresh_wall=stale)
        == "accepted_unverified"
    )
    assert q.calls == 0
    worker._fresh_wall_token = forged
    result = await asyncio.gather(
        worker.verify_known(due, "target", _fresh_wall=forged),
        worker.verify_known(due, "target", _fresh_wall=forged),
    )
    assert result == ["accepted_unverified"] * 2 and q.calls == 1
    assert (
        await worker.verify_known(due, "target", _fresh_wall=forged)
        == "accepted_unverified"
    )
    assert q.calls == 1
    # Fresh process cannot recover the old token.
    restarted = VKWorker(q, None, None, read)
    assert (
        await restarted.verify_known(due, "target") == "accepted_unverified"
        and q.calls == 1
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cut",
    [
        "log_fail",
        "pre_record_fail",
        "record_unknown",
        "positive",
        "start_fail",
        "unknown_finish_false",
    ],
)
async def test_t19_logging_and_record_boundary_no_replay(monkeypatch, caplog, cut):
    from app.publication_queue import vk_worker as module

    caplog.set_level(logging.INFO, logger=module.__name__)
    real_marker = module._identity_marker
    invocation = UUID(int=4)
    snapshot = known()
    authority = ReadAuthority()
    now = datetime.now(UTC)
    body = json.dumps(wall(date=int(now.timestamp()))).encode()
    leaf = Leaf(Stream(body), 200, False)

    async def gate():
        return None

    read = runtime_vk.WallRead(
        7,
        "PRIVATE_CANARY",
        lambda: runtime._GatedTransport(gate, lambda: leaf),
        lambda: 0,
        lambda: True,
    )
    codes = []

    class Queue:
        identity_policy = object()
        _diagnostic_scope = (snapshot[0].due, invocation)
        calls = 0
        terminals = 0
        records = 0

        async def known(self, due):
            return snapshot

        async def identity_read_ticket(self, snap):
            self.calls += 1
            if cut == "start_fail":
                raise RuntimeError("synthetic START acknowledgement unknown")
            return authority.issue(
                snap,
                UUID(int=4),
                now - timedelta(seconds=1),
                now - timedelta(milliseconds=200),
                now - timedelta(milliseconds=200),
                now,
                now + timedelta(seconds=20),
                asyncio.get_running_loop().time() + 10,
            )

        async def finish_identity_unknown(self, snap, ticket):
            authority.abandon(snap, ticket)
            self.terminals += 1
            return cut != "unknown_finish_false"

        async def record_identity(self, snap, ticket, receipt):
            self.records += 1
            authority.consume(snap, ticket, receipt)
            if cut in ("pre_record_fail", "unknown_finish_false"):
                raise RuntimeError("synthetic pre-dispatch failure")
            authority.dispatch(ticket)
            if cut == "record_unknown":
                raise RuntimeError("synthetic lost recorder ACK")
            assert receipt.refs is not None
            return "confirmed"

    q = Queue()

    def marker(queue, code):
        codes.append(code)
        if cut == "log_fail" and code == "start_acknowledged":
            raise RuntimeError("synthetic logger failure")
        real_marker(queue, code)

    monkeypatch.setattr(module, "_identity_marker", marker)
    worker = module.VKWorker(q, None, None, read)
    fresh = module._FreshWall(snapshot[0].due, "target", snapshot[1])
    worker._fresh_wall_token = fresh
    result = await worker.verify_known(snapshot[0].due, "target", _fresh_wall=fresh)
    assert q.calls == 1
    no_wire = cut in ("log_fail", "start_fail")
    assert len(leaf.calls) == (0 if no_wire else 1)
    assert q.records == (0 if no_wire else 1)
    assert q.terminals == (
        1 if cut in ("log_fail", "pre_record_fail", "unknown_finish_false") else 0
    )
    expected_codes = {
        "log_fail": ["start_acknowledged", "terminal_unverified_no_receipt"],
        "pre_record_fail": ["start_acknowledged", "terminal_unverified_no_receipt"],
        "record_unknown": ["start_acknowledged", "record_unobserved"],
        "positive": ["start_acknowledged", "terminal_recorded"],
        "start_fail": ["start_not_observed"],
        "unknown_finish_false": ["start_acknowledged", "start_unresolved"],
    }[cut]
    assert codes == expected_codes
    assert result == ("confirmed" if cut == "positive" else "accepted_unverified")
    assert (
        await worker.verify_known(snapshot[0].due, "target", _fresh_wall=fresh)
        == "accepted_unverified"
    )
    assert q.calls == 1 and len(leaf.calls) == (0 if no_wire else 1)
    assert codes == expected_codes
    delivered = expected_codes[1:] if cut == "log_fail" else expected_codes
    assert [r.getMessage() for r in caplog.records if r.name == module.__name__] == [
        f"vk_identity_{code} invocation={invocation}" for code in delivered
    ]
    assert "PRIVATE_CANARY" not in caplog.text


def test_t19_start_time_and_unknown_private_capability():
    authority = ReadAuthority()
    snapshot = known()
    with pytest.raises(ValueError):
        authority.issue(
            snapshot,
            UUID(int=4),
            RESERVE,
            ACK,
            ACK,
            RESERVE,
            BASE + timedelta(seconds=20),
            100.0,
        )
    ticket = authority.issue(
        snapshot,
        UUID(int=4),
        RESERVE,
        ACK,
        ACK,
        ACK,
        BASE + timedelta(seconds=20),
        100.0,
    )
    with pytest.raises(ValueError):
        authority.abandon(tuple(list(snapshot)), ticket)
    authority.abandon(snapshot, ticket)
    with pytest.raises(ValueError):
        authority.abandon(snapshot, ticket)


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", ["lease_at_inner", "role_at_inner"])
async def test_t19_no_actual_wire_after_gate_expiry_or_role_loss(cut):
    snapshot = known()
    authority = ReadAuthority()
    leaf = Leaf(Stream(json.dumps(wall()).encode()), 200, False)
    ticket = authority.issue(
        snapshot,
        UUID(int=4),
        RESERVE,
        ACK,
        ACK,
        ACK,
        BASE + timedelta(seconds=1),
        asyncio.get_running_loop().time() + 5,
    )
    expired = False

    async def gate():
        nonlocal expired
        expired = True

    def current():
        return not expired or cut != "role_at_inner"

    def clock():
        return (
            BASE + timedelta(seconds=2) if expired and cut == "lease_at_inner" else BASE
        )

    read = runtime_vk.WallRead(
        7,
        "PRIVATE_CANARY",
        lambda: runtime._GatedTransport(gate, lambda: leaf),
        lambda: 0,
        current,
    )
    result = await read.read_identity(ticket, wall_clock=clock, mono_clock=lambda: 10.0)
    assert leaf.calls == [] and not ticket.inner_entered
    assert result is None or result.refs is None
