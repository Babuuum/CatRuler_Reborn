"""Pure wire trace and private synthetic datagram tests; no real journald or network."""

import asyncio
import errno
import json
import socket
import stat
import tempfile
import time
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest

from app.publication_queue import provider_wire_trace as mod
from app.publication_queue.provider_wire_trace import (
    AuthorityOutcome,
    ParserOutcome,
    Phase,
    Reason,
    ScopeStage,
    Terminal,
    WireScope,
    make_trace,
)

SECRET = b"synthetic-token-prompt-media-url-not-logged"
DUE = datetime(2026, 12, 26, 4, 0, tzinfo=UTC)


def base():
    return WireScope(uuid4(), DUE, 2, "a" * 64, uuid4())


def capture(phase=Phase.CF_CAPTION, scope=None, *, client_nonce=None):
    if scope is None:
        scope = base().for_claim(uuid4(), 0, 0)
    packets = []

    def sink(packet):
        packets.append(packet)
        return True

    trace = make_trace(scope, phase, client_nonce=client_nonce, sink=sink)
    assert trace is not None
    return trace, packets


def decoded(packet):
    assert mod._packet_valid(packet)
    assert len(packet) <= 8192
    assert packet.startswith(b"MESSAGE={")
    assert packet.endswith(b"\nPRIORITY=6\nSYSLOG_IDENTIFIER=catruler-provider-wire\n")
    payload = packet[len(b"MESSAGE=") : -len(mod._JOURNAL_SUFFIX)]
    obj = json.loads(payload)
    assert payload == json.dumps(
        obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")
    assert SECRET not in packet
    return obj


def finish(
    trace,
    packets,
    *,
    terminal=Terminal.ACCEPTED,
    parser=ParserOutcome.ACCEPTED,
    authority=AuthorityOutcome.ACCEPTED,
):
    assert not trace.emit_once()
    trace.finish(parser=parser, authority=authority, terminal=terminal)
    assert packets == []
    assert trace.emit_once()
    assert not trace.emit_once()
    assert len(packets) == 1
    return decoded(packets[0])


def test_frozen_scope_and_exact_eight_phase_bindings():
    s = base()
    owner = uuid4()
    expected = {
        Phase.CF_BILLING_SUBSCRIPTIONS: s,
        Phase.CF_CAPTION: s.for_claim(owner, 0, 0),
        Phase.CF_IMAGE: s.for_claim(owner, 4),
        Phase.GIGA_OAUTH: s.for_claim(owner, 0, 1),
        Phase.GIGA_COMPLETION: s.for_claim(owner, 0, 1),
        Phase.OR_KEY: s.for_claim(owner, 0, 2, admission=True),
        Phase.OR_MODEL: s.for_claim(owner, 0, 2, admission=True),
        Phase.OR_COMPLETION: s.for_claim(owner, 0, 2),
    }
    assert set(expected) == set(Phase)
    assert all(value is not None and value.valid() for value in expected.values())
    assert expected[Phase.OR_KEY].scope_stage is ScopeStage.RANK_ADMISSION
    assert expected[Phase.CF_IMAGE].scope_stage is ScopeStage.INFERENCE
    assert expected[Phase.CF_IMAGE].rank is None
    seen = set()
    for phase, scope in expected.items():
        trace, packets = capture(phase, scope)
        row = finish(
            trace,
            packets,
            terminal=Terminal.UNKNOWN,
            parser=ParserOutcome.NOT_RUN,
            authority=AuthorityOutcome.UNKNOWN,
        )
        assert row["phase"] == phase.value
        assert row["scope"]["occurrence"] == s.occurrence.hex
        assert row["scope"]["due"] == DUE.isoformat(timespec="microseconds")
        assert row["scope"]["epoch"] == 2
        assert row["scope"]["plan_hash"] == "a" * 64
        assert row["scope"]["invocation"] == s.invocation.hex
        assert row["entry"] == "unknown"
        assert row["wire_evidence"] == "incomplete"
        assert row["milestones"] == ["terminal"]
        assert row["nonce"] not in seen
        seen.add(row["nonce"])
    assert s.claim_owner is None
    assert expected[Phase.CF_IMAGE].for_claim(uuid4(), 4) is None
    with pytest.raises(FrozenInstanceError):
        s.epoch = 3


@pytest.mark.parametrize(
    "change",
    [
        {"occurrence": UUID(int=0)},
        {"epoch": True},
        {"epoch": 0},
        {"epoch": 2**31},
        {"due": DUE.replace(tzinfo=None)},
        {"due": DUE.astimezone(timezone(timedelta(hours=3)))},
        {"plan_hash": "sensitive-arbitrary-value"},
        {"invocation": UUID(int=0)},
        {"claim_owner": uuid4()},
        {"scope_stage": "preclaim"},
        {"ordinal": True},
    ],
)
def test_invalid_scope_never_constructs_trace_or_sink(change):
    s = replace(base(), **change)
    assert not s.valid()
    assert make_trace(s, Phase.CF_BILLING_SUBSCRIPTIONS, sink=pytest.fail) is None


def test_invalid_phase_cross_scope_and_no_sink():
    s = base()
    owner = uuid4()
    assert make_trace(s, Phase.CF_CAPTION, sink=pytest.fail) is None
    assert make_trace(s, "cf_billing_subscriptions", sink=pytest.fail) is None
    assert make_trace(s, Phase.CF_BILLING_SUBSCRIPTIONS) is None
    assert (
        make_trace(s.for_claim(owner, 0, 1), Phase.CF_CAPTION, sink=pytest.fail) is None
    )
    assert make_trace(s.for_claim(owner, 0, 2), Phase.OR_KEY, sink=pytest.fail) is None
    assert (
        make_trace(
            s.for_claim(owner, 0, 2, admission=True),
            Phase.OR_COMPLETION,
            sink=pytest.fail,
        )
        is None
    )
    assert s.for_claim(owner, True, 0) is None
    assert s.for_claim(owner, 1, 0) is None


def test_client_nonce_only_exact_shared_or_members():
    s = base().for_claim(uuid4(), 0, 2, admission=True)
    nonce = uuid4()
    one, p1 = capture(Phase.OR_KEY, s, client_nonce=nonce)
    two, p2 = capture(Phase.OR_MODEL, s, client_nonce=nonce)
    a = finish(one, p1, terminal=Terminal.UNKNOWN)
    b = finish(two, p2, terminal=Terminal.UNKNOWN)
    assert a["client_nonce"] == b["client_nonce"] == nonce.hex
    assert a["nonce"] != b["nonce"] != nonce.hex
    assert (
        make_trace(
            base(), Phase.CF_BILLING_SUBSCRIPTIONS, client_nonce=nonce, sink=pytest.fail
        )
        is None
    )
    assert (
        make_trace(s, Phase.OR_KEY, client_nonce=s.occurrence, sink=pytest.fail) is None
    )


def test_nonce_generation_failure_or_alias_disables_trace(monkeypatch):
    s = base()
    monkeypatch.setattr(mod, "uuid4", lambda: s.occurrence)
    assert make_trace(s, Phase.CF_BILLING_SUBSCRIPTIONS, sink=pytest.fail) is None

    def fail():
        raise OSError("synthetic entropy failure")

    monkeypatch.setattr(mod, "uuid4", fail)
    assert make_trace(s, Phase.CF_BILLING_SUBSCRIPTIONS, sink=pytest.fail) is None


class ProbeStream(httpx.AsyncByteStream):
    def __init__(self, chunks=(SECRET,), read_error=None, close_error=None):
        self.chunks = chunks
        self.read_error = read_error
        self.close_error = close_error
        self.reads = self.closes = 0

    async def __aiter__(self):
        self.reads += 1
        for chunk in self.chunks:
            yield chunk
        if self.read_error is not None:
            raise self.read_error

    async def aclose(self):
        self.closes += 1
        if self.close_error is not None:
            raise self.close_error


def response(stream, *, headers=None, status=200):
    return httpx.Response(
        status,
        headers=headers
        or {
            "Content-Type": "application/json; charset=utf-8",
            "Content-Encoding": "identity",
            "Content-Length": str(len(SECRET)),
            "Authorization": SECRET.decode(),
            "Set-Cookie": SECRET.decode(),
        },
        stream=stream,
        request=httpx.Request("POST", "https://synthetic.invalid/opaque"),
    )


@pytest.mark.asyncio
async def test_actual_natural_body_close_and_transport_close_flags():
    trace, packets = capture()
    inner = ProbeStream()
    res = response(inner)
    trace.enter()
    trace.headers(res)
    assert trace.wrap_response(res) is res
    assert trace.wrap_response(res) is res
    assert inner.reads == inner.closes == 0
    assert await res.aread() == SECRET
    assert inner.reads == inner.closes == 1
    assert packets == []
    trace.transport_closed()
    row = finish(trace, packets)
    assert row["milestones"] == [
        "entered",
        "headers",
        "body_complete",
        "response_closed",
        "transport_closed",
        "terminal",
    ]
    assert row["body_bytes"] == len(SECRET)
    assert row["http_status"] == 200
    assert row["media"] == "json"
    assert row["encoding"] == "identity"
    assert row["framing"] == "content_length"
    assert row["wire_evidence"] == "complete"
    assert (
        row["terminal"]
        == row["business_decision"]
        == row["parser"]
        == row["authority"]
        == "accepted"
    )
    assert row["reason"] is None


@pytest.mark.asyncio
async def test_prebuffered_and_early_break_never_infer_complete():
    t, packets = capture()
    res = httpx.Response(200, content=SECRET)
    t.enter()
    t.headers(res)
    before = res.stream
    assert t.wrap_response(res).stream is before
    t.transport_closed()
    row = finish(t, packets)
    assert row["business_decision"] == "accepted"
    assert row["terminal"] == "unknown"
    assert row["wire_evidence"] == "incomplete"
    assert row["body_bytes"] is None
    assert "body_complete" not in row["milestones"]
    assert "response_closed" not in row["milestones"]

    t, packets = capture()

    class PartialStream(httpx.AsyncByteStream):
        # Explicit async iterator: no synthetic generator finalizer is left
        # pending when the test intentionally stops after one chunk.
        def __init__(self):
            self.chunks = iter((b"a", SECRET))
            self.closes = 0

        def __aiter__(self):
            return self

        async def __anext__(self):
            try:
                return next(self.chunks)
            except StopIteration:
                raise StopAsyncIteration from None

        async def aclose(self):
            self.closes += 1

    inner = PartialStream()
    res = response(inner)
    t.enter()
    t.headers(res)
    t.wrap_response(res)
    iterator = res.stream.__aiter__()
    assert await anext(iterator) == b"a"
    await iterator.aclose()
    await res.aclose()
    assert inner.closes == 1
    t.transport_closed()
    row = finish(t, packets, terminal=Terminal.UNKNOWN)
    assert row["body_bytes"] == 1
    assert "body_complete" not in row["milestones"]
    assert "response_closed" in row["milestones"]
    assert row["wire_evidence"] == "incomplete"


@pytest.mark.parametrize("kind", ["read", "close", "cancel"])
@pytest.mark.asyncio
async def test_stream_exception_identity_and_no_fabricated_close(kind):
    failure = (
        asyncio.CancelledError() if kind == "cancel" else RuntimeError(SECRET.decode())
    )
    inner = ProbeStream(
        read_error=failure if kind in ("read", "cancel") else None,
        close_error=failure if kind == "close" else None,
    )
    t, packets = capture()
    res = response(inner)
    t.enter()
    t.headers(res)
    t.wrap_response(res)
    with pytest.raises(type(failure)) as caught:
        await res.aread()
    assert caught.value is failure
    assert packets == []
    row = finish(
        t,
        packets,
        terminal=Terminal.UNKNOWN,
        parser=ParserOutcome.NOT_RUN,
        authority=AuthorityOutcome.UNKNOWN,
    )
    assert (
        row["reason"]
        == {"read": "body_read", "close": "response_close", "cancel": "cancelled"}[kind]
    )
    assert "response_closed" not in row["milestones"]
    assert "transport_closed" not in row["milestones"]
    assert row["wire_evidence"] == "incomplete"
    assert ("body_complete" in row["milestones"]) == (kind == "close")


def test_no_entry_only_actual_denied_and_duplicate_entry_incomplete():
    t, p = capture()
    t.failure(Reason.PRE_WIRE_DENIED)
    row = finish(
        t,
        p,
        terminal=Terminal.DENIED,
        parser=ParserOutcome.NOT_RUN,
        authority=AuthorityOutcome.DENIED,
    )
    assert row["entry"] == "prewire_denied" and row["reason"] == "pre_wire_denied"
    assert row["milestones"] == ["terminal"]
    t, p = capture()
    t.failure(Reason.AUTHORITY)
    row = finish(t, p, terminal=Terminal.DENIED)
    assert row["entry"] == "unknown"
    t, p = capture()
    t.enter()
    t.enter()
    t.failure(Reason.PRE_WIRE_DENIED)
    t.headers(response(ProbeStream()))
    t.body_bytes(0)
    t.body_complete()
    t.response_closed()
    t.transport_closed()
    row = finish(t, p)
    assert row["entry"] == "entered" and row["wire_evidence"] == "incomplete"


@pytest.mark.parametrize(
    "headers,expected",
    [
        (
            {"Content-Type": "image/png", "Content-Length": "10"},
            ("png", "identity", "content_length"),
        ),
        (
            {
                "Content-Type": "image/jpeg",
                "Content-Encoding": "gzip",
                "Transfer-Encoding": "chunked",
            },
            ("jpeg", "gzip", "chunked"),
        ),
        (
            {"Content-Type": "image/webp", "Content-Encoding": "br"},
            ("webp", "other", "other"),
        ),
        (
            {
                "Content-Type": "text/html",
                "Content-Length": "2",
                "Transfer-Encoding": "chunked",
            },
            ("other", "identity", "unknown"),
        ),
        (
            [
                ("Content-Type", "application/json"),
                ("Content-Type", "image/png"),
                ("Content-Length", "bad"),
            ],
            ("unknown", "identity", "unknown"),
        ),
        ({"X-Fake": SECRET.decode()}, ("missing", "identity", "other")),
    ],
)
def test_closed_header_classes(headers, expected):
    trace, packets = capture()
    trace.enter()
    trace.headers(response(ProbeStream(), headers=headers))
    row = finish(trace, packets, terminal=Terminal.UNKNOWN)
    assert (row["media"], row["encoding"], row["framing"]) == expected


def test_bounded_headers_and_body_count_overflow():
    trace, packets = capture()
    trace.enter()
    trace.headers(
        response(ProbeStream(), headers={f"X-{i}": SECRET.decode() for i in range(65)})
    )
    trace.body_bytes(mod._MAX_BODY_COUNT)
    trace.body_bytes(1)
    trace.body_complete()
    trace.response_closed()
    trace.transport_closed()
    row = finish(trace, packets)
    assert row["media"] == row["encoding"] == row["framing"] == "unknown"
    assert row["body_bytes"] is None
    assert row["wire_evidence"] == "incomplete"


@pytest.mark.parametrize("raises", [False, True])
def test_sink_attempt_once_even_on_failure(raises):
    attempts = []

    def sink(packet):
        attempts.append(packet)
        if raises:
            raise OSError(SECRET.decode())
        return False

    t = make_trace(base(), Phase.CF_BILLING_SUBSCRIPTIONS, sink=sink)
    t.finish(terminal=Terminal.UNKNOWN)
    assert not t.emit_once()
    assert not t.emit_once()
    assert len(attempts) == 1
    decoded(attempts[0])


def test_sink_rejects_noncanonical_or_raw_fields_before_path_check(monkeypatch):
    t, packets = capture()
    good = finish(t, packets)
    good["raw_body"] = SECRET.decode()
    forged = (
        b"MESSAGE="
        + json.dumps(good, sort_keys=True, separators=(",", ":")).encode()
        + mod._JOURNAL_SUFFIX
    )
    monkeypatch.setattr(
        mod.os,
        "lstat",
        lambda path: pytest.fail("invalid packet must not inspect journal"),
    )
    assert not mod.journal_send(forged)
    assert not mod.journal_send(b"MESSAGE=" + SECRET + mod._JOURNAL_SUFFIX)
    assert not mod.journal_send(b"x" * 8193)


@pytest.mark.parametrize(
    "fault", ["wrong_uid", "symlink", "writeable_parent", "missing"]
)
def test_fixed_journal_endpoint_fails_closed_without_actual_send(monkeypatch, fault):
    t, packets = capture()
    finish(t, packets)

    def fake_stat(path):
        is_socket = path == mod._JOURNAL
        if is_socket and fault == "missing":
            raise FileNotFoundError
        mode = stat.S_IFSOCK | 0o666 if is_socket else stat.S_IFDIR | 0o755
        uid = 0
        if is_socket and fault == "wrong_uid":
            uid = 1000
        if is_socket and fault == "symlink":
            mode = stat.S_IFLNK | 0o777
        if not is_socket and fault == "writeable_parent":
            mode |= 0o002
        return SimpleNamespace(st_mode=mode, st_uid=uid)

    monkeypatch.setattr(mod.os, "lstat", fake_stat)
    monkeypatch.setattr(mod, "_datagram_send", lambda *_: pytest.fail("must not send"))
    assert not mod.journal_send(packets[0])


def test_fixed_journal_path_and_exact_packet_only_in_mock(monkeypatch):
    t, packets = capture()
    finish(t, packets)
    seen = []

    def fake_stat(path):
        return SimpleNamespace(
            st_uid=0,
            st_mode=(
                stat.S_IFSOCK | 0o666 if path == mod._JOURNAL else stat.S_IFDIR | 0o755
            ),
        )

    def fake_send(packet, path):
        seen.append((packet, path))
        return True

    monkeypatch.setattr(mod.os, "lstat", fake_stat)
    monkeypatch.setattr(mod, "_datagram_send", fake_send)
    assert mod.journal_send(packets[0])
    assert seen == [(packets[0], "/run/systemd/journal/socket")]


@pytest.mark.parametrize(
    "error", [errno.EAGAIN, errno.ENOENT, errno.EMSGSIZE, errno.EPERM]
)
def test_one_nonblocking_send_no_connect_or_retry(monkeypatch, error):
    calls = []

    class Fake:
        def sendto(self, packet, path):
            calls.append(("sendto", packet, path))
            raise OSError(error, "synthetic-only")

        def connect(self, *args):
            pytest.fail("must not connect")

        def close(self):
            calls.append(("close",))

    def factory(family, flags):
        assert family == socket.AF_UNIX
        assert flags == socket.SOCK_DGRAM | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC
        calls.append(("socket",))
        return Fake()

    monkeypatch.setattr(mod.socket, "socket", factory)
    assert not mod._datagram_send(b"synthetic", "/private-test")
    assert calls == [("socket",), ("sendto", b"synthetic", "/private-test"), ("close",)]


@pytest.mark.parametrize(
    "error,expected",
    [
        (asyncio.CancelledError(), Reason.CANCELLED),
        (httpx.ConnectTimeout("synthetic"), Reason.CONNECT_TIMEOUT),
        (httpx.ReadTimeout("synthetic"), Reason.READ_TIMEOUT),
        (httpx.WriteTimeout("synthetic"), Reason.WRITE_TIMEOUT),
        (httpx.PoolTimeout("synthetic"), Reason.POOL_TIMEOUT),
        (TimeoutError("synthetic"), Reason.OPERATION_TIMEOUT),
        (RuntimeError("synthetic"), Reason.TRANSPORT_ERROR),
    ],
)
def test_closed_transport_reason_without_exception_text(error, expected):
    assert mod.transport_reason(error) is expected


def test_real_private_unix_datagram_saturation_no_real_journal(monkeypatch):
    t, packets = capture()
    finish(t, packets)
    packet = packets[0]
    with tempfile.TemporaryDirectory(prefix="wiretrace-test-", dir="/tmp") as directory:
        path = str(Path(directory) / "socket")
        receiver = socket.socket(
            socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_NONBLOCK
        )
        sender = socket.socket(
            socket.AF_UNIX,
            socket.SOCK_DGRAM | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC,
        )
        try:
            receiver.bind(path)
            begin = time.monotonic()
            sends = 0
            # Kernel per-sender accounting can permit fresh sender sockets to
            # keep queuing even when one sender is saturated. Fill this actual
            # private nonblocking sender to EAGAIN, then inject that exact
            # saturated socket into one sink primitive call.
            sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
            for _ in range(256):
                try:
                    assert sender.sendto(packet, path) == len(packet)
                    sends += 1
                except BlockingIOError as exc:
                    assert exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK)
                    break
            else:
                pytest.fail("private nonblocking sender did not saturate")
            assert 0 < sends < 256
            assert time.monotonic() - begin < 2
            calls = []

            def factory(family, flags):
                assert family == socket.AF_UNIX
                assert (
                    flags
                    == socket.SOCK_DGRAM | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC
                )
                calls.append("one_saturated_private_socket")
                return sender

            with monkeypatch.context() as scoped:
                scoped.setattr(mod.socket, "socket", factory)
                assert not mod._datagram_send(packet, path)
            assert calls == ["one_saturated_private_socket"]
            assert sender.fileno() == -1
            assert receiver.recv(8192) == packet
        finally:
            sender.close()
            receiver.close()
        assert not mod._datagram_send(packet, path + "-missing")


@pytest.mark.parametrize(
    "sequence",
    [
        ("enter", "headers", "transport", "body", "response"),
        ("enter", "headers", "response", "body", "transport"),
        ("enter", "headers", "response", "bytes", "body", "transport"),
        ("enter", "headers", "body", "response", "response", "transport"),
        ("enter", "headers", "body", "response", "transport", "transport"),
        ("enter", "headers", "body", "response", "transport", "headers"),
        ("transport", "enter", "headers", "body", "response"),
        ("response", "enter", "headers", "body", "transport"),
    ],
)
def test_contradictory_chronology_never_reconstructs_complete(sequence):
    trace, packets = capture()
    res = response(ProbeStream())
    calls = {
        "enter": trace.enter,
        "headers": lambda: trace.headers(res),
        "body": trace.body_complete,
        "bytes": lambda: trace.body_bytes(1),
        "response": trace.response_closed,
        "transport": trace.transport_closed,
    }
    for event in sequence:
        calls[event]()
    row = finish(trace, packets)
    assert row["business_decision"] == "accepted"
    assert row["terminal"] == "unknown"
    assert row["wire_evidence"] == "incomplete"
    assert row["reason"] == "unresolved"


def test_successful_early_response_close_is_honest_incomplete_not_fabricated_body():
    trace, packets = capture()
    trace.enter()
    trace.headers(response(ProbeStream()))
    trace.body_bytes(3)
    trace.response_closed()
    trace.transport_closed()
    row = finish(trace, packets, terminal=Terminal.UNKNOWN)
    assert row["milestones"] == [
        "entered",
        "headers",
        "response_closed",
        "transport_closed",
        "terminal",
    ]
    assert row["body_bytes"] == 3 and row["wire_evidence"] == "incomplete"


@pytest.mark.parametrize(
    "reason",
    [Reason.BODY_READ, Reason.BODY_CAP, Reason.RESPONSE_CLOSE, Reason.TRANSPORT_CLOSE],
)
def test_closed_physical_failure_never_claims_complete(reason):
    trace, packets = capture()
    trace.enter()
    trace.headers(response(ProbeStream()))
    trace.body_complete()
    trace.response_closed()
    trace.transport_closed()
    trace.failure(reason)
    row = finish(trace, packets, terminal=Terminal.UNKNOWN)
    assert row["wire_evidence"] == "incomplete"
    assert row["reason"] == reason.value


@pytest.mark.parametrize(
    "mutator",
    [
        lambda row: row.update(milestones=["headers", "terminal"], entry="unknown"),
        lambda row: row.update(
            milestones=["entered", "response_closed", "terminal"], entry="entered"
        ),
        lambda row: row.update(
            milestones=["transport_closed", "terminal"], entry="unknown"
        ),
        lambda row: row.update(http_status=200),
        lambda row: row.update(body_bytes=9),
        lambda row: row.update(media="json"),
    ],
)
def test_sink_rejects_impossible_direct_packet(mutator):
    trace, packets = capture()
    row = finish(trace, packets, terminal=Terminal.UNKNOWN)
    mutator(row)
    packet = (
        b"MESSAGE="
        + json.dumps(
            row, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
        + mod._JOURNAL_SUFFIX
    )
    assert not mod._packet_valid(packet)


def test_contradictory_prewire_denial_then_actual_entry_is_unknown():
    t, packets = capture()
    t.failure(Reason.PRE_WIRE_DENIED)
    t.enter()
    t.headers(response(ProbeStream()))
    t.body_complete()
    t.response_closed()
    t.transport_closed()
    row = finish(t, packets, terminal=Terminal.ACCEPTED)
    assert row["entry"] == "entered"
    assert "entered" in row["milestones"]
    assert row["business_decision"] == "accepted" and row["terminal"] == "unknown"
    assert row["wire_evidence"] == "incomplete" and row["reason"] == "unresolved"


def test_duplicate_finish_before_attempt_invalidates_without_replacing_business():
    t, packets = capture()
    t.enter()
    assert t.entered
    t.headers(response(ProbeStream()))
    t.body_complete()
    t.response_closed()
    t.transport_closed()
    t.finish(
        parser=ParserOutcome.ACCEPTED,
        authority=AuthorityOutcome.ACCEPTED,
        terminal=Terminal.ACCEPTED,
    )
    t.finish(
        parser=ParserOutcome.DENIED,
        authority=AuthorityOutcome.DENIED,
        terminal=Terminal.DENIED,
    )
    assert t.emit_once()
    row = decoded(packets[0])
    assert row["business_decision"] == row["parser"] == row["authority"] == "accepted"
    assert row["terminal"] == "unknown" and row["wire_evidence"] == "incomplete"
    t.finish(terminal=Terminal.DENIED)
    assert not t.emit_once() and len(packets) == 1


def test_sink_rejects_accepted_effective_terminal_for_incomplete_wire():
    t, packets = capture()
    row = finish(t, packets, terminal=Terminal.ACCEPTED)
    assert row["business_decision"] == "accepted" and row["terminal"] == "unknown"
    row["terminal"] = "accepted"
    packet = (
        b"MESSAGE="
        + json.dumps(
            row, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
        + mod._JOURNAL_SUFFIX
    )
    assert not mod._packet_valid(packet)
