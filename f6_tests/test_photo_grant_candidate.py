"""Offline only. Every file operation targets a synthetic temporary fixture."""

import asyncio
import os
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from app.publication_queue import photo_grant_candidate
from app.publication_queue.photo_grant_candidate import (
    Active,
    Decision,
    Directory,
    Failure,
    FileTracker,
    MemoryFixture,
    PhotoProof,
    Scope,
)

SCOPE = Scope("fixture", 7, "channel", "principal")
VALUE = b"SYNTHETIC_LeakSentinel-42"


class Fake:
    now = 100
    expires = 200
    expected = VALUE
    failure = None

    def __init__(self):
        self.calls = []

    def clock(self):
        return self.now

    async def __call__(self, probe):
        self.calls.append(probe)
        if self.failure is not None:
            return self.failure
        if not probe.matches(self.expected):
            return Failure.DENIED
        return PhotoProof(probe.challenge, SCOPE, self.now, self.expires)


@pytest.fixture
def leaf():
    with TemporaryDirectory(dir="/tmp") as tmp:
        parent = Path(tmp) / "scope"
        parent.mkdir(mode=0o700)
        path = parent / "token.txt"
        path.write_bytes(VALUE)
        path.chmod(0o600)
        yield path


def binding(path, opened):
    info = path.parent.stat()

    def fresh():
        fd = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
        opened.append(fd)
        return fd

    return Directory(fresh, info.st_uid, info.st_dev, info.st_ino)


def admitted(leaf, fake):
    tracker = FileTracker(binding(leaf, []), SCOPE, fake, fake.clock)
    tracker.observe_active(Active.EXPIRED)
    return tracker


def fixture(fake, verifier=None):
    tracker = MemoryFixture(SCOPE, verifier or fake, fake.clock)
    tracker.observe_active(Active.DENIED)
    tracker.write(VALUE)
    return tracker


@pytest.mark.parametrize("ending", [b"", b"\n", b"\r\n"])
@pytest.mark.parametrize("value", [b"x", VALUE, b"A" * 1024])
def test_file_never_installs(leaf, ending, value):
    fake = Fake()
    fake.expected = value
    leaf.write_bytes(value + ending)
    opened = []
    tracker = FileTracker(binding(leaf, opened), SCOPE, fake, fake.clock)
    tracker.observe_active(Active.ABSENT)
    assert asyncio.run(tracker.check(initial=True)) is Decision.REPORT_ONLY
    assert tracker.status() is Active.ABSENT
    assert len(fake.calls) == 1 and fake.calls[0].scope == SCOPE
    assert len(opened) == 3
    for fd in opened:
        with pytest.raises(OSError):
            os.fstat(fd)


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"\n",
        b"\r\n",
        b"a\r",
        b"a\n\n",
        b"a\nb",
        b"a\x00",
        b"a ",
        b" a",
        b"a\tb",
        b"\xff",
        b"https://example.invalid",
        b"example.invalid",
        b"a" * 1025,
        b"a" * 1025 + b"\r\n",
    ],
)
def test_malformed(leaf, raw):
    fake = Fake()
    leaf.write_bytes(raw)
    assert asyncio.run(admitted(leaf, fake).check()) is Decision.INVALID
    assert not fake.calls


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "link",
        "fifo",
        "directory",
        "hardlink",
        "mode",
        "parent",
        "uid",
        "dev",
        "ino",
        "special",
        "parent_link",
        "owner",
    ],
)
def test_unsafe(leaf, case, monkeypatch):
    fake = Fake()
    source = binding(leaf, [])
    if case in ("missing", "link", "fifo", "directory"):
        leaf.unlink()
        if case == "link":
            leaf.symlink_to("token.txt")
        if case == "fifo":
            os.mkfifo(leaf, 0o600)
        if case == "directory":
            leaf.mkdir()
    elif case == "hardlink":
        sibling = leaf.parent.parent / "token.txt"
        os.link(leaf, sibling)
    elif case == "mode":
        leaf.chmod(0o640)
    elif case == "special":
        leaf.chmod(0o4600)
    elif case == "parent":
        leaf.parent.chmod(0o750)
    elif case == "parent_link":
        old = leaf.parent.rename(leaf.parent.with_name("old"))
        leaf.parent.symlink_to(old)
    elif case == "owner":
        original = os.stat

        def foreign(path, *args, **kwargs):
            info = original(path, *args, **kwargs)
            if path == "token.txt" and "dir_fd" in kwargs:
                fields = list(info)
                fields[4] += 1
                return os.stat_result(fields)
            return info

        monkeypatch.setattr(os, "stat", foreign)
    else:
        source = replace(source, **{case: getattr(source, case) + 1})
    tracker = FileTracker(source, SCOPE, fake, fake.clock)
    tracker.observe_active(Active.DENIED)
    assert asyncio.run(tracker.check()) is Decision.INVALID
    assert not fake.calls


@pytest.mark.parametrize(
    "state,expiry,opt,decision",
    [
        (Active.UNKNOWN, None, True, Decision.ACTIVE_UNKNOWN),
        (Active.GOOD, 101, True, Decision.ACTIVE_GOOD),
        (Active.GOOD, None, True, Decision.ACTIVE_UNKNOWN),
        (Active.GOOD, 100, False, Decision.REPORT_ONLY),
        (Active.ABSENT, None, False, Decision.OPT_IN_REQUIRED),
        (Active.ABSENT, None, True, Decision.REPORT_ONLY),
        (Active.EXPIRED, None, False, Decision.REPORT_ONLY),
        (Active.DENIED, None, False, Decision.REPORT_ONLY),
    ],
)
def test_precedence(leaf, state, expiry, opt, decision):
    fake = Fake()
    opened = []
    tracker = FileTracker(binding(leaf, opened), SCOPE, fake, fake.clock)
    assert asyncio.run(tracker.check(initial=True)) is Decision.ACTIVE_UNKNOWN
    assert not opened
    tracker.observe_active(state, expires=expiry)
    assert asyncio.run(tracker.check(initial=opt)) is decision
    assert bool(opened) == bool(fake.calls) == (decision is Decision.REPORT_ONLY)


def swap(leaf):
    other = leaf.parent.parent / "token.txt"
    other.write_bytes(VALUE)
    other.chmod(0o600)
    other.replace(leaf)


@pytest.mark.parametrize("action", ["swap", "rewrite", "short", "parent"])
def test_changed_during_read(leaf, monkeypatch, action):
    fake = Fake()
    original = os.read
    changed = False

    def racing(fd, size):
        nonlocal changed
        data = original(fd, size)
        if not changed and data == VALUE:
            changed = True
            if action == "swap":
                swap(leaf)
            elif action == "rewrite":
                leaf.write_bytes(b"X" * len(VALUE))
                os.utime(leaf, (1, 1))
            elif action == "short":
                return data[:-1]
            else:
                leaf.parent.rename(leaf.parent.with_name("old"))
                leaf.parent.mkdir(mode=0o700)
                leaf.write_bytes(VALUE)
                leaf.chmod(0o600)
        return data

    monkeypatch.setattr(os, "read", racing)
    result = asyncio.run(admitted(leaf, fake).check())
    assert result in (Decision.INVALID, Decision.SUPERSEDED)
    assert changed and not fake.calls


@pytest.mark.parametrize("change", ["swap", "generation", "link", "parent"])
def test_file_changed_while_awaiting(leaf, change):
    fake = Fake()

    async def delayed(probe):
        proof = await fake(probe)
        await asyncio.sleep(0)
        if change == "swap":
            swap(leaf)
        elif change == "generation":
            tracker.observe_active(Active.GOOD, expires=120)
        elif change == "link":
            os.link(leaf, leaf.parent.parent / "token.txt")
        else:
            leaf.parent.rename(leaf.parent.with_name("old"))
        return proof

    tracker = FileTracker(binding(leaf, []), SCOPE, delayed, fake.clock)
    tracker.observe_active(Active.EXPIRED)
    assert asyncio.run(tracker.check()) is Decision.SUPERSEDED
    assert len(fake.calls) == 1
    assert tracker.status() is (
        Active.GOOD if change == "generation" else Active.EXPIRED
    )


@pytest.mark.parametrize(
    "change",
    [
        {"challenge": object()},
        {"scope": replace(SCOPE, account="other")},
        {"scope": replace(SCOPE, group=8)},
        {"scope": replace(SCOPE, channel="b")},
        {"scope": replace(SCOPE, profile="other")},
        {"issued": 99},
        {"issued": 101},
        {"expires": 100},
        {"expires": float("nan")},
        {"expires": float("inf")},
        {"issued": True},
    ],
)
def test_reject_foreign_or_invalid_proof(change):
    fake = Fake()

    async def bad(probe):
        return replace(await fake(probe), **change)

    tracker = fixture(fake, bad)
    assert asyncio.run(tracker.check()) is Decision.INVALID_PROOF
    assert tracker.status() is Active.DENIED
    assert asyncio.run(tracker.check()) is Decision.SUPPRESSED


def test_unknown_expiry_and_bounded_confidence():
    fake = Fake()
    fake.expires = None
    tracker = fixture(fake)
    assert asyncio.run(tracker.check()) is Decision.REPORT_ONLY
    assert tracker.status() is Active.DENIED
    fake.expires = 500
    other = fixture(fake)
    assert asyncio.run(other.check()) is Decision.INSTALLED
    assert other.status() is Active.GOOD
    fake.now = 400
    assert other.status() is Active.UNKNOWN
    assert asyncio.run(other.check()) is Decision.ACTIVE_UNKNOWN
    fake.now = 500
    assert other.status() is Active.EXPIRED
    assert len(fake.calls) == 2


@pytest.mark.parametrize("change", ["rewrite", "new", "generation", "delay"])
def test_singleflight_and_winner(change):
    async def scenario():
        fake = Fake()
        release = asyncio.Event()
        entered = asyncio.Event()

        async def delayed(probe):
            proof = await fake(probe)
            if len(fake.calls) == 1:
                entered.set()
                await release.wait()
            return proof

        tracker = fixture(fake, delayed)
        pending = asyncio.create_task(tracker.check())
        await entered.wait()
        assert await tracker.check() is Decision.IN_FLIGHT
        if change == "rewrite":
            tracker.write(VALUE + b"\n")
            assert await tracker.check() is Decision.IN_FLIGHT
        elif change == "new":
            fake.expected = b"new"
            tracker.write(fake.expected)
            assert await tracker.check() is Decision.INSTALLED
        elif change == "generation":
            tracker.observe_active(Active.UNKNOWN)
        else:
            fake.now += 30
        release.set()
        result = await pending
        if change == "delay":
            assert result is Decision.UNAVAILABLE
        else:
            assert result is Decision.SUPERSEDED
        if change == "new":
            assert tracker.status() is Active.GOOD
            assert tracker._installed.matches(b"new")
        else:
            assert tracker._installed is None
            assert len(fake.calls) == 1

    asyncio.run(scenario())


def test_retry_and_isolation(leaf):
    fake = Fake()
    tracker = admitted(leaf, fake)
    fake.failure = Failure.UNAVAILABLE
    assert asyncio.run(tracker.check()) is Decision.UNAVAILABLE
    leaf.write_bytes(VALUE + b"\r\n")
    fake.now += 29
    assert asyncio.run(tracker.check()) is Decision.SUPPRESSED
    fake.now += 1
    fake.failure = Failure.DENIED
    assert asyncio.run(tracker.check()) is Decision.DENIED
    swap(leaf)
    fake.now += 1000
    assert asyncio.run(tracker.check()) is Decision.SUPPRESSED
    assert len(fake.calls) == 2
    assert tracker.status() is Active.EXPIRED
    other = admitted(leaf, fake)
    assert asyncio.run(other.check()) is Decision.DENIED
    assert len(fake.calls) == 3


def test_no_passthrough_or_leak(leaf, caplog, capsys):
    fake = Fake()

    async def broken(probe):
        await fake(probe)
        raise RuntimeError(VALUE.decode())

    tracker = FileTracker(binding(leaf, []), SCOPE, broken, fake.clock)
    tracker.observe_active(Active.DENIED)
    result = asyncio.run(tracker.check())
    assert result is Decision.UNAVAILABLE
    assert tracker.status() is Active.DENIED
    probe = fake.calls[0]
    output = capsys.readouterr()
    visible = repr((tracker, result, tracker.status(), probe, probe._secret, output))
    assert VALUE.decode() not in visible + caplog.text


def test_replayed_proof_is_not_valid_for_another_authority():
    fake = Fake()
    proofs = []

    async def replay(probe):
        if not proofs:
            proofs.append(await fake(probe))
        return proofs[0]

    first = fixture(fake, replay)
    second = fixture(fake, replay)
    assert asyncio.run(first.check()) is Decision.INSTALLED
    assert asyncio.run(second.check()) is Decision.INVALID_PROOF
    assert second.status() is Active.DENIED


@pytest.mark.parametrize("swallow", [False, True])
def test_verifier_deadline_releases_flight_and_cools_down(monkeypatch, swallow):
    fake = Fake()
    cancelled = False

    async def blocked(probe):
        nonlocal cancelled
        proof = await fake(probe)
        if len(fake.calls) == 1:
            fake.now += 5
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled = True
                if not swallow:
                    raise
        return proof

    async def scenario():
        tracker = fixture(fake, blocked)
        assert photo_grant_candidate._VERIFY_TIMEOUT_SECONDS == 30
        with monkeypatch.context() as patch:
            # Fire on the next loop turn, with a separate guard against hangs.
            patch.setattr(photo_grant_candidate, "_VERIFY_TIMEOUT_SECONDS", 0)
            assert await asyncio.wait_for(tracker.check(), 1) is Decision.UNAVAILABLE
        assert cancelled
        assert tracker._installed is None
        assert tracker.status() is Active.DENIED
        fake.now += 29
        assert await tracker.check() is Decision.SUPPRESSED
        assert len(fake.calls) == 1
        fake.now += 1
        assert await tracker.check() is Decision.INSTALLED
        assert len(fake.calls) == 2

    asyncio.run(scenario())


def test_cancellation_releases_flight_and_sanitizes_message():
    fake = Fake()

    async def cancel(probe):
        if not fake.calls:
            await fake(probe)
            raise asyncio.CancelledError(VALUE.decode())
        return await fake(probe)

    tracker = fixture(fake, cancel)
    with pytest.raises(asyncio.CancelledError) as caught:
        asyncio.run(tracker.check())
    assert VALUE.decode() not in repr(caught.value)
    assert caught.value.__context__ is None
    assert asyncio.run(tracker.check()) is Decision.SUPPRESSED
    fake.now += 30
    assert asyncio.run(tracker.check()) is Decision.INSTALLED


def test_no_invalid_admission_or_clock_leaks(leaf):
    with pytest.raises(ValueError):
        replace(SCOPE, role="wall")
    with pytest.raises(ValueError):
        replace(SCOPE, account="")
    opened = []

    def broken():
        raise ValueError(VALUE.decode())

    tracker = FileTracker(binding(leaf, opened), SCOPE, Fake(), broken)
    tracker.observe_active(Active.GOOD, expires=300)
    assert tracker.status() is Active.UNKNOWN
    assert asyncio.run(tracker.check()) is Decision.ACTIVE_UNKNOWN
    assert not opened


def test_bad_candidate_does_not_replace_previous_fixture():
    fake = Fake()
    tracker = fixture(fake)
    assert asyncio.run(tracker.check()) is Decision.INSTALLED
    fake.now = fake.expires
    tracker.write(b"invalid ")
    assert asyncio.run(tracker.check()) is Decision.INVALID
    tracker.write(b"foreign")
    assert asyncio.run(tracker.check()) is Decision.DENIED
    tracker.write(b"unavailable")
    fake.failure = Failure.UNAVAILABLE
    assert asyncio.run(tracker.check()) is Decision.UNAVAILABLE
    assert tracker._installed.matches(VALUE)
    assert tracker.status() is Active.EXPIRED


def test_recheck_before_verification(leaf):
    opened = []
    source = binding(leaf, [])
    fake = Fake()

    def changing():
        if opened:
            swap(leaf)
        opened.append(True)
        return source.fresh_fd()

    tracker = FileTracker(replace(source, fresh_fd=changing), SCOPE, fake, fake.clock)
    tracker.observe_active(Active.EXPIRED)
    assert asyncio.run(tracker.check()) is Decision.SUPERSEDED
    assert not fake.calls


def test_factory_error_is_private(leaf, caplog):
    def broken():
        raise RuntimeError(VALUE.decode())

    fake = Fake()
    source = replace(binding(leaf, []), fresh_fd=broken)
    tracker = FileTracker(source, SCOPE, fake, fake.clock)
    tracker.observe_active(Active.EXPIRED)
    assert asyncio.run(tracker.check()) is Decision.INVALID
    assert not fake.calls
    assert VALUE.decode() not in caplog.text


def _unexpected_call(*args):
    pytest.fail("unexpected comparison, conversion or file access")


class _HostileType(type):
    __eq__ = __ne__ = _unexpected_call
    __hash__ = type.__hash__


class _Int(int, metaclass=_HostileType):
    __abs__ = __lt__ = __le__ = _unexpected_call


class _Float(float, metaclass=_HostileType):
    __float__ = _unexpected_call


class _Str(str, metaclass=_HostileType):
    __eq__ = __ne__ = strip = _unexpected_call


class _Bytes(bytes, metaclass=_HostileType):
    __len__ = _unexpected_call


def test_exact_scope_and_directory_types(monkeypatch):
    for field in ("account", "channel", "profile", "role"):
        with pytest.raises(ValueError):
            replace(SCOPE, **{field: _Str(getattr(SCOPE, field))})
    assert replace(SCOPE, group=1).group == 1
    with pytest.raises(ValueError):
        replace(SCOPE, group=0)
    with pytest.raises(ValueError):
        Directory(lambda: 0, 0, 0, -1)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", _unexpected_call)
        patch.setattr(os, "close", _unexpected_call)
        for value in (True, False, _Int(1)):
            with pytest.raises(ValueError):
                replace(SCOPE, group=value)
            with pytest.raises(ValueError):
                Directory(lambda: 0, value, 0, 0)
            directory = Directory(lambda value=value: value, 0, 0, 0)
            assert photo_grant_candidate._read(directory) is None


def test_exact_timestamp_types_and_bounds():
    limit = 2**53
    for value in (0, 1 - limit, limit - 1, -0.5, float(limit)):
        assert photo_grant_candidate._timestamp(value)
    for value in (
        True,
        False,
        _Int(1),
        _Float(1.0),
        -limit,
        limit,
        float("nan"),
        float("inf"),
        float("-inf"),
    ):
        assert not photo_grant_candidate._timestamp(value)
        fake = Fake()
        fake.now = value
        assert asyncio.run(fixture(fake).check()) is Decision.ACTIVE_UNKNOWN
        assert not fake.calls


def test_exact_bytes_for_candidate_and_match():
    fake = Fake()
    tracker = fixture(fake)
    tracker.write(_Bytes(VALUE))
    assert asyncio.run(tracker.check()) is Decision.INVALID
    assert not fake.calls
    tracker.write(VALUE)
    fake.expected = _Bytes(VALUE)
    assert asyncio.run(tracker.check()) is Decision.DENIED
    assert len(fake.calls) == 1
