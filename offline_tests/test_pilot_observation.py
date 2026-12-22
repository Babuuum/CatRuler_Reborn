"""Branch-local pilot OBS A/B contracts, without a provider or database."""

import asyncio
import json
import re
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from app.core.services.generation import observation as codec
from app.publication_queue import observation_lane as sidecar

SHA = "1" * 40
OCI = "sha256:" + "2" * 64
CANARY = "PRIVATE pilot authorization, prompt, SQL, file path"
ROOT = Path(__file__).resolve().parents[1]


def source(epoch=7):
    return codec.StorageScope(uuid4(), epoch)


def envelope(
    storage,
    *,
    release=SHA,
    installed_oci=None,
    capacity=8,
    mode=None,
    rank=None,
    frame=None,
):
    channel = codec.Channel(
        release,
        installed_oci=installed_oci,
        storage_scope=storage,
        capacity=capacity,
    )
    obs = codec.Observer(
        channel,
        codec.Scope(
            uuid4(),
            7 if storage is None else storage.epoch,
            occurrence=uuid4(),
            attempt=uuid4(),
            rank=rank,
            frame=frame,
        ),
        codec.Route.CF_CAPTION if frame is None else codec.Route.CF_IMAGE,
        model=codec.Model.CF_CAPTION if frame is None else codec.Model.CF_IMAGE,
        mode=mode,
    )
    return channel, obs


def test_pilot_catalog_is_closed_and_sql_has_exact_same_tokens():
    sql = (ROOT / "deploy/catruler-queue/observation/schema.sql").read_text()
    for field, enum in (
        ("route", codec.Route),
        ("model", codec.Model),
        ("stage", codec.Stage),
        ("signal", codec.Signal),
        ("mode", codec.Mode),
        ("reason", codec.Reason),
        ("method", codec.Method),
    ):
        group = re.search(rf"CHECK \({field} IN \(([^)]+)\)\)", sql)
        assert group is not None
        values = set(re.findall(r"'([^']+)'", group[1]))
        assert values == {value.value for value in enum} | (
            {"gap"} if field == "signal" else set()
        )
    assert "modelscope" not in sql
    assert "publication_f6" not in sql and "CREATE ROLE" not in sql
    assert "CREATE UNIQUE INDEX one_enabled_epoch" in sql
    assert "SET search_path = pg_catalog, pg_temp" in sql


def test_unknown_missing_and_hostile_metadata_never_leak_or_get_classified():
    comparisons = []

    class Meta(type):
        def __eq__(cls, other):
            comparisons.append(other)
            raise AssertionError(CANARY)

    class HostileInt(int, metaclass=Meta):
        pass

    class HostileStr(str, metaclass=Meta):
        pass

    binding = source()
    ch, obs = envelope(binding, rank=0)
    for value in (True, HostileInt(200), CANARY, None, 99, 600):
        codec.emit(
            obs,
            codec.Stage.COMPLETION,
            codec.Signal.HEADERS_RECEIVED,
            method=codec.Method.POST,
            status=value,
        )
    codec.emit(obs, codec.Stage.COMPLETION, codec.Signal.UNKNOWN, correlation=CANARY)
    codec.emit(
        obs, codec.Stage.COMPLETION, codec.Signal.UNKNOWN, reason=HostileStr(CANARY)
    )
    codec.emit(obs, HostileStr(CANARY), codec.Signal.UNKNOWN)
    codec.emit(obs, codec.Stage.COMPLETION, codec.Signal.UNKNOWN, status=200)
    codec.emit(
        codec.bind(obs, mode=codec.Mode.RUNTIME_REAL),
        codec.Stage.OPERATION,
        codec.Signal.UNKNOWN,
    )
    assert ch.drain() == ((), 0)
    codec.emit(obs, codec.Stage.COMPLETION, codec.Signal.UNKNOWN)
    rows, dropped = ch.drain()
    result = json.loads(rows[0])
    assert len(rows) == 1 and not dropped
    assert result["seq"] == 1 and result["http_status"] is None
    assert result["installed_oci"] is None and result["mode"] is None
    assert result["utc_epoch_ms"] > 0 and result["elapsed_ms_same_process"] >= 0
    assert not comparisons and CANARY not in "".join(rows)


@pytest.mark.parametrize(
    ("frame", "rank", "valid"),
    [
        (1, None, True),
        (4, None, True),
        (None, 0, True),
        (None, 2, True),
        (None, None, True),
        (0, None, False),
        (5, None, False),
        (None, 3, False),
        (None, True, False),
        (2, 1, False),
    ],
)
def test_authoritative_frame_and_caption_rank_use_distinct_ranges(frame, rank, valid):
    assert codec.Scope(uuid4(), 7, frame=frame, rank=rank).valid() is valid


def test_missing_transport_provenance_never_constructs_calls_or_inherits_real():
    class Opaque:
        def __getattr__(self, _name):
            raise AssertionError(CANARY)

    assert codec.physical_mode(codec.PhysicalSource.FIXTURE, Opaque()) is None
    assert (
        codec.physical_mode(
            codec.PhysicalSource.VERIFIED_DIRECT_TLS, None, release_verified=True
        )
        is None
    )
    mock = httpx.MockTransport(
        lambda _request: (_ for _ in ()).throw(AssertionError(CANARY))
    )
    assert (
        codec.physical_mode(codec.PhysicalSource.FIXTURE, mock)
        is codec.Mode.SYNTHETIC_FIXTURE
    )
    assert (
        codec.physical_mode(
            codec.PhysicalSource.VERIFIED_DIRECT_TLS, mock, release_verified=True
        )
        is None
    )
    ch, obs = envelope(source(), installed_oci=OCI, mode=codec.Mode.RUNTIME_REAL)
    cleared = codec.bind(obs, mode=None)
    assert cleared.mode is None and obs.mode is codec.Mode.RUNTIME_REAL
    codec.emit(cleared, codec.Stage.OPERATION, codec.Signal.UNKNOWN)
    event = json.loads(ch.drain()[0][0])
    assert event["installed_oci"] == OCI and event["mode"] is None


def test_sidecar_rejects_wrong_scope_before_drain_or_decode():
    a, b = source(), source()
    ch, obs = envelope(a)
    codec.emit(
        obs, codec.Stage.ADMISSION, codec.Signal.DENIED, reason=codec.Reason.AUTHORITY
    )
    for mismatch in (
        sidecar.Binding(b.target, b.epoch, SHA),
        sidecar.Binding(a.target, a.epoch + 1, SHA),
        sidecar.Binding(a.target, a.epoch, "9" * 40),
        sidecar.Binding(a.target, a.epoch, SHA, OCI),
    ):
        lane = sidecar.Lane(None, mismatch)
        assert lane.capture(ch) == 0 and lane.pending_summary() == (0, 0, 0)
    rightful = sidecar.Lane(None, sidecar.Binding(a.target, a.epoch, SHA))
    assert rightful.capture(ch) == 1
    assert rightful.capture(ch) == 0 and rightful.pending_summary() == (1, 0, 0)
    unbound, obs = envelope(None)
    codec.emit(obs, codec.Stage.ADMISSION, codec.Signal.UNKNOWN)
    assert rightful.capture(unbound) == 0 and len(unbound.drain()[0]) == 1


def test_decoder_requires_exact_envelope_shaped_metadata_and_same_fingerprint():
    storage = source()
    ch, obs = envelope(storage)
    codec.emit(obs, codec.Stage.ADMISSION, codec.Signal.UNKNOWN)
    raw = ch.drain()[0][0]
    bind = sidecar.Binding(storage.target, storage.epoch, SHA)
    assert sidecar._decode(raw, storage, bind) is not None
    replacements = (
        raw[:-1] + ',"epoch":7}',
        raw[:-1] + ',"secret":"' + CANARY + '"}',
        raw.replace('"epoch":7', '"epoch":6'),
        raw.replace('"operation":"', '"operation":"not-an-id-'),
        raw.replace('"route":"cf_caption"', '"route":"modelscope_ai_ranked"'),
        raw.replace('"mode":null', '"mode":"runtime_real"'),
        raw.replace('"http_status":null', '"http_status":200'),
        raw.replace('"seq":1', '"seq":true'),
        raw + CANARY * 100,
    )
    assert all(
        sidecar._decode(candidate, storage, bind) is None for candidate in replacements
    )


def test_overflow_is_bounded_and_unavailable_sink_never_creates_domain_success():
    storage = source()
    ch, obs = envelope(storage, capacity=2)
    lane = sidecar.Lane(
        None, sidecar.Binding(storage.target, storage.epoch, SHA), capacity=1, batch=1
    )
    for _ in range(20):
        codec.emit(obs, codec.Stage.OPERATION, codec.Signal.UNKNOWN)
    assert lane.capture(ch) == 1
    assert lane.pending_summary() == (1, 0, 19)
    assert asyncio.run(lane.flush_once()) == "sink_unavailable"
    assert lane.pending_summary() == (0, 0, 20)


def test_clock_wall_stamps_are_not_inferred_monotonic_or_domain_times(monkeypatch):
    stamp = 1_800_000_000_000_000_000
    monkeypatch.setattr(codec.time, "time_ns", lambda: stamp)
    clock = iter((1_000_000, 6_000_000, 0))
    monkeypatch.setattr(codec.time, "monotonic_ns", lambda: next(clock))
    ch, obs = envelope(source())
    codec.emit(obs, codec.Stage.OPERATION, codec.Signal.UNKNOWN)
    codec.emit(obs, codec.Stage.EXPIRY, codec.Signal.UNKNOWN)
    rows, dropped = ch.drain()
    a, b = map(json.loads, rows)
    assert not dropped and a["utc_epoch_ms"] == b["utc_epoch_ms"] == stamp // 1_000_000
    assert a["elapsed_ms_same_process"] == 5 and b["elapsed_ms_same_process"] is None
    assert a["session"] == b["session"] and (a["seq"], b["seq"]) == (1, 2)


def test_pinned_inventory_is_not_upgraded_by_foundation():
    import csv
    import hashlib

    path = ROOT / "docs/generation/pilot-observation-scenarios.tsv"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == (
        "5603c59bbe3cc98af5b365e446a79456d8c8377812a69c696f3eeb48814c4001"
    )
    with path.open() as file:
        rows = list(csv.DictReader(file, delimiter="\t"))
    assert len({row["scenario_id"] for row in rows}) == len(rows) == 111
    assert sum(row["severity"] == "critical" for row in rows) == 108
    assert {row["state"] for row in rows} == {"NOT_RUN"}
    assert {row["scenario_id"].split(".")[0] for row in rows} == {
        f"C{index:02}" for index in range(1, 25)
    }
