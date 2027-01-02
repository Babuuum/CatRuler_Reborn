"""New album-only recovery variant; actual bound transport, no live provider."""

import pytest

from app.publication_queue import vk_diagnostics as diag
from app.publication_queue.vk_contract import Outcome, Reason
from f6_tests.test_vk_temp_blank_v5 import _CANARY, Composed


@pytest.mark.asyncio
async def test_album_blank_exact_route_fresh_grant_and_owned_wire():
    f = Composed(["blank", "valid"], album=True)
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.OK
    assert [x[0] for x in f.calls] == ["grant", "upload", "grant", "upload", "save"]
    assert [x[2] for x in f.calls] == [0, 1, 0, 2, 0]
    raw = f.capsules[0]
    assert raw[197:206] == bytes((1, 31, 1, 23, 2, 1, 1, 0, 5))
    assert _CANARY.encode() not in raw
    for offset, value in ((200, 7), (205, 4), (198, 30), (204, 1)):
        bad = bytearray(raw)
        bad[offset] = value
        assert not diag.valid_blank_capsule(
            bytes(bad),
            f.lease,
            1,
            1,
            occurrence=f.collector.occurrence,
            invocation=f.collector.run,
        )
    await f.bound.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "album_missing",
        "album_wrong",
        "group_wrong",
        "album_string",
        "group_bool",
        "album_legacy_shape",
        "blank_extra",
        "empty_array",
        "allow",
        "auth",
        "read_failure",
        "response_close",
        "owned_close",
    ],
)
async def test_album_blank_invalid_variant_does_not_retry(mode):
    f = Composed([mode], album=True)
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.outcome is Outcome.UNKNOWN
    assert f.grants == 1
    assert not f.authority.take_blank(f.lease, f.pending, decision=5)
    assert not any(x[0] == "save" for x in f.calls)
    await f.bound.aclose()


@pytest.mark.asyncio
async def test_album_blank_max_three_distinct_grants():
    f = Composed(["blank", "blank", "blank"], album=True)
    with diag.collect(f.collector):
        result = await f.adapter.save(1)
    assert result.reason is Reason.TEMP_BLANK
    assert f.grants == 3
    assert [x[0] for x in f.calls] == ["grant", "upload"] * 3
    assert f.authority.take_blank(f.lease, f.pending, decision=5)
    assert not f.authority.take_blank(f.lease, f.pending, decision=5)
    await f.bound.aclose()
