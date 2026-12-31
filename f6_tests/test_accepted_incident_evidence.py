"""Forensic input never turns a nonexact receipt into a successful publication."""

from datetime import UTC, datetime, timedelta

import pytest

from app.publication_queue.runtime import RuntimeDeniedError
from f6_tests.test_marked_stock_scheduler import stock_spec
from tools.catruler_queue_archive_accepted import verify_evidence


@pytest.fixture
def evidence_pair():
    spec = stock_spec(datetime.now(UTC) + timedelta(minutes=30))
    evidence = dict(
        occurrence=str(spec.occurrence),
        group=spec.group,
        post_id=91,
        caption_hash="a" * 64,
        provider_post_date=1234567,
        saved_refs=[[10, 100 + n] for n in range(4)],
        observed_refs=[[-spec.group, 500 + n] for n in range(4)],
    )
    return spec, evidence


def test_forensic_remap_is_bound_and_ordered(evidence_pair):
    spec, evidence = evidence_pair
    expected, observed, digest = verify_evidence(spec, evidence)
    assert expected == [10, 100, 10, 101, 10, 102, 10, 103]
    assert observed == [
        -spec.group,
        500,
        -spec.group,
        501,
        -spec.group,
        502,
        -spec.group,
        503,
    ]
    assert len(digest) == 64
    changed = evidence | dict(observed_refs=evidence["observed_refs"][::-1])
    assert verify_evidence(spec, changed)[2] != digest


@pytest.mark.parametrize(
    "patch",
    [
        dict(occurrence="wrong"),
        dict(group=True),
        dict(post_id=True),
        dict(post_id=0),
        dict(caption_hash="not-a-digest"),
        dict(provider_post_date=0),
        dict(observed_refs=[[1, 1]] * 4),
        dict(observed_refs=[[1, n] for n in range(4)]),
        dict(observed_refs=[[False, n + 1] for n in range(4)]),
        dict(saved_refs=[[1, n + 1] for n in range(3)]),
        dict(saved_refs=[[1, 2**63 + n] for n in range(4)]),
        dict(extra="unexpected"),
    ],
)
def test_forensic_rejects_malformed_or_wrong_scope(evidence_pair, patch):
    spec, evidence = evidence_pair
    with pytest.raises(RuntimeDeniedError):
        verify_evidence(spec, evidence | patch)


def test_forensic_rejects_exact_result(evidence_pair):
    spec, evidence = evidence_pair
    with pytest.raises(RuntimeDeniedError):
        verify_evidence(spec, evidence | dict(observed_refs=evidence["saved_refs"]))
