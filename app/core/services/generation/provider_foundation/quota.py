"""Informational quota only; deliberately contains no dispatch authorization."""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal

from app.core.services.generation.quota_visibility import QuotaObservation

WORKERS_FREE_DAILY_NEURONS = 10_000


def next_workers_reset(now: datetime) -> datetime:
    """One reset for the entire account across models, at 00:00 UTC."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("Timezone-aware time required")
    return now.astimezone(UTC).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) + timedelta(days=1)


def estimate_neurons() -> None:
    """Unavailable until a documented rate and comparable workload units exist.

    Never divide dollars by Neurons or treat tokens/images/steps as interchangeable.
    This function cannot authorize dispatch, even with unused account budget.
    """
    return None


# This evidence is composed by trusted operator code, never a user API payload.
# Only account-wide provider-reported daily usage is comparable to the allowance.
@dataclass(frozen=True)
class WorkersUsageEvidence:
    as_of: datetime
    used_neurons: int = field(repr=False)
    source: Literal["operator_account_usage_report"] = "operator_account_usage_report"
    scope: Literal["account_daily_neurons"] = "account_daily_neurons"


def workers_account_estimate(
    evidence: WorkersUsageEvidence | None = None, *, now: datetime | None = None
) -> QuotaObservation:
    """Advisory upper bound; concurrent account consumers make the lower bound 0.

    Never accept local request accounting, money, per-model usage, or a plan flag.
    No account metadata/inference HTTP occurs and no billing permission is returned.
    """
    now = now or datetime.now(UTC)
    reset = next_workers_reset(now)
    unknown = QuotaObservation(
        units="neurons",
        scope="account",
        reason="account_usage_evidence_unverified",
        reset_at=reset,
    )
    if evidence is None:
        return unknown
    if (
        evidence.source != "operator_account_usage_report"
        or evidence.scope != "account_daily_neurons"
        or type(evidence.used_neurons) not in (int,)
        or evidence.used_neurons < 0
        or not isinstance(evidence.as_of, datetime)
        or evidence.as_of.tzinfo is None
        or evidence.as_of.utcoffset() is None
        or not 0 <= (now - evidence.as_of).total_seconds() <= 60
        or evidence.as_of.astimezone(UTC).date() != now.astimezone(UTC).date()
    ):
        return unknown
    return QuotaObservation(
        classification="ESTIMATED",
        units="neurons",
        scope="account",
        shared=True,
        as_of=evidence.as_of,
        provenance=["operator_account_usage_report"],
        reason="advisory_usage_upper_bound_not_billing_authorization",
        remaining_min=0,
        remaining_max=max(0, WORKERS_FREE_DAILY_NEURONS - evidence.used_neurons),
        reset_at=reset,
        approximate=True,
    )
