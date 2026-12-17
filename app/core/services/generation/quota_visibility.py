"""Read-only observations. Never imported by the dispatch authorization guard.

Adapters are explicitly injected; the default performs no network I/O. Normalized
snapshots are also the contract for offline provider doubles/operator reports.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field


class QuotaObservation(BaseModel):
    classification: Literal["EXACT", "ESTIMATED", "UNKNOWN"] = "UNKNOWN"
    units: str = "generations"
    scope: Literal["account", "provider", "model"] | None = None
    shared: bool = True
    as_of: datetime | None = None
    provenance: list[str] = []
    reason: str
    remaining: int | None = None
    remaining_min: int | None = None
    remaining_max: int | None = None
    balance: Decimal | None = None
    balance_units: str | None = None
    balance_source: str | None = None
    reset_at: datetime | None = None
    approximate: bool = False
    access: Literal["operator", "restricted"] = "operator"

    def redacted(self):
        # Do not leak exhaustion, money, inferred request counts or reset snapshots.
        return QuotaObservation(
            classification=self.classification,
            units=self.units,
            scope=self.scope,
            shared=self.shared,
            as_of=self.as_of,
            provenance=self.provenance,
            reason="shared_counters_restricted",
            approximate=self.approximate,
            access="restricted",
        )


class QuotaSnapshot(BaseModel):
    """Trusted adapter output, never request input or dispatch authorization.

    Cost bounds are USD per completed generation (all cost components included),
    not token rates. Observed bounds describe past work only, never guarantees.
    Scope is the pool, even when a cost belongs to one canonical model.
    Cost billing source and pool scope must match the balance explicitly; costs
    also identify the canonical model and completed generation unit separately.
    """

    model_config = ConfigDict(extra="forbid")
    provider: str
    model: str
    as_of: datetime
    scope: Literal["account", "provider", "model"] | None = None
    provenance: list[str] = []
    reason: str | None = None
    remaining: int | None = Field(default=None, strict=True)
    balance: Decimal | None = None
    balance_source: (
        Literal[
            "account_total_paid_plus_quest",
            "account_paid",
            "key_remaining_budget",
            "hf_included_granted",
            "hf_purchased",
        ]
        | None
    ) = None
    cost_billing_source: str | None = None
    cost_scope: Literal["account", "provider", "model"] | None = None
    generation_unit: Literal["generate.image", "generate.text"] | None = None
    cost_generation_unit: Literal["generate.image", "generate.text"] | None = None
    cost_canonical_model: str | None = None
    cost_min: Decimal | None = None
    cost_max: Decimal | None = None
    cost_basis: Literal["documented_generation", "observed_generation"] | None = None
    canonical_model: str | None = None
    reset_at: datetime | None = None
    reset_documented: bool = False
    verified_zero_gpu: bool = False


def unknown(reason, **kwargs):
    return QuotaObservation(reason=reason, **kwargs)


def evaluate(config, snapshot: QuotaSnapshot | None, *, now=None):
    if snapshot is None:
        reasons = {
            "hugging_face": "documented_credits_client_not_dependency",
            "hugging_face_spaces": "hardware_and_accessible_counter_unverified",
            "cloudflare": "provider_not_connected",
            "kandinsky": "provider_not_connected",
        }
        return unknown(reasons.get(config.provider, "metadata_not_collected"))
    base = dict(
        as_of=snapshot.as_of, provenance=snapshot.provenance, scope=snapshot.scope
    )
    now = now or datetime.now(UTC)
    if snapshot.provider != config.provider or snapshot.model != config.model:
        return unknown("catalog_model_not_mapped", **base)
    if (
        snapshot.as_of.tzinfo is None
        or not -2 <= (now - snapshot.as_of).total_seconds() <= 60
    ):
        return unknown("metadata_stale", **base)
    if snapshot.scope is None:
        return unknown("scope_missing", **base)
    if not snapshot.provenance:
        return unknown("provenance_missing", **base)
    if snapshot.reason:
        return unknown(snapshot.reason, **base)
    if snapshot.reset_at is not None and (
        not snapshot.reset_documented
        or snapshot.reset_at.tzinfo is None
        or snapshot.reset_at <= now
    ):
        return unknown("reset_unverified_or_expired", **base)
    if snapshot.remaining is not None:
        valid_provider = (
            config.provider == "open_router"
            and config.model.endswith(":free")
            and snapshot.scope == "account"
        ) or (config.provider == "hugging_face_spaces" and snapshot.verified_zero_gpu)
        if (
            not valid_provider
            or (
                not isinstance(snapshot.remaining, int)
                or isinstance(snapshot.remaining, bool)
            )
            or snapshot.remaining < 0
        ):
            return unknown("counter_unverified", **base)
        return QuotaObservation(
            classification="EXACT",
            reason="shared_authenticated_counter",
            units=(
                "gpu_seconds"
                if config.provider == "hugging_face_spaces"
                else "requests"
            ),
            remaining=snapshot.remaining,
            reset_at=snapshot.reset_at,
            **base,
        )
    # HF money is shared across products and does not resolve generation counts.
    if config.provider in {"hugging_face", "hugging_face_spaces"}:
        return unknown("shared_credits_do_not_resolve_generation_quota", **base)
    if config.provider != "pollen":
        return unknown("provider_not_connected", **base)
    if not snapshot.canonical_model:
        return unknown("catalog_model_not_mapped", **base)
    if snapshot.balance_source is None:
        return unknown("balance_scope_unresolved", **base)
    if snapshot.balance_source == "key_remaining_budget":
        return unknown("key_budget_does_not_resolve_wallet_balance", **base)
    if snapshot.scope != "account":
        return unknown("balance_scope_unresolved", **base)
    if snapshot.balance_source not in {
        "account_total_paid_plus_quest",
        "account_paid",
        "key_remaining_budget",
    }:
        return unknown("balance_scope_unresolved", **base)
    if (
        snapshot.cost_billing_source != snapshot.balance_source
        or snapshot.cost_scope != snapshot.scope
        or snapshot.cost_canonical_model != snapshot.canonical_model
        or snapshot.generation_unit is None
        or snapshot.cost_generation_unit != snapshot.generation_unit
    ):
        return unknown("cost_billing_scope_or_generation_mismatch", **base)
    try:
        balance, low, high = snapshot.balance, snapshot.cost_min, snapshot.cost_max
        if balance is None or not balance.is_finite() or balance < 0:
            return unknown("balance_missing_or_invalid", **base)
        if (
            low is None
            or high is None
            or not low.is_finite()
            or not high.is_finite()
            or low <= 0
            or high < low
            or snapshot.cost_basis is None
        ):
            return unknown("generation_unit_cost_missing_or_ambiguous", **base)
        # Integer ratios avoid rounding across an integer boundary in the
        # ambient Decimal context, even for very small costs or large balances.
        numerator, denominator = balance.as_integer_ratio()
        high_num, high_den = high.as_integer_ratio()
        low_num, low_den = low.as_integer_ratio()
        floor = numerator * high_den // (denominator * high_num)
        ceiling = numerator * low_den // (denominator * low_num)
    except (InvalidOperation, ValueError, OverflowError):
        return unknown("generation_unit_cost_missing_or_ambiguous", **base)
    return QuotaObservation(
        classification="ESTIMATED",
        approximate=True,
        reason="approximate_shared_balance_divided_by_unit_cost_not_dispatch_permission",
        remaining_min=floor,
        remaining_max=ceiling,
        balance=balance,
        balance_units="USD",
        balance_source=snapshot.balance_source,
        **base,
    )


class OpenRouterQuotaAdapter:
    """Documented GET /key; independent of monetary cap or dispatch eligibility.

    https://openrouter.ai/docs/api/reference/limits
    Client must be explicitly supplied (MockTransport in offline tests).
    """

    async def read(self, config, client):
        if not config.api_key:
            return None
        now = datetime.now(UTC)
        base = dict(
            provider=config.provider,
            model=config.model,
            as_of=now,
            scope="account",
            provenance=["openrouter:GET /api/v1/key:free_model_daily_requests"],
        )
        try:
            response = await client.get(
                "https://openrouter.ai/api/v1/key",
                headers={
                    "Authorization": f"Bearer {config.api_key}",
                    "Cache-Control": "no-cache",
                },
                timeout=httpx.Timeout(30, connect=5),
            )
            if response.status_code in (401, 403):
                return QuotaSnapshot(reason="metadata_permission_denied", **base)
            response.raise_for_status()
            from app.core.services.generation.free_only import FreeOnlyGuard

            if not FreeOnlyGuard._fresh(response):
                return QuotaSnapshot(reason="metadata_stale", **base)
            counter = response.json()["data"]["free_model_daily_requests"]
            remaining, used, limit = (
                counter[k] for k in ("remaining", "used", "limit")
            )
            if any(
                not isinstance(x, int) or isinstance(x, bool) or x < 0
                for x in (remaining, used, limit)
            ) or remaining != max(0, limit - used):
                return QuotaSnapshot(reason="invalid_counter", **base)
            return QuotaSnapshot(
                remaining=remaining,
                reset_documented=True,
                reset_at=(now + timedelta(days=1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                ),
                **base,
            )
        except Exception:
            return QuotaSnapshot(reason="metadata_read_failed", **base)


class QuotaVisibility:
    def __init__(self, snapshots=()):
        self._snapshots = {(s.provider, s.model): s for s in snapshots}

    def observe(self, config):
        return evaluate(config, self._snapshots.get((config.provider, config.model)))


class PollinationsQuotaAdapter:
    """Documented read-only account balance and authenticated canonical catalog.

    https://gen.pollinations.ai/docs/tag/account
    https://gen.pollinations.ai/docs/tag/models
    No public median-cost inference. A generation-cost resolver is injected only
    when a documented full-generation price or actual key usage is understood.
    Raw token prices alone do not resolve a generation price. The documented
    usage schema has no success/completion indicator; automatic observations
    therefore remain UNKNOWN rather than treating billed failures as samples.
    """

    async def read(self, config, client, *, cost_resolver=None):
        if not config.api_key:
            return None
        base = dict(
            provider=config.provider,
            model=config.model,
            as_of=datetime.now(UTC),
            scope="account",
            provenance=[
                "pollinations:GET /account/balance",
                "pollinations:GET /models",
                "pollinations:GET /account/key/usage",
            ],
        )
        try:
            responses = []
            for path in ("/account/balance", "/models", "/account/key/usage"):
                response = await client.get(
                    "https://gen.pollinations.ai" + path,
                    headers={
                        "Authorization": f"Bearer {config.api_key}",
                        "Cache-Control": "no-cache",
                    },
                    timeout=httpx.Timeout(30, connect=5),
                )
                if response.status_code in (401, 403):
                    return QuotaSnapshot(reason="metadata_permission_denied", **base)
                response.raise_for_status()
                from app.core.services.generation.free_only import FreeOnlyGuard

                if not FreeOnlyGuard._fresh(response):
                    return QuotaSnapshot(reason="metadata_stale", **base)
                responses.append(response.json())
            balance, catalog, usage = responses
            # Only the explicit account breakdown proves wallet scope. Bare
            # balance may be an unconstrained budget and is never called a wallet.
            account = balance.get("accountBalance")
            if not isinstance(account, dict):
                return QuotaSnapshot(reason="balance_scope_unresolved", **base)
            matches = [
                entry
                for entry in catalog
                if config.model == entry.get("name")
                or config.model in entry.get("aliases", [])
            ]
            if len(matches) != 1:
                return QuotaSnapshot(reason="catalog_model_not_mapped", **base)
            entry = matches[0]
            if not entry.get("name"):
                return QuotaSnapshot(reason="catalog_model_not_mapped", **base)
            # Use paid only as a conservative common pool. Quest eligibility and
            # key spending permissions do not follow from a wallet balance.
            values = dict(
                balance=account.get("paid"),
                balance_source="account_paid",
                canonical_model=entry["name"],
                generation_unit="generate.image",
            )
            if cost_resolver is not None:
                values.update(cost_resolver(entry))
            else:
                # /account/key/usage is scoped to the calling token. Do not mix
                # Quest (tier) with the paid wallet or infer success from cost.
                if (
                    not isinstance(usage, dict)
                    or not isinstance(usage.get("usage"), list)
                    or not isinstance(usage.get("count"), int)
                    or isinstance(usage.get("count"), bool)
                    or usage["count"] != len(usage["usage"])
                    or any(not isinstance(row, dict) for row in usage["usage"])
                ):
                    return QuotaSnapshot(reason="usage_response_malformed", **base)
                matching = [
                    row
                    for row in usage["usage"]
                    if row.get("model") == entry["name"]
                    and row.get("type") == "generate.image"
                    and row.get("meter_source") == "pack"
                ]
                values["reason"] = (
                    "usage_success_completion_and_comparable_generation_units_undocumented"
                    if matching
                    else "paid_canonical_image_usage_missing"
                )
            return QuotaSnapshot(**values, **base)
        except Exception:
            return QuotaSnapshot(reason="metadata_read_failed", **base)
