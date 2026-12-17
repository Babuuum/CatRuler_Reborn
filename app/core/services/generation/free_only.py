"""Fail-closed provider policy, independent of application/user quotas."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import parsedate_to_datetime


@dataclass(frozen=True)
class FreeStatus:
    status: str
    reason: str
    remaining: int | None = None
    reset_at: str | None = None

    def public(self):
        """Keep counter-dependent outcomes indistinguishable for shared pools.

        Only reasons established independently of counters are safe to expose.
        Unknown future reasons fail closed here, without changing dispatch.
        """
        safe = {
            "no_verified_zero_cost_policy",
            "potential_billing",
            "missing_credential",
            "credential_not_hard_zero",
        }
        if self.reason in safe:
            return FreeStatus(self.status, self.reason)
        return FreeStatus("unknown", "zero_cap_live_readiness_unverified")

    @property
    def allowed(self):
        return self.status == "available"


class FreeOnlyGuard:
    """No cached approvals: revalidate immediately before each dispatch.

    OpenRouter metadata requires an explicit :free entry and zero USD key cap.
    Zero-cap inference readiness has no explicit guarantee; it stays unknown.
    Other providers lack a verified hard-zero-cost credential policy here.
    """

    @staticmethod
    def _fresh(response):
        try:
            date = parsedate_to_datetime(response.headers["Date"])
            age = int(response.headers.get("Age", "0"))
            now = datetime.now(UTC)
            elapsed = (now - date).total_seconds()
            return (
                date.tzinfo is not None
                and age == 0
                and -2 <= elapsed <= 10
                and date.astimezone(UTC).date() == now.date()
            )
        except (KeyError, ValueError, TypeError):
            return False

    async def check(self, config, client) -> FreeStatus:
        if config.provider != "open_router":
            return FreeStatus("unsupported", "no_verified_zero_cost_policy")
        if (
            config.url != "https://openrouter.ai/api/v1/chat/completions"
            or not config.model.endswith(":free")
            or config.extra
        ):
            return FreeStatus("blocked", "potential_billing")
        if not config.api_key:
            return FreeStatus("unknown", "missing_credential")
        started = datetime.now(UTC)
        try:
            headers = {
                "Authorization": f"Bearer {config.api_key}",
                "Cache-Control": "no-cache",
            }
            key = await client.get("https://openrouter.ai/api/v1/key", headers=headers)
            key.raise_for_status()
            if not self._fresh(key):
                return FreeStatus("stale", "metadata_freshness_unverified")
            data = key.json()["data"]
            # Monetary cap is NOT a free-request balance.
            if type(data.get("limit")) not in (int, float) or data["limit"] != 0:
                return FreeStatus("blocked", "credential_not_hard_zero")
            counter = data["free_model_daily_requests"]
            remaining, used, limit = (
                counter[k] for k in ("remaining", "used", "limit")
            )
            if any(
                type(x) not in (int,) or x < 0 for x in (remaining, used, limit)
            ) or remaining != max(0, limit - used):
                return FreeStatus("unknown", "invalid_counter")
            reset = (started + timedelta(days=1)).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
            now = datetime.now(UTC)
            if (now - started).total_seconds() > 10 or now >= reset:
                return FreeStatus("stale", "check_expired")
            if remaining == 0:
                return FreeStatus(
                    "exhausted", "free_request_limit", 0, reset.isoformat()
                )
            models = await client.get(
                "https://openrouter.ai/api/v1/models",
                headers={"Cache-Control": "no-cache"},
            )
            models.raise_for_status()
            if not self._fresh(models):
                return FreeStatus("stale", "metadata_freshness_unverified")
            model = next(m for m in models.json()["data"] if m["id"] == config.model)
            pricing = model["pricing"]
            if not {"prompt", "completion"} <= pricing.keys() or any(
                not Decimal(str(v)).is_finite() or Decimal(str(v)) != 0
                for v in pricing.values()
            ):
                return FreeStatus("blocked", "model_not_zero_cost")
            now = datetime.now(UTC)
            if (now - started).total_seconds() > 10 or now >= reset:
                return FreeStatus("stale", "check_expired")
            return FreeStatus(
                "unknown",
                "zero_cap_live_readiness_unverified",
                remaining,
                reset.isoformat(),
            )
        except Exception:
            # Never include provider bodies, URLs, credentials or exception strings.
            return FreeStatus("unknown", "verification_failed")
