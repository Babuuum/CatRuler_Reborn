"""Owner-attested Workers Free solely for a controlled CatRuler daily run."""

from datetime import UTC, datetime, timedelta
from hashlib import sha256

from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    ProviderError,
)
from app.core.services.generation.provider_foundation.routes import ROUTES
from app.services.provider_account_billing import normalize_account

DAILY_PAIR = {"text": "cf_glm_flash", "image": "cf_flux_klein"}
OWNER_OBSERVATION_TTL = timedelta(hours=24)
API_ROOT = "https://api.cloudflare.com/client/v4/accounts"


class DailyWorkersFreePolicy:
    def __init__(self, account_id, read_evidence, *, clock=None):
        self._account = normalize_account("cloudflare", account_id)
        self._read_evidence = read_evidence
        self._clock = clock or (lambda: datetime.now(UTC))

    def progress_identity(self):
        return "owner-workers-free:" + sha256(self._account.encode()).hexdigest()

    async def evidence(self):
        try:
            row = await self._read_evidence(self._account)
        except Exception:
            return FreeStatus("blocked", "owner_observation_database_unavailable")
        if row is None or (row.provider, row.account_id) != (
            "cloudflare",
            self._account,
        ):
            return FreeStatus("blocked", "owner_observation_account_unverified")
        if row.dashboard_status != "free" or row.machine_status == "paid":
            return FreeStatus("blocked", "owner_observation_not_free")
        observed = row.dashboard_observed_at
        if (
            not isinstance(observed, datetime)
            or observed.tzinfo is None
            or not timedelta(0) <= self._clock() - observed < OWNER_OBSERVATION_TTL
        ):
            return FreeStatus("blocked", "owner_observation_expired")
        return FreeStatus("available", "owner_observed_workers_free")

    def _bound_config(self, config):
        route = ROUTES.get(config.route_key)
        if (
            route is None
            or route.key != DAILY_PAIR.get(route.modality)
            or route.provider != "cloudflare"
            or not route.enabled
            or config.provider != route.provider
            or config.model != route.model
            or config.url != ""
            or config.extra
        ):
            return None
        try:
            credentials = Credentials(config.api_key, config.account_id)
            if normalize_account("cloudflare", credentials.account_id) != self._account:
                return None
        except (ProviderError, ValueError, TypeError):
            return None
        return route

    async def status(self, config):
        if self._bound_config(config) is None:
            return FreeStatus("blocked", "owner_observation_route_mismatch")
        return await self.evidence()

    async def authorize(self, route):
        if (
            route is not ROUTES.get(route.key)
            or route.key != DAILY_PAIR.get(route.modality)
            or route.provider != "cloudflare"
            or not (await self.evidence()).allowed
        ):
            raise ProviderError("Owner Workers Free authorization unavailable")

    def matches_request(self, config, request):
        from httpx import URL

        route = self._bound_config(config)
        return bool(
            route
            and request.method == "POST"
            and request.url
            == URL(f"{API_ROOT}/{config.account_id}/ai/run/{route.model}")
            and request.headers.get("Authorization") == f"Bearer {config.api_key}"
        )
