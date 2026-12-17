"""Server-owned composition policy, deliberately no configurable allow switch.

DB enablement selects a candidate; it cannot establish a no-billing entitlement.
Do not replace this with a plan boolean, subscription absence, or quota estimate.
"""

from app.core.services.generation.free_only import FreeStatus

from .adapters import Credentials, ProviderError


class FoundationFreePolicy:
    @staticmethod
    def status(config) -> FreeStatus:
        if not config.api_key:
            return FreeStatus("unknown", "missing_credential")
        try:
            Credentials(config.api_key, config.account_id)
        except ProviderError:
            return FreeStatus("unknown", "credential_invalid")
        if config.provider == "cloudflare" and not config.account_id:
            return FreeStatus("unknown", "account_identifier_required")
        if config.provider == "kandinsky":
            return FreeStatus("unknown", "verified_contract_and_decoder_missing")
        return FreeStatus("unknown", "no_verified_zero_cost_policy")

    async def authorize(self, route) -> None:
        # None of the supported providers has validated positive free-billing
        # proof here. Keep this final gate even if a preflight is bypassed.
        raise ProviderError("Verified free billing proof unavailable")
