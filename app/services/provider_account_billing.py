"""Private billing evidence only; never authorizes or invokes a provider."""

import re
from datetime import UTC, datetime

CLOUDFLARE_DIAGNOSTIC_ROUTES = frozenset({"cf_flux_klein", "cf_glm_flash"})
DASHBOARD_STATES = frozenset({"free", "paid", "unknown"})


def normalize_account(provider: str, value: str) -> str:
    if provider != "cloudflare" or not isinstance(value, str):
        raise ValueError("invalid_account")
    normalized = value.strip().lower()
    if not re.fullmatch(r"[a-f0-9]{32}", normalized):
        raise ValueError("invalid_account")
    return normalized


def summarize(row, provider, account_id, route, now):
    if provider != "cloudflare" or route not in CLOUDFLARE_DIAGNOSTIC_ROUTES:
        return "unsupported_route"
    if row is None:
        return "account_evidence_missing"
    if (row.provider, row.account_id) != (provider, account_id):
        return "account_evidence_mismatch"
    if row.dashboard_status == "paid" or row.machine_status == "paid":
        return "paid_evidence"
    if not row.zero_cost_guaranteed or row.machine_status != "free":
        return "machine_proof_missing"
    if row.machine_source != "official_provider_billing":
        return "machine_proof_unverified"
    if (
        row.machine_verified_at is None
        or row.machine_expires_at is None
        or row.machine_verified_at.tzinfo is None
        or row.machine_expires_at.tzinfo is None
        or not row.machine_verified_at <= now < row.machine_expires_at
    ):
        return "machine_proof_stale"
    # This schema is not an authorization source. No official affirmative
    # Workers Free verifier exists in the application today.
    return "programmatic_verifier_not_implemented"


async def diagnose(repo, provider, configured_account, route):
    try:
        account = normalize_account(provider, configured_account)
    except ValueError:
        reason = "invalid_account"
    else:
        if route not in CLOUDFLARE_DIAGNOSTIC_ROUTES:
            reason = "unsupported_route"
        else:
            try:
                row = await repo.get(provider, account)
                reason = summarize(row, provider, account, route, datetime.now(UTC))
            except Exception:
                reason = "database_unavailable"
    return {"dispatch_allowed": False, "reason": reason}


async def record_dashboard(repo, provider, configured_account, status):
    if status not in DASHBOARD_STATES:
        return {"dispatch_allowed": False, "reason": "invalid_dashboard_observation"}
    try:
        account = normalize_account(provider, configured_account)
    except ValueError:
        return {"dispatch_allowed": False, "reason": "invalid_account"}
    saved = await repo.record_dashboard(provider, account, status)
    return {
        "dispatch_allowed": False,
        "reason": "dashboard_observation_recorded" if saved else "stale_observation",
    }
