import asyncio
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.services.generation.free_only import FreeOnlyGuard
from app.services.provider_account_billing import (
    diagnose,
    normalize_account,
    record_dashboard,
)
from tools import provider_account_billing as cli

ACCOUNT = "a" * 32
NOW = datetime.now(UTC)


def evidence(**changes):
    return SimpleNamespace(
        **{
            "provider": "cloudflare",
            "account_id": ACCOUNT,
            "dashboard_status": "free",
            "machine_status": "free",
            "machine_source": "official_provider_billing",
            "machine_verified_at": NOW - timedelta(seconds=20),
            "machine_expires_at": NOW + timedelta(hours=1),
            "zero_cost_guaranteed": True,
        }
        | changes
    )


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        (None, "account_evidence_missing"),
        (evidence(account_id="b" * 32), "account_evidence_mismatch"),
        (evidence(dashboard_status="paid"), "paid_evidence"),
        (evidence(machine_status="paid"), "paid_evidence"),
        (
            evidence(machine_status="unknown", zero_cost_guaranteed=False),
            "machine_proof_missing",
        ),
        (
            evidence(machine_status="unverified", zero_cost_guaranteed=False),
            "machine_proof_missing",
        ),
        (evidence(machine_source="copied-from-dashboard"), "machine_proof_unverified"),
        (
            evidence(machine_expires_at=NOW - timedelta(seconds=1)),
            "machine_proof_stale",
        ),
        (
            evidence(machine_verified_at=NOW + timedelta(seconds=100)),
            "machine_proof_stale",
        ),
        (evidence(), "programmatic_verifier_not_implemented"),
    ],
)
def test_account_evidence_is_never_dispatch_authority(row, reason):
    repo = SimpleNamespace(get=AsyncMock(return_value=row))
    result = asyncio.run(diagnose(repo, "cloudflare", ACCOUNT, "cf_flux_klein"))
    assert result == {"dispatch_allowed": False, "reason": reason}
    repo.get.assert_awaited_once_with("cloudflare", ACCOUNT)


def test_invalid_account_unknown_route_and_unavailable_database():
    repo = SimpleNamespace(get=AsyncMock(side_effect=RuntimeError(ACCOUNT)))
    assert normalize_account("cloudflare", ACCOUNT.upper()) == ACCOUNT
    assert (
        asyncio.run(diagnose(repo, "cloudflare", "a" * 16, "cf_flux_klein"))["reason"]
        == "invalid_account"
    )
    assert (
        asyncio.run(diagnose(repo, "cloudflare", ACCOUNT, "arbitrary"))["reason"]
        == "unsupported_route"
    )
    repo.get.assert_not_awaited()
    assert asyncio.run(diagnose(repo, "cloudflare", ACCOUNT, "cf_glm_flash")) == {
        "dispatch_allowed": False,
        "reason": "database_unavailable",
    }


def test_dashboard_only_never_mints_machine_proof():
    repo = SimpleNamespace(record_dashboard=AsyncMock(return_value=True))
    result = asyncio.run(record_dashboard(repo, "cloudflare", ACCOUNT, "free"))
    repo.record_dashboard.assert_awaited_once_with("cloudflare", ACCOUNT, "free")
    assert result == {
        "dispatch_allowed": False,
        "reason": "dashboard_observation_recorded",
    }


def test_existing_dispatch_guard_does_not_make_cloudflare_requests():
    client = SimpleNamespace(get=AsyncMock(), post=AsyncMock())
    result = asyncio.run(
        FreeOnlyGuard().check(SimpleNamespace(provider="cloudflare"), client)
    )
    assert not result.allowed
    client.get.assert_not_awaited()
    client.post.assert_not_awaited()


def test_cli_redacts_internal_errors(monkeypatch, capsys):
    monkeypatch.setattr(cli, "run", AsyncMock(side_effect=RuntimeError(ACCOUNT)))
    assert cli.main(["status", "--route", "cf_flux_klein"]) == 2
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {
        "dispatch_allowed": False,
        "reason": "database_unavailable",
    }
    assert ACCOUNT not in captured.out + captured.err


def test_cli_readable_status_exit_zero_does_not_allow_dispatch(monkeypatch, capsys):
    denied = {
        "dispatch_allowed": False,
        "reason": "programmatic_verifier_not_implemented",
    }
    monkeypatch.setattr(cli, "run", AsyncMock(return_value=denied))
    assert cli.main(["status", "--route", "cf_flux_klein"]) == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out) == denied
    assert captured.err == ""
