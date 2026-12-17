from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import formatdate
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.core.services.generation.free_only import FreeOnlyGuard
from app.core.services.generation.post_generator import (
    APIConfig,
    FreeOnlyDenied,
    PostGenerator,
)
from app.core.services.generation.quota_visibility import (
    OpenRouterQuotaAdapter,
    PollinationsQuotaAdapter,
    QuotaSnapshot,
    QuotaVisibility,
    evaluate,
)
from tools.quota_report import report

CONFIG = APIConfig("https://gen.pollinations.ai/image/", "SYNTHETIC", "flux", "pollen")


def snapshot(**changes):
    values = dict(
        provider="pollen",
        model="flux",
        as_of=datetime.now(UTC),
        scope="account",
        provenance=[
            "pollinations:authenticated_account_paid",
            "pollinations:observed_key_usage",
        ],
        balance="10",
        balance_source="account_paid",
        canonical_model="black-forest-labs/flux",
        cost_billing_source="account_paid",
        cost_scope="account",
        generation_unit="generate.image",
        cost_generation_unit="generate.image",
        cost_canonical_model="black-forest-labs/flux",
        cost_min="0.2",
        cost_max="0.4",
        cost_basis="observed_generation",
    )
    values.update(changes)
    return QuotaSnapshot(**values)


def test_estimate_and_full_redaction():
    quota = evaluate(CONFIG, snapshot())
    assert quota.classification == "ESTIMATED" and quota.approximate
    assert (quota.remaining_min, quota.remaining_max) == (25, 50)
    assert quota.scope == "account" and quota.shared and quota.reset_at is None
    public = quota.redacted()
    assert public.classification == "ESTIMATED"
    for key in (
        "remaining",
        "remaining_min",
        "remaining_max",
        "balance",
        "balance_source",
        "reset_at",
    ):
        assert getattr(public, key) is None
    assert public.reason == "shared_counters_restricted"


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"balance": None}, "balance_missing_or_invalid"),
        ({"cost_min": 0}, "generation_unit_cost_missing_or_ambiguous"),
        ({"cost_max": None}, "generation_unit_cost_missing_or_ambiguous"),
        ({"cost_min": "-1"}, "generation_unit_cost_missing_or_ambiguous"),
        (
            {"cost_min": "2", "cost_max": "1"},
            "generation_unit_cost_missing_or_ambiguous",
        ),
        ({"cost_basis": None}, "generation_unit_cost_missing_or_ambiguous"),
        ({"canonical_model": None}, "catalog_model_not_mapped"),
        ({"scope": None}, "scope_missing"),
        ({"provenance": []}, "provenance_missing"),
        ({"balance_source": None}, "balance_scope_unresolved"),
        (
            {"balance_source": "key_remaining_budget"},
            "key_budget_does_not_resolve_wallet_balance",
        ),
        ({"scope": "model"}, "balance_scope_unresolved"),
        ({"as_of": datetime.now(UTC) - timedelta(minutes=5)}, "metadata_stale"),
        ({"as_of": datetime.now()}, "metadata_stale"),
        ({"reason": "metadata_permission_denied"}, "metadata_permission_denied"),
        (
            {"reset_at": datetime.now(UTC) + timedelta(days=1)},
            "reset_unverified_or_expired",
        ),
    ],
)
def test_unestimable_is_unknown_never_zero(changes, reason):
    quota = evaluate(CONFIG, snapshot(**changes))
    assert quota.classification == "UNKNOWN" and quota.reason == reason
    assert quota.remaining is quota.remaining_min is quota.remaining_max is None


def test_nonfinite_and_zero_wallet():
    # Pydantic rejects nonfinite decimals before evaluation.
    from pydantic import ValidationError

    for value in ("NaN", "Infinity", "-Infinity"):
        with pytest.raises(ValidationError):
            snapshot(cost_min=value)
    quota = evaluate(CONFIG, snapshot(balance=0))
    assert quota.classification == "ESTIMATED" and quota.remaining_min == 0


@pytest.mark.parametrize(
    "provider", ["hugging_face", "hugging_face_spaces", "cloudflare", "kandinsky"]
)
def test_no_invented_provider_quota(provider):
    config = SimpleNamespace(provider=provider, model="x")
    assert evaluate(config, None).classification == "UNKNOWN"
    quota = evaluate(config, snapshot(provider=provider, model="x"))
    assert quota.classification == "UNKNOWN" and quota.remaining_min is None


@pytest.mark.asyncio
@pytest.mark.parametrize("cap", [0, 20, None])
async def test_openrouter_counter_independent_of_money_and_dispatch(cap):
    config = APIConfig(
        "https://openrouter.ai/api/v1/chat/completions",
        "SYNTHETIC",
        "x:free",
        "open_router",
    )
    requests = []

    def respond(request):
        requests.append(request)
        assert request.method == "GET" and request.url.path == "/api/v1/key"
        assert request.extensions["timeout"]["connect"] == 5
        return httpx.Response(
            200,
            headers={"Date": formatdate(usegmt=True)},
            json={
                "data": {
                    "limit": cap,
                    "free_model_daily_requests": {
                        "used": 2,
                        "limit": 10,
                        "remaining": 8,
                    },
                }
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        observation = evaluate(
            config, await OpenRouterQuotaAdapter().read(config, client)
        )
        assert observation.classification == "EXACT" and observation.remaining == 8
        assert observation.scope == "account" and observation.reset_at
        if cap:
            assert not (await FreeOnlyGuard().check(config, client)).allowed
    assert all("SYNTHETIC" not in str(r.url) for r in requests)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,body,headers,reason",
    [
        (403, {}, {}, "metadata_permission_denied"),
        (200, {"data": {}}, None, "metadata_read_failed"),
        (200, {}, {}, "metadata_stale"),
        (
            200,
            {
                "data": {
                    "free_model_daily_requests": {
                        "used": 2,
                        "limit": 10,
                        "remaining": 0,
                    }
                }
            },
            None,
            "invalid_counter",
        ),
    ],
)
async def test_openrouter_unknown(status, body, headers, reason):
    # A fresh mocked provider response is stamped when the request is made,
    # not during pytest collection (a combined DB + offline run can take longer).
    def respond(_request):
        served_headers = (
            {"Date": formatdate(usegmt=True)} if headers is None else headers
        )
        return httpx.Response(status, json=body, headers=served_headers)

    config = SimpleNamespace(
        provider="open_router", model="x:free", api_key="SYNTHETIC"
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        quota = evaluate(config, await OpenRouterQuotaAdapter().read(config, client))
    assert quota.classification == "UNKNOWN" and quota.reason == reason
    assert quota.remaining is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wallet,model,expected",
    [
        ({"balance": 1000}, "flux", "balance_scope_unresolved"),
        (
            {"accountBalance": {"paid": 10, "tier": 2, "total": 12}},
            "absent",
            "catalog_model_not_mapped",
        ),
        ({"accountBalance": {"paid": 10, "tier": 2, "total": 12}}, "flux", None),
    ],
)
async def test_pollinations_scoped_wallet_canonical_mapping(wallet, model, expected):
    def respond(request):
        assert request.method == "GET"
        body = (
            wallet
            if request.url.path == "/account/balance"
            else (
                {"usage": [], "count": 0}
                if request.url.path == "/account/key/usage"
                else [
                    {"name": "publisher/flux", "aliases": ["flux"], "avg_cost_usd": 0}
                ]
            )
        )
        return httpx.Response(200, json=body, headers={"Date": formatdate(usegmt=True)})

    config = SimpleNamespace(provider="pollen", model=model, api_key="SYNTHETIC")
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        adapter = PollinationsQuotaAdapter()
        quota = evaluate(config, await adapter.read(config, client))
        assert quota.classification == "UNKNOWN"
        assert quota.reason == (expected or "paid_canonical_image_usage_missing")
        if expected is None:
            data = await adapter.read(
                config,
                client,
                cost_resolver=lambda entry: dict(
                    cost_min="0.2",
                    cost_max="0.4",
                    cost_basis="documented_generation",
                    cost_billing_source="account_paid",
                    cost_scope="account",
                    cost_generation_unit="generate.image",
                    cost_canonical_model=entry["name"],
                ),
            )
            quota = evaluate(config, data)
            assert quota.classification == "ESTIMATED" and quota.balance == Decimal(10)
            assert quota.reset_at is None


@pytest.mark.asyncio
async def test_estimate_cannot_authorize_dispatch():
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY="SYNTHETIC"
        )
    )
    generator.quota_visibility = QuotaVisibility([snapshot()])
    assert (
        generator.quota_status("pollen_flux", image=True).classification == "ESTIMATED"
    )
    handler = AsyncMock()
    with pytest.raises(FreeOnlyDenied):
        await generator._dispatch(handler, "prompt", CONFIG, object())
    handler.assert_not_awaited()


def test_operator_report_all_models_no_network():
    records = report([snapshot()])
    assert len(records) == 18
    flux = next(r for r in records if r["model_key"] == "pollen_flux")
    assert flux["quota"]["remaining_min"] == 25
    assert flux["quota"]["access"] == "operator"
    assert not flux["eligible"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "usage,reason",
    [
        ({}, "usage_response_malformed"),
        ({"usage": [None], "count": 1}, "usage_response_malformed"),
        ({"usage": [], "count": True}, "usage_response_malformed"),
        ({"usage": [], "count": 1}, "usage_response_malformed"),
        ({"usage": [], "count": 0}, "paid_canonical_image_usage_missing"),
        *[
            (
                {
                    "usage": [
                        {
                            "model": model,
                            "type": kind,
                            "meter_source": source,
                            "cost_usd": 0.02,
                        }
                    ],
                    "count": 1,
                },
                (
                    "usage_success_completion_and_comparable_generation_units_undocumented"
                    if (model, kind, source)
                    == ("publisher/flux", "generate.image", "pack")
                    else "paid_canonical_image_usage_missing"
                ),
            )
            for model, kind, source in [
                ("publisher/flux", "generate.image", "pack"),
                ("publisher/flux", "generate.image", "tier"),
                ("publisher/flux", "generate.image", None),
                ("flux", "generate.image", "pack"),
                ("publisher/flux", "generate.text", "pack"),
            ]
        ],
    ],
)
async def test_usage_never_invents_completion_or_mixes_budgets(usage, reason):
    paths = []

    def respond(request):
        assert request.method == "GET"
        assert request.headers["Authorization"] == "Bearer SYNTHETIC"
        paths.append(request.url.path)
        bodies = {
            "/account/balance": {"accountBalance": {"paid": 10, "tier": 100}},
            "/models": [{"name": "publisher/flux", "aliases": ["flux"]}],
            "/account/key/usage": usage,
        }
        return httpx.Response(
            200,
            json=bodies[request.url.path],
            headers={"Date": formatdate(usegmt=True)},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        quota = evaluate(
            CONFIG,
            await PollinationsQuotaAdapter().read(
                SimpleNamespace(provider="pollen", model="flux", api_key="SYNTHETIC"),
                client,
            ),
        )
    assert quota.classification == "UNKNOWN"
    assert quota.reason == reason
    assert quota.remaining_min is None
    assert paths == ["/account/balance", "/models", "/account/key/usage"]


@pytest.mark.asyncio
async def test_operator_collection_keeps_unredacted_observations(monkeypatch):
    from unittest.mock import AsyncMock

    from tools import quota_report
    from tools.quota_report import _collect_report

    monkeypatch.setattr(quota_report, "require_model", AsyncMock())

    monkeypatch.setenv("POLLEN_API_KEY", "SYNTHETIC")
    calls = []

    async def collect(self, key, *, image=False):
        calls.append((key, image))
        return evaluate(CONFIG, snapshot())

    monkeypatch.setattr(PostGenerator, "collect_quota_status", collect)
    records = await _collect_report(object())
    assert len(calls) == len(records) == 18
    assert records[0]["quota"]["remaining_min"] == 25
    assert records[0]["quota"]["access"] == "operator"
    assert "SYNTHETIC" not in str(records)


@pytest.mark.parametrize(
    "field,value",
    [
        ("cost_billing_source", None),
        ("cost_billing_source", "account_total_paid_plus_quest"),
        ("cost_billing_source", "key_remaining_budget"),
        ("cost_billing_source", "hf_included_granted"),
        ("cost_scope", None),
        ("cost_scope", "model"),
        ("cost_canonical_model", None),
        ("cost_canonical_model", "flux"),
        ("generation_unit", None),
        ("cost_generation_unit", None),
        ("cost_generation_unit", "generate.text"),
    ],
)
def test_cost_comparability_required(field, value):
    result = evaluate(CONFIG, snapshot(**{field: value}))
    assert result.classification == "UNKNOWN"
    assert result.remaining_min is result.remaining_max is None
    assert result.reason == "cost_billing_scope_or_generation_mismatch"


@pytest.mark.parametrize(
    "balance,low,high,expected",
    [
        ("0", "0.2", "0.4", (0, 0)),
        ("0.19", "0.2", "0.4", (0, 0)),
        ("0.39", "0.2", "0.4", (0, 1)),
        ("0.4", "0.2", "0.4", (1, 2)),
        ("1", "0.3", "0.3", (3, 3)),
        ("0.00000001", "0.000000002", "0.000000004", (2, 5)),
        ("1000000000", "0.2", "0.4", (2500000000, 5000000000)),
    ],
)
def test_estimate_ranges(balance, low, high, expected):
    result = evaluate(CONFIG, snapshot(balance=balance, cost_min=low, cost_max=high))
    assert result.classification == "ESTIMATED"
    assert (result.remaining_min, result.remaining_max) == expected


def test_estimate_does_not_round_up_at_decimal_precision_boundary():
    result = evaluate(
        CONFIG,
        snapshot(
            balance="0.99999999999999999999999999999999999999",
            cost_min="0.5",
            cost_max="1",
        ),
    )
    assert (result.remaining_min, result.remaining_max) == (0, 1)


@pytest.mark.parametrize("source", ["account_total_paid_plus_quest", "account_paid"])
def test_matching_billing_source_is_explicit(source):
    result = evaluate(
        CONFIG, snapshot(balance_source=source, cost_billing_source=source)
    )
    assert result.classification == "ESTIMATED"
    assert (result.remaining_min, result.remaining_max) == (25, 50)
