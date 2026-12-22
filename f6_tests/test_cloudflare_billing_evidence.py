"""Exact Billing Read envelope, bounded no-retry transport, and historical policy."""

import asyncio
import json
import socket
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest

from app.services.catruler_workers_free import DailyWorkersFreePolicy
from app.services.cloudflare_billing_evidence import (
    BillingFreeProof,
    SubscriptionEvidence,
)

ACCOUNT = "a" * 32
PLAN = "b" * 64
NOW = datetime(2026, 12, 19, tzinfo=UTC)
CANONICAL = dict(
    success=True, errors=[], result=[], result_info=dict(page=1, per_page=25)
)
BILLING_TOKEN = "SYNTHETIC-only-billing"


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "bounded_counts",
        "paid",
        "unknown",
        "pagination_bool",
        "pagination_extra",
        "pagination_count",
        "pagination_repeat",
        "errors",
        "messages",
        "success_number",
        "duplicate",
        "oversize",
        "redirect",
        "link",
        "cursor_header",
        "unauth",
        "rate_limit",
        "server_error",
        "wrong_type",
        "timeout",
    ],
)
def test_exact_wire_and_one_attempt_per_operation(case, monkeypatch):
    def deny_socket(*args, **kwargs):
        pytest.fail("unexpected physical socket in synthetic Billing test")

    monkeypatch.setattr(socket.socket, "connect", deny_socket)
    monkeypatch.setattr(socket.socket, "connect_ex", deny_socket)
    monkeypatch.setattr(socket, "getaddrinfo", deny_socket)
    stamp = [NOW]
    events = []
    envelope = deepcopy(CANONICAL)
    headers = {"Content-Type": "application/json"}
    status = 200
    if case == "bounded_counts":
        envelope["result_info"] |= dict(count=0, total_count=0, total_pages=0)
    if case == "paid":
        envelope["result"] = [{"rate_plan": {"id": "workers_paid"}}]
    if case == "unknown":
        envelope["result"] = [{"other_product": "opaque"}]
    if case == "pagination_bool":
        envelope["result_info"] = dict(page=True, per_page=25)
    if case == "pagination_extra":
        envelope["result_info"] |= {"next_cursor": "opaque"}
    if case == "pagination_count":
        envelope["result_info"] |= {"total_count": 1}
    if case == "pagination_repeat":
        envelope["result_info"] = dict(page=2, per_page=25)
    if case == "errors":
        envelope["errors"] = [{"code": 1}]
    if case == "messages":
        envelope["messages"] = [{"message": "warning"}]
    if case == "success_number":
        envelope["success"] = 1
    if case == "redirect":
        status = 302
        headers["Location"] = "https://not-allowed.invalid"
    if case == "link":
        headers["Link"] = '<https://other.invalid>; rel="next"'
    if case == "cursor_header":
        headers["X-Next-Cursor"] = "opaque"
    if case in {"unauth", "rate_limit", "server_error"}:
        status = {"unauth": 401, "rate_limit": 429, "server_error": 503}[case]
    if case == "wrong_type":
        headers["Content-Type"] = "text/html"
    data = json.dumps(envelope).encode()
    if case == "duplicate":
        data = b'{"success":false,' + data[1:]
    if case == "oversize":
        data += b" " * 16384

    def wire(request):
        events.append("wire")
        assert request.method == "GET"
        assert (
            str(request.url)
            == f"https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/subscriptions"
        )
        assert request.headers["Authorization"] == f"Bearer {BILLING_TOKEN}"
        assert request.headers["Accept-Encoding"] == "identity"
        if case == "timeout":
            raise httpx.ReadTimeout("SYNTHETIC diagnostic should not escape")
        return httpx.Response(status, content=data, headers=headers)

    def transport(**kwargs):
        assert kwargs == {"verify": True, "trust_env": False, "retries": 0}
        return httpx.MockTransport(wire)

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", transport)

    async def admit():
        events.append("admitted")
        return NOW + timedelta(hours=1)

    def credential():
        events.append("open")
        return BILLING_TOKEN

    async def run():
        evidence = SubscriptionEvidence(
            ACCOUNT, PLAN, admit, credential, clock=lambda: stamp[0]
        )
        one, two = await asyncio.gather(evidence.get(), evidence.get())
        assert one is two
        if case in ("valid", "bounded_counts"):
            assert one == BillingFreeProof(
                ACCOUNT, PLAN, NOW, NOW + timedelta(minutes=5)
            )
            stamp[0] += timedelta(minutes=5)
            assert await evidence.get() is None
        else:
            assert one is None
            assert await evidence.get() is None
        assert events == ["admitted", "open", "wire"]

    asyncio.run(run())


def test_denied_before_credential_and_never_tries_again():
    calls = []

    async def admit():
        calls.append("denied")
        raise RuntimeError("no arm")

    def denied():
        pytest.fail("read secret despite denial")

    async def run():
        evidence = SubscriptionEvidence(ACCOUNT, PLAN, admit, denied, clock=lambda: NOW)
        assert await evidence.get() is None
        assert await evidence.get() is None
        assert calls == ["denied"]

    asyncio.run(run())


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "legacy",
        "missing",
        "different_account",
        "dashboard_paid",
        "machine_paid",
        "machine_unknown",
        "future_observation",
        "database_error",
        "stale_proof",
        "other_plan",
    ],
)
def test_historical_dashboard_is_not_restamped_and_machine_is_not_coerced(case):
    proof_calls = []
    observed = NOW - timedelta(days=3)
    values = dict(
        provider="cloudflare",
        account_id=ACCOUNT,
        zero_cost_guaranteed=False,
        dashboard_status="free",
        dashboard_observed_at=observed,
        machine_status="unverified",
    )
    if case == "different_account":
        values["account_id"] = "4" * 32
    if case == "dashboard_paid":
        values["dashboard_status"] = "paid"
    if case == "machine_paid":
        values["machine_status"] = "paid"
    if case == "machine_unknown":
        values["machine_status"] = "unknown"
    if case == "future_observation":
        values["dashboard_observed_at"] = NOW + timedelta(seconds=1)
    row = SimpleNamespace(**values)

    async def table(account):
        assert account == ACCOUNT
        if case == "database_error":
            raise RuntimeError("no read")
        return None if case == "missing" else row

    async def proof():
        proof_calls.append("read")
        return BillingFreeProof(
            ACCOUNT,
            "c" * 64 if case == "other_plan" else PLAN,
            NOW - timedelta(minutes=5) if case == "stale_proof" else NOW,
            NOW if case == "stale_proof" else NOW + timedelta(minutes=5),
        )

    kwargs = {} if case == "legacy" else dict(billing_proof=proof, plan_hash=PLAN)
    result = asyncio.run(
        DailyWorkersFreePolicy(ACCOUNT, table, clock=lambda: NOW, **kwargs).evidence()
    )
    assert result.allowed is (case == "valid")
    assert len(proof_calls) == (
        1 if case in ("valid", "stale_proof", "other_plan") else 0
    )
    assert vars(row) == values


@pytest.mark.parametrize(
    "field,allowed",
    [(False, True), (True, False), (0, False), (None, False), ("false", False)],
)
def test_subscriptions_next_page_must_be_boolean_false(field, allowed):
    from app.services.cloudflare_billing_evidence import canonical_empty

    body = deepcopy(CANONICAL)
    body["result_info"]["next_page"] = field
    assert canonical_empty(json.dumps(body).encode()) is allowed
