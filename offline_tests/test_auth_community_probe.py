"""Synthetic read-only community proof; no service, credentials or sockets."""

import asyncio
from urllib.parse import parse_qs

import httpx
import pytest

from app.publication_queue.runtime_vk import (
    AuthAdmissionError,
    CommunityAuthProbe,
    RoleSecret,
)

TOKEN = "synthetic-community-token-only"


def run_probe(replies, *, current=lambda: True, seconds=1):
    calls = []

    def wire(request):
        calls.append(request.url.path.rsplit("/", 1)[-1])
        assert calls[-1] in {"groups.getById", "groups.getTokenPermissions"}
        assert parse_qs(request.content.decode()) == {
            "access_token": [TOKEN],
            "v": ["5.199"],
        }
        reply = replies[len(calls) - 1]
        if isinstance(reply, Exception):
            raise reply
        return httpx.Response(200, json=reply)

    probe = CommunityAuthProbe(
        42,
        frozenset({"reviewed_test_permission"}),
        lambda: httpx.MockTransport(wire),
        current,
    )
    try:
        asyncio.run(
            probe.verify(RoleSecret("community", TOKEN), "community", seconds=seconds)
        )
        return "ok", calls
    except AuthAdmissionError as exc:
        assert TOKEN not in str(exc)
        assert "remote-body-secret" not in str(exc)
        return str(exc), calls


IDENTITY = {"response": {"groups": [{"id": 42}]}}
RIGHTS = {
    "response": {
        "mask": 0,
        "permissions": [{"name": "reviewed_test_permission", "setting": 1}],
    }
}


def test_independent_own_principal_and_named_setting_without_mask_guess():
    assert run_probe([IDENTITY, RIGHTS]) == (
        "ok",
        ["groups.getById", "groups.getTokenPermissions"],
    )


@pytest.mark.parametrize("position", [0, 1])
def test_vk_five_denial_discards_body(position):
    replies = [IDENTITY, RIGHTS]
    replies[position] = {"error": {"error_code": 5, "error_msg": "remote-body-secret"}}
    result, calls = run_probe(replies)
    assert result == "auth_community_denied"
    assert len(calls) == position + 1


@pytest.mark.parametrize(
    "identity,reason",
    [
        ({"groups": [{"id": 43}]}, "principal"),
        ({"groups": [{"id": True}]}, "principal"),
        ({"groups": []}, "principal"),
        ({"groups": [{"id": 42}, {"id": 43}]}, "principal"),
        ([{"id": 42}], "format"),
    ],
)
def test_unknown_or_wrong_principal_never_checks_rights(identity, reason):
    assert run_probe([{"response": identity}]) == (
        "auth_community_" + reason,
        ["groups.getById"],
    )


@pytest.mark.parametrize(
    "rights,reason",
    [
        ({"mask": 999999, "permissions": []}, "rights"),
        (
            {"mask": 1, "permissions": [{"name": "other", "setting": 1}]},
            "rights",
        ),
        (
            {
                "mask": 1,
                "permissions": [{"name": "reviewed_test_permission", "setting": 0}],
            },
            "rights",
        ),
        ({"mask": True, "permissions": []}, "format"),
        ({"mask": 1, "permissions": [{"name": "x", "setting": True}]}, "format"),
        (
            {
                "mask": 1,
                "permissions": [
                    {"name": "x", "setting": 1},
                    {"name": "x", "setting": 0},
                ],
            },
            "format",
        ),
    ],
)
def test_explicit_rights_required(rights, reason):
    assert run_probe([IDENTITY, {"response": rights}])[0] == (
        "auth_community_" + reason
    )


def test_stale_before_wire():
    assert run_probe([], current=lambda: False) == ("auth_community_stale", [])


def test_config_bound_before_wire():
    assert run_probe([], seconds=11) == ("auth_community_config", [])


def test_rotation_between_calls():
    checks = iter([True, True, False])
    assert run_probe([IDENTITY], current=lambda: next(checks)) == (
        "auth_community_stale",
        ["groups.getById"],
    )


@pytest.mark.parametrize(
    "error,reason",
    [
        (httpx.ReadTimeout("remote-body-secret"), "timeout"),
        (httpx.ConnectError("remote-body-secret"), "transport"),
    ],
)
def test_transport_diagnostics_do_not_retain_exception(error, reason):
    assert run_probe([error])[0] == "auth_community_" + reason
