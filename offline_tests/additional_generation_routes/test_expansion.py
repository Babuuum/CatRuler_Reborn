import json
from dataclasses import replace
from io import BytesIO
from urllib.parse import parse_qs

import httpx
import pytest
from PIL import Image

from app.core.services.generation.credential_routes.expansion import (
    EXPERIMENTS,
    Admission,
    CredentialRouteError,
    ExperimentPolicy,
    ProtectedAccount,
    gigachat_pers,
    modelscope_submit,
)
from app.core.services.generation.credential_routes.modelscope_resume import (
    RecordedTask,
    resume_known_task,
)
from app.core.services.generation.credential_routes.text import (
    GIGACHAT_CHAT_URL,
    GIGACHAT_OAUTH_URL,
)

NOW = 1_800_000_000
GIGA = ProtectedAccount("gigachat", "fixture-account", "synthetic-basic-not-for-logs")
MS = ProtectedAccount("modelscope", "fixture-account", "synthetic-bearer-not-for-cdn")
MODEL = "Tongyi-MAI/Z-Image-Turbo"
TASK = "valid-task_1"
CDN = "fixture.modelscope.ai"


def fixture_png():
    with BytesIO() as buf, Image.new("RGB", (4, 4)) as pic:
        pic.save(buf, format="PNG")
        return buf.getvalue()


PNG = fixture_png()


def policy(**override):
    def proof(a, r, phase):
        return replace(
            Admission(
                a.provider,
                a.identity,
                r.model,
                phase,
                "private",
                True,
                True,
                True,
                True,
                NOW + 60,
            ),
            **override,
        )

    return ExperimentPolicy(proof, lambda: NOW)


def response(payload, status=200, **headers):
    return httpx.Response(
        status, headers=headers, stream=httpx.ByteStream(json.dumps(payload).encode())
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "model,total",
    [
        ("GigaChat-2", 250_000_000),
        ("GigaChat-2-Pro", 40_000_000),
        ("GigaChat-2-Max", 25_000_000),
        ("GigaChat-3-Ultra", 50_000_000),
    ],
)
async def test_exact_pers_route(model, total):
    urls = []

    def serve(request):
        urls.append(str(request.url))
        if str(request.url) == GIGACHAT_OAUTH_URL:
            assert parse_qs(request.content.decode()) == {
                "scope": ["GIGACHAT_API_PERS"]
            }
            assert request.headers["authorization"] == "Basic " + GIGA.key
            return response(
                {"access_token": "fixture-oauth", "expires_at": NOW * 1000 + 1_000}
            )
        assert str(request.url) == GIGACHAT_CHAT_URL
        assert request.headers["authorization"] == "Bearer fixture-oauth"
        assert json.loads(request.content)["model"] == model
        return response(
            {"choices": [{"message": {"content": "кот"}, "finish_reason": "stop"}]}
        )

    assert (
        await gigachat_pers(
            "test",
            model,
            GIGA,
            policy=policy(),
            clock=lambda: NOW,
            transport_factory=lambda: httpx.MockTransport(serve),
        )
        == "кот"
    )
    assert urls == [GIGACHAT_OAUTH_URL, GIGACHAT_CHAT_URL]
    assert EXPERIMENTS[model].documented_tokens == total
    assert EXPERIMENTS[model].enabled_by_default is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value",
    [
        ("identity", "other"),
        ("phase", "unbound"),
        ("model", "other"),
        ("verified_free_hard_stop", False),
        ("verified_rights", False),
        ("lease_active", False),
        ("enabled", False),
        ("expires_at", NOW),
    ],
)
async def test_giga_denied_without_exact_fresh_proof(field, value):
    def no_network():
        pytest.fail("unapproved request")

    with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
        await gigachat_pers(
            "x",
            "GigaChat-2",
            GIGA,
            policy=policy(**{field: value}),
            transport_factory=no_network,
        )


@pytest.mark.asyncio
async def test_default_public_and_unapproved_ca_fail_closed():
    for kwargs in ({}, {"policy": policy(), "audience": "public"}):
        with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
            await gigachat_pers("x", "GigaChat-2", GIGA, **kwargs)
    with pytest.raises(CredentialRouteError, match="approved_ca_unavailable"):
        await gigachat_pers("x", "GigaChat-2", GIGA, policy=policy())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["ok", "pending", "wrong_host", "redirect", "wrong_media"]
)
async def test_modelscope_known_task_and_no_cdn_authorization(kind):
    calls = []

    def serve(request):
        calls.append(str(request.url))
        if request.url.host == "api-inference.modelscope.ai":
            assert request.method == "GET"
            assert request.url.path == "/v1/tasks/" + TASK
            assert request.headers["authorization"] == "Bearer " + MS.key
            assert request.headers["x-modelscope-task-type"] == "image_generation"
            host = "evil.modelscope.ai" if kind == "wrong_host" else CDN
            state = "RUNNING" if kind == "pending" else "SUCCESS"
            return response(
                {
                    "task_status": state,
                    "output_images": [f"https://{host}/photo?signed=fixture"],
                }
            )
        assert request.url.host == CDN
        assert "authorization" not in request.headers
        if kind == "redirect":
            return httpx.Response(
                302, headers={"Location": "https://evil.modelscope.ai/p"}
            )
        return httpx.Response(
            200,
            headers={"Content-Type": "image/png"},
            stream=httpx.ByteStream(PNG if kind != "wrong_media" else b"bad"),
        )

    def invoke():
        return resume_known_task(
            MODEL,
            MS,
            "stored-reference",
            policy=policy(),
            load_record=lambda key: RecordedTask(MS.identity, MODEL, TASK),
            approved_hosts=frozenset({CDN}),
            transport_factory=lambda: httpx.MockTransport(serve),
        )

    if kind == "ok":
        assert await invoke() == PNG
    elif kind == "pending":
        assert await invoke() is None
    else:
        with pytest.raises(CredentialRouteError):
            await invoke()
    assert len(calls) == (1 if kind in {"pending", "wrong_host"} else 2)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "record",
    [
        None,
        RecordedTask("wrong-account", MODEL, TASK),
        RecordedTask(MS.identity, "Qwen/Qwen-Image", TASK),
        RecordedTask(MS.identity, MODEL, "../outside"),
    ],
)
async def test_no_modelscope_wire_without_authoritative_match(record):
    with pytest.raises(CredentialRouteError, match="no_authoritative_task"):
        await resume_known_task(
            MODEL,
            MS,
            "opaque",
            policy=policy(),
            load_record=lambda _: record,
            transport_factory=lambda: pytest.fail("unapproved"),
        )


@pytest.mark.asyncio
async def test_submit_fails_even_with_private_proof_until_durable_admission():
    with pytest.raises(CredentialRouteError, match="durable_submit_unavailable"):
        await modelscope_submit(MODEL, MS, policy=policy())


@pytest.mark.asyncio
async def test_quota_rights_rechecked_after_oauth_and_no_implicit_retry():
    phases = []

    def authorize(a, r, phase):
        phases.append(phase)
        return Admission(
            a.provider,
            a.identity,
            r.model,
            phase,
            "private",
            True,
            phase == "oauth",
            True,
            True,
            NOW + 60,
        )

    requests = []

    def serve(request):
        requests.append(str(request.url))
        return response(
            {"access_token": "fixture-oauth", "expires_at": NOW * 1000 + 1_000}
        )

    with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
        await gigachat_pers(
            "test",
            "GigaChat-2",
            GIGA,
            policy=ExperimentPolicy(authorize, lambda: NOW),
            clock=lambda: NOW,
            transport_factory=lambda: httpx.MockTransport(serve),
        )
    assert requests == [GIGACHAT_OAUTH_URL]
    assert phases == ["oauth", "completion"]


@pytest.mark.asyncio
async def test_one_local_account_stream_even_across_model_buckets():
    import asyncio

    entered, finish = asyncio.Event(), asyncio.Event()

    async def serve(request):
        entered.set()
        await finish.wait()
        return response({}, status=429)

    run = asyncio.create_task(
        gigachat_pers(
            "test",
            "GigaChat-2",
            GIGA,
            policy=policy(),
            transport_factory=lambda: httpx.MockTransport(serve),
        )
    )
    try:
        async with asyncio.timeout(2):
            await entered.wait()
        with pytest.raises(CredentialRouteError, match="generation_account_busy"):
            await gigachat_pers(
                "test",
                "GigaChat-3-Ultra",
                GIGA,
                policy=policy(),
                transport_factory=lambda: pytest.fail("overlap"),
            )
    finally:
        finish.set()
        with pytest.raises(CredentialRouteError, match="upstream_http_error"):
            await run


def test_application_ca_pins_der_and_rejects_replaced_or_unprotected(
    tmp_path, monkeypatch
):
    import hashlib
    import re
    import ssl
    from pathlib import Path

    import certifi

    from app.core.services.generation.credential_routes import expansion

    # Synthetic trust decision over an available certificate; no provider call.
    ca_one, ca_two = re.findall(
        rb"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----\n",
        Path(certifi.where()).read_bytes(),
        re.S,
    )[:2]
    path = tmp_path / "ca.pem"
    path.write_bytes(ca_one)
    with pytest.raises(CredentialRouteError, match="approved_ca_unavailable"):
        expansion._ca_transport(path)
    monkeypatch.setattr(
        expansion,
        "_OFFICIAL_CA_DER_SHA256",
        hashlib.sha256(ssl.PEM_cert_to_DER_cert(ca_one.decode().strip())).hexdigest(),
    )
    transport = expansion._ca_transport(path)
    assert isinstance(transport, httpx.AsyncHTTPTransport)
    path.chmod(0o666)
    with pytest.raises(CredentialRouteError, match="approved_ca_unavailable"):
        expansion._ca_transport(path)
    path.chmod(0o644)
    link = tmp_path / "symlink.pem"
    link.symlink_to(path)
    with pytest.raises(CredentialRouteError, match="approved_ca_unavailable"):
        expansion._ca_transport(link)

    replacement = tmp_path / "replacement.pem"
    replacement.write_bytes(ca_two)
    real_stat = expansion.os.stat

    def replace_before_named_presence(value, *args, **kwargs):
        if value == path:
            replacement.replace(path)
        return real_stat(value, *args, **kwargs)

    monkeypatch.setattr(expansion.os, "stat", replace_before_named_presence)
    with pytest.raises(CredentialRouteError, match="approved_ca_unavailable"):
        expansion._ca_transport(path)
