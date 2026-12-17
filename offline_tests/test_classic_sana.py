import httpx
import pytest

from tools.functional import classic_sana
from tools.functional.candidate_images import FIXTURE_JPEG, CandidateError


@pytest.mark.asyncio
async def test_one_anonymous_request_to_exact_origin():
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(
            200, content=FIXTURE_JPEG, headers={"Content-Type": "image/jpeg"}
        )

    result = await classic_sana.generate_one(
        "a cat & ?/#", transport=httpx.MockTransport(respond)
    )
    assert result.body == FIXTURE_JPEG and result.extension == "jpg"
    (request,) = requests
    assert request.method == "GET" and request.url.host == "image.pollinations.ai"
    assert request.url.scheme == "https" and request.url.path.startswith("/prompt/")
    assert "authorization" not in request.headers and "cookie" not in request.headers
    assert dict(request.url.params) == {
        "model": "sana",
        "width": "768",
        "height": "768",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "delay", "expected"),
    [
        ({"code": "FREE_LIMIT"}, "45", 45),
        ({"code": "FREE_LIMIT"}, "invalid", None),
        ({"code": "PAYMENT_REQUIRED"}, "45", None),
    ],
)
async def test_classic_limit_never_triggers_retry(body, delay, expected):
    seen = []

    def respond(request):
        seen.append(request)
        return httpx.Response(402, json=body, headers={"Retry-After": delay})

    error = (
        classic_sana.ClassicLimitError
        if body["code"] == "FREE_LIMIT"
        else CandidateError
    )
    with pytest.raises(error) as caught:
        await classic_sana.generate_one("cat", transport=httpx.MockTransport(respond))
    assert len(seen) == 1
    if body["code"] == "FREE_LIMIT":
        assert caught.value.retry_after_seconds == expected
    else:
        assert caught.value.code == "provider_payment_or_quota_required"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response, expected",
    [
        (
            httpx.Response(307, headers={"Location": "https://other.invalid/bill"}),
            "provider_http_error",
        ),
        (
            httpx.Response(200, content=b"bad", headers={"content-type": "image/jpeg"}),
            "invalid_image_response",
        ),
        (
            httpx.Response(200, headers={"Content-Length": str(10**9)}),
            "response_too_large",
        ),
        (None, "provider_timeout"),
    ],
)
async def test_redirect_bad_body_and_timeout_never_repeat(response, expected):
    seen = []

    def respond(request):
        seen.append(request.url.host)
        if response is None:
            raise httpx.ReadTimeout("unknown receipt", request=request)
        return response

    with pytest.raises(CandidateError, match=expected):
        await classic_sana.generate_one("cat", transport=httpx.MockTransport(respond))
    assert seen == ["image.pollinations.ai"]


def test_cli_default_dry_run_and_preflight_writes_nothing(tmp_path):
    output = tmp_path / "new"
    assert classic_sana.main(["--prompt", "cat", "--output", str(output)]) == 0
    assert not output.exists()
    with pytest.raises(SystemExit):
        classic_sana.main(["--prompt", "..", "--output", str(output), "--live"])
    assert not output.exists()


def test_live_cli_mock_writes_validated_local_artifact(monkeypatch, tmp_path, capsys):
    original = classic_sana.generate_one

    async def mock_generate(prompt):
        transport = httpx.MockTransport(
            lambda _: httpx.Response(
                200, content=FIXTURE_JPEG, headers={"Content-Type": "image/jpeg"}
            )
        )
        return await original(prompt, transport=transport)

    monkeypatch.setattr(classic_sana, "generate_one", mock_generate)
    output = tmp_path / "mock"
    assert (
        classic_sana.main(["--prompt", "cat", "--output", str(output), "--live"]) == 0
    )
    assert (output / "result.jpg").read_bytes() == FIXTURE_JPEG
    assert "image_received" in capsys.readouterr().out
