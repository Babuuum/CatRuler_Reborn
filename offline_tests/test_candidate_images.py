import json

import httpx
import pytest

from app.core.generation_models import IMAGE_MODEL_KEYS
from tools.functional import cat_styles
from tools.functional.candidate_images import (
    CANDIDATES,
    FAKE_TOKEN,
    CandidateError,
    OfflineCandidateRegistry,
    fixture_responder,
)

ACTIVE = {
    "cf_phoenix_1": ("POST", "api.cloudflare.com", "@cf/leonardo/phoenix-1.0"),
    "bigmodel_cogview3_flash": ("POST", "open.bigmodel.cn", "cogview-3-flash"),
    "agnes_image_21_flash": ("POST", "apihub.agnes-ai.com", "agnes-image-2.1-flash"),
    "pollinations_classic_sana": ("GET", "image.pollinations.ai", "sana"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ACTIVE)
async def test_fixture_contract(key):
    requests = []

    def capture(request):
        requests.append(request)
        return fixture_responder(request)

    result = await OfflineCandidateRegistry(httpx.MockTransport(capture)).generate(
        key, "Кот ?/#"
    )
    method, host, model = ACTIVE[key]
    request = requests[0]
    assert (request.method, request.url.host) == (method, host)
    assert result.extension == "jpg"
    if method == "GET":
        assert "authorization" not in request.headers
        assert request.url.params["model"] == model
        assert dict(request.url.params) == {
            "model": "sana",
            "width": "768",
            "height": "768",
        }
        assert b"%3F%2F%23" in request.url.raw_path
    else:
        assert request.headers["authorization"] == f"Bearer {FAKE_TOKEN}"
        payload = json.loads(request.content)
        assert payload["prompt"] == "Кот ?/#"
        if key == "cf_phoenix_1":
            assert request.url.path.endswith(model)
        else:
            assert payload["model"] == model
        if key == "agnes_image_21_flash":
            assert payload["return_base64"] is True and "extra_body" not in payload
    if key == "bigmodel_cogview3_flash":
        assert len(requests) == 2
        assert requests[1].url.host == "cdn.bigmodel.cn"
        assert "authorization" not in requests[1].headers
    else:
        assert len(requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ACTIVE)
@pytest.mark.parametrize(
    "status,expected",
    [
        (400, "provider_http_error"),
        (401, "provider_authorization_denied"),
        (402, "provider_payment_or_quota_required"),
        (429, "provider_rate_limited"),
    ],
)
async def test_provider_http_no_retry(key, status, expected):
    seen = []

    def reject(request):
        seen.append(request)
        return httpx.Response(status, text="PRIVATE ERROR BODY")

    with pytest.raises(CandidateError, match=expected) as exc:
        await OfflineCandidateRegistry(httpx.MockTransport(reject)).generate(key, "кот")
    assert "PRIVATE" not in str(exc.value)
    assert len(seen) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ACTIVE)
async def test_timeout_and_wrong_body_are_errors(key):
    def timeout(request):
        raise httpx.ReadTimeout("do not expose", request=request)

    with pytest.raises(CandidateError, match="^provider_timeout$"):
        await OfflineCandidateRegistry(httpx.MockTransport(timeout)).generate(
            key, "кот"
        )
    transport = httpx.MockTransport(lambda _: httpx.Response(200, text="not an image"))
    with pytest.raises(CandidateError, match=r"^invalid_(image|json)_response$"):
        await OfflineCandidateRegistry(transport).generate(key, "кот")


@pytest.mark.asyncio
async def test_cogview_rejects_unverified_origin_before_download():
    seen = []

    def unexpected(request):
        seen.append(request.url.host)
        return httpx.Response(
            200, json={"data": [{"url": "https://unverified.invalid/file.jpg"}]}
        )

    with pytest.raises(CandidateError, match="^unverified_image_origin$"):
        await OfflineCandidateRegistry(httpx.MockTransport(unexpected)).generate(
            "bigmodel_cogview3_flash", "кот"
        )
    assert seen == ["open.bigmodel.cn"]


@pytest.mark.asyncio
async def test_limit_and_redirect_stop_at_first_response(monkeypatch):
    from tools.functional import candidate_images

    monkeypatch.setattr(candidate_images, "MAX_IMAGE", 32)
    for status, headers, code in [
        (302, {"location": "https://unverified.invalid/image"}, "provider_http_error"),
        (
            200,
            {"Content-Length": "200", "Content-Type": "image/jpeg"},
            "response_too_large",
        ),
    ]:
        seen = []

        def respond(request):
            seen.append(request.url.host)
            return httpx.Response(status, headers=headers)

        with pytest.raises(CandidateError, match=code):
            await OfflineCandidateRegistry(httpx.MockTransport(respond)).generate(
                "cf_phoenix_1", "кот"
            )
        assert seen == ["api.cloudflare.com"]


@pytest.mark.parametrize("key", [*ACTIVE, "z_image_base"])
def test_cli_exact_seven_rows_and_zero_provider_calls(key, tmp_path):
    assert not set(CANDIDATES).intersection(IMAGE_MODEL_KEYS)
    folder = tmp_path / key
    code = cat_styles.main(
        [
            "--model",
            key,
            "--cat",
            "Мурзик",
            "--output",
            str(folder),
            "--offline-contract",
        ]
    )
    manifest = json.loads((folder / "manifest.json").read_text())
    assert manifest["provider_requests"] == 0
    cards = manifest["cards"]
    assert len(cards) == len({entry["style"] for entry in cards}) == 7
    assert all(
        entry["cat"] == "Мурзик" and "Мурзик" in entry["prompt"] for entry in cards
    )
    if key == "z_image_base":
        assert code == 2 and manifest["fixture_http_requests"] == 0
        assert {entry["reason"] for entry in cards} == {
            "blocked_no_verified_free_route"
        }
    else:
        assert code == 0 and manifest["fixture_http_requests"] == (
            14 if key == "bigmodel_cogview3_flash" else 7
        )
        assert {entry["status"] for entry in cards} == {"offline_mock_passed"}
    assert "Изображения не генерировались" in (folder / "report.html").read_text()


def test_transport_rejects_real_and_keeps_candidates_out_of_production():
    with pytest.raises(TypeError, match="Only HTTPX MockTransport"):
        OfflineCandidateRegistry(httpx.AsyncHTTPTransport())
    assert not set(CANDIDATES) & set(IMAGE_MODEL_KEYS)


def test_bigmodel_is_manual_offline_only_and_never_implicitly_selected(tmp_path):
    key = "bigmodel_cogview3_flash"
    assert CANDIDATES[key].manual_diagnostics_only
    assert key not in IMAGE_MODEL_KEYS
    with pytest.raises(SystemExit) as exc:
        cat_styles.main(["--offline-contract", "--output", str(tmp_path / "implicit")])
    assert exc.value.code == 2
    assert not (tmp_path / "implicit").exists()
