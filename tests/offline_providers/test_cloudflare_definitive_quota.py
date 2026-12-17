import httpx
import pytest

from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    ProviderError,
    ProviderRegistry,
)
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError


class AcceptFixture:
    async def authorize(self, route):
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "envelope", "classified"),
    [
        (429, {"success": False, "errors": [{"code": 3036}]}, True),
        (429, {"success": False, "errors": [{"code": "3036"}]}, False),
        (429, {"success": False, "errors": [{"code": 9999}]}, False),
        (429, {"success": False, "errors": [{"code": 3036}, {"code": 1}]}, False),
        (503, {"success": False, "errors": [{"code": 3036}]}, False),
        (429, {"success": False, "errors": [{"code": 3036}], "result": None}, True),
        (
            429,
            {"success": False, "errors": [{"code": 3036}], "result": {"id": "job"}},
            False,
        ),
        (429, {"success": False, "errors": [{"code": 3036}], "job_id": "job"}, False),
    ],
)
async def test_cloudflare_only_classifies_documented_daily_cap(
    status_code, envelope, classified
):
    registry = ProviderRegistry(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(status_code, json=envelope)
        ),
        policy=AcceptFixture(),
    )
    expected = DefinitiveQuotaDeniedError if classified else ProviderError
    with pytest.raises(expected) as info:
        await registry.generate(
            "cf_glm_flash", "fixture", Credentials("fixture", "a" * 32)
        )
    if classified:
        assert (info.value.scope, info.value.pool) == ("pool", "cloudflare")
