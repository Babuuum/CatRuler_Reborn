import asyncio
import json
import re
from collections.abc import Callable
from contextlib import aclosing
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import partial
from typing import TYPE_CHECKING

import httpx

from app.core.generation_models import (
    CREDENTIAL_TEXT_MODEL_KEYS,
    DEFAULT_IMAGE_MODEL_KEY,
    DEFAULT_TEXT_MODEL_KEY,
)
from app.core.services.generation.credential_routes import text as credential_text
from app.core.services.generation.free_only import FreeOnlyGuard, FreeStatus
from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    Image,
    ProviderRegistry,
)
from app.core.services.generation.provider_foundation.adapters import (
    ProviderError as FoundationError,
)
from app.core.services.generation.provider_foundation.policy import FoundationFreePolicy
from app.core.services.generation.provider_foundation.routes import (
    MAX_IMAGE_SEED,
    ROUTES,
)
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.core.services.generation.quota_denial import ProviderError as ProviderError
from app.core.services.generation.quota_visibility import (
    OpenRouterQuotaAdapter,
    PollinationsQuotaAdapter,
    QuotaVisibility,
    evaluate,
)
from app.core.services.generation.retry import (
    GenerationTransportLimitError,
    PendingResultError,
    RetryBudget,
    timeout_fields,
)
from app.services.model_usage import Blocker, ModelRoute, ModelUsage

if TYPE_CHECKING:
    from app.core.services.generation.credential_routes.modelscope_ranked import (
        RankedModelScope,
        RankedResult,
    )
    from app.core.services.generation.credential_routes.modelscope_submit import (
        Dispatch,
    )

# --- Конфиг ---


@dataclass
class APIConfig:
    url: str
    api_key: str = field(repr=False)
    model: str
    provider: str
    extra: dict = field(default_factory=dict)
    route_key: str | None = None
    account_id: str | None = field(default=None, repr=False)


@dataclass
class ProxyConfig:
    http: str | None = None
    https: str | None = None

    def to_httpx(self) -> dict[str, str]:
        proxies = {}
        if self.http:
            proxies["http://"] = self.http
        if self.https:
            proxies["https://"] = self.https
        return proxies


# --- Реестры моделей вместо Enum ---


class TextModels:
    GOOGLE_GEMINI_FLASH_LITE = "google_gemini_flash_lite"
    GIGACHAT_2 = "gigachat_2"
    CF_GLM_FLASH = "cf_glm_flash"
    ZVENO_GEMMA4 = "zveno_gemma4"
    OR_GEMMA4_FREE = "or_gemma4_free"
    OR_GEMINI = "or_gemini"
    OR_MISTRAL = "or_mistral"
    HF_DEEPSEEK = "hf_deepseek"
    HF_LLAMA = "hf_llama"
    HF_QWEN = "hf_qwen"
    HF_PHI = "hf_phi"


class ImageModels:
    CF_FLUX_KLEIN = "cf_flux_klein"
    CF_FLUX_SCHNELL = "cf_flux_schnell"
    KANDINSKY_K6 = "kandinsky_k6"
    POLLEN_FLUX = "pollen_flux"
    POLLEN_FLUX_REALISM = "pollen_flux_realism"
    POLLEN_TURBO = "pollen_turbo"
    HF_SD_SPACES = "hf_sd_spaces"


def _foundation_configs(settings, modality):
    secrets = {
        "cloudflare": "CLOUDFLARE_API_TOKEN",
        "kandinsky": "KANDINSKY_LAB_API_KEY",
        "zveno": "ZVENOAI_API_KEY",
    }
    return {
        key: APIConfig(
            url="",  # Fixed hosts belong exclusively to the foundation transport.
            api_key=getattr(settings, secrets[route.provider], ""),
            model=route.model,
            provider=route.provider,
            route_key=key,
            account_id=(
                getattr(settings, "CLOUDFLARE_ACCOUNT_ID", "") or None
                if route.provider == "cloudflare"
                else None
            ),
        )
        for key, route in ROUTES.items()
        if route.enabled and route.modality == modality
    }


def build_text_registry(settings) -> dict[str, APIConfig]:
    return {
        TextModels.OR_GEMMA4_FREE: APIConfig(
            url="https://openrouter.ai/api/v1/chat/completions",
            api_key=settings.OPEN_ROUTER_API_KEY,
            model="google/gemma-4-26b-a4b-it:free",
            provider="open_router",
        ),
        TextModels.OR_GEMINI: APIConfig(
            url="https://openrouter.ai/api/v1/chat/completions",
            api_key=settings.OPEN_ROUTER_API_KEY,
            model="google/gemma-3-27b-it:free",
            provider="open_router",
        ),
        TextModels.OR_MISTRAL: APIConfig(
            url="https://openrouter.ai/api/v1/chat/completions",
            api_key=settings.OPEN_ROUTER_API_KEY,
            model="mistralai/mistral-7b-instruct:free",
            provider="open_router",
        ),
        TextModels.HF_DEEPSEEK: APIConfig(
            url="https://router.huggingface.co/v1/chat/completions",
            api_key=settings.HUGGING_FACE_API_KEY,
            model="deepseek-ai/DeepSeek-R1-0528",
            provider="hugging_face",
        ),
        TextModels.HF_LLAMA: APIConfig(
            url="https://router.huggingface.co/v1/chat/completions",
            api_key=settings.HUGGING_FACE_API_KEY,
            model="meta-llama/Llama-3.1-8B-Instruct",
            provider="hugging_face",
        ),
        TextModels.HF_QWEN: APIConfig(
            url="https://router.huggingface.co/v1/chat/completions",
            api_key=settings.HUGGING_FACE_API_KEY,
            model="Qwen/Qwen2.5-72B-Instruct",
            provider="hugging_face",
        ),
        TextModels.HF_PHI: APIConfig(
            url="https://router.huggingface.co/v1/chat/completions",
            api_key=settings.HUGGING_FACE_API_KEY,
            model="microsoft/Phi-3.5-mini-instruct",
            provider="hugging_face",
        ),
        **_foundation_configs(settings, "text"),
        TextModels.GOOGLE_GEMINI_FLASH_LITE: APIConfig(
            url="",
            api_key=getattr(settings, "GEMINI_API_KEY", ""),
            model=credential_text.GEMINI_MODEL,
            provider="gemini",
            route_key=TextModels.GOOGLE_GEMINI_FLASH_LITE,
        ),
        TextModels.GIGACHAT_2: APIConfig(
            url="",
            api_key=getattr(settings, "GIGACHAT_AUTH_KEY", ""),
            model=credential_text.GIGACHAT_MODEL,
            provider="gigachat",
            route_key=TextModels.GIGACHAT_2,
            extra={"scope": getattr(settings, "GIGACHAT_OAUTH_SCOPE", None)},
        ),
    }


def build_image_registry(settings) -> dict[str, APIConfig]:
    return {
        ImageModels.POLLEN_FLUX: APIConfig(
            url="https://gen.pollinations.ai/image/",
            api_key=settings.POLLEN_API_KEY,
            model="flux",
            provider="pollen",
        ),
        ImageModels.POLLEN_FLUX_REALISM: APIConfig(
            url="https://gen.pollinations.ai/image/",
            api_key=settings.POLLEN_API_KEY,
            model="flux-realism",
            provider="pollen",
        ),
        ImageModels.POLLEN_TURBO: APIConfig(
            url="https://gen.pollinations.ai/image/",
            api_key=settings.POLLEN_API_KEY,
            model="turbo",
            provider="pollen",
        ),
        ImageModels.HF_SD_SPACES: APIConfig(
            url="https://needchat-img-model.hf.space/gradio_api/call/infer",
            api_key=settings.HUGGING_FACE_API_KEY,
            model="stable-diffusion",
            provider="hugging_face_spaces",
            extra={"width": 1024, "height": 1024, "steps": 2},
        ),
        **_foundation_configs(settings, "image"),
    }


# --- Кастомные исключения ---


# --- Результат ---


@dataclass
class GeneratedPost:
    text: str
    image_bytes: bytes  # единый тип — всегда байты
    text_model_used: str
    image_model_used: str
    prompt: str


# --- Генератор ---


class FreeOnlyDenied(ProviderError):  # noqa: N818 - retain public exception name
    def __init__(self, provider, status):
        super().__init__(provider, f"free_only:{status.status}:{status.reason}")
        self.status = status


@dataclass
class _DispatchRecord:
    initial_blocker: bool = False
    pending_writes: list = field(default_factory=list)
    terminal_blocker: Blocker | None = None

    def mark_initial_blocker(self):
        self.initial_blocker = True

    def defer(self, operation, *args):
        self.pending_writes.append((operation, args))


_DISPATCH_RECORD: ContextVar[_DispatchRecord | None] = ContextVar(
    "model_dispatch_record", default=None
)


_RETRY_BUDGET: ContextVar[RetryBudget | None] = ContextVar(
    "model_generation_retry_budget", default=None
)


class _GenerationFoundationTransport(httpx.AsyncBaseTransport):
    def __init__(self, transport, generator, config, metadata_client):
        self._transport = transport
        self._generator = generator
        self._config = config
        self._metadata_client = metadata_client

    async def handle_async_request(self, request):
        manual = self._generator._daily_workers_free_policy
        if manual is not None:
            if not manual.matches_request(self._config, request):
                raise FoundationError("Owner Workers Free route mismatch")
            route = self._generator._usage_route(self._config)
            if route is None:
                raise FoundationError("Owner Workers Free route unavailable")
            if self._generator.retry_admission is not None:
                await self._generator.retry_admission(route.kind, route.model_key)
            await self._generator._check_dispatch(self._config, self._metadata_client)
            remaining = self._generator._retry_budget().remaining
            if remaining <= 0:
                raise GenerationTransportLimitError("generation_deadline_reached")
            request.extensions["timeout"] = timeout_fields(remaining)
            # Strictly one transport call. Even a typed pre-send timeout never
            # increases the one-caption/four-frame attempt budget of this pilot.
            return await self._generator._observed_request(
                self._config, lambda: self._transport.handle_async_request(request)
            )
        # The foundation contract uses POST only to initiate inference.
        # Subsequent task-status and result fetches use GET.
        if request.method != "POST":
            return await self._transport.handle_async_request(request)

        async def send(seconds):
            request.extensions["timeout"] = timeout_fields(seconds)
            return await self._generator._observed_request(
                self._config, lambda: self._transport.handle_async_request(request)
            )

        return await self._generator._retry_inference(
            self._config, self._metadata_client, send
        )

    async def aclose(self):
        await self._transport.aclose()


_GRADIO_MAX_EVENT_STREAM = 1024 * 1024


class _GradioEventReader:
    def __init__(self, provider):
        self.provider = provider
        self.event = None
        self.buffer = bytearray()
        self.total = 0

    def feed(self, chunk: bytes) -> str | None:
        self.total += len(chunk)
        if self.total > _GRADIO_MAX_EVENT_STREAM:
            raise ProviderError(self.provider, "Spaces result too large")
        lines = chunk.split(b"\n")
        tail = lines.pop()
        for raw in lines:
            self.buffer.extend(raw)
            line = bytes(self.buffer).rstrip(b"\r")
            self.buffer.clear()
            if line.startswith(b"event:"):
                self.event = line.split(b":", 1)[1].strip()
                if self.event == b"error":
                    raise ProviderError(self.provider, "Spaces error")
            elif line.startswith(b"data:") and self.event == b"complete":
                value = json.loads(line.split(b":", 1)[1].strip())[0]["url"]
                if not isinstance(value, str) or not value:
                    raise ProviderError(self.provider, "Invalid Spaces result")
                return value
            elif not line:
                self.event = None
        self.buffer.extend(tail)
        return None


async def _gradio_terminal_result(response, provider):
    reader = _GradioEventReader(provider)
    if response.is_stream_consumed:
        # Mock/cached responses may already have the complete body in memory.
        if (url := reader.feed(response.content + b"\n")) is not None:
            return url
    else:
        if response.headers.get("content-encoding", "identity").lower() != "identity":
            raise ProviderError(provider, "Unsupported Spaces stream encoding")
        # Iterate the identity-encoded stream directly and own its iterator.
        # The HTTPX streaming context also closes the underlying response.
        async with aclosing(response.stream.__aiter__()) as chunks:
            async for chunk in chunks:
                if (url := reader.feed(chunk)) is not None:
                    return url
        if reader.buffer and (url := reader.feed(b"\n")) is not None:
            return url
    raise PendingResultError()


class PostGenerator:
    def __init__(
        self,
        settings,  # передаём явно, не с модуля
        text_model: str = DEFAULT_TEXT_MODEL_KEY,
        image_model: str = DEFAULT_IMAGE_MODEL_KEY,
        proxy: ProxyConfig | None = None,
        timeout: int = 30,
        *,
        foundation_transport_factory: (
            Callable[[], httpx.AsyncBaseTransport] | None
        ) = None,
    ):
        self._text_model = text_model
        self._image_model = image_model
        self._proxy = proxy
        self._timeout = timeout
        self._foundation_transport_factory = foundation_transport_factory
        self._daily_caption_rejected = None
        self._daily_operation_budget = None
        self._daily_generation_rejected = None
        self._free_guard = FreeOnlyGuard()
        self._foundation_policy = FoundationFreePolicy()
        self._daily_workers_free_policy = None
        self.quota_visibility = QuotaVisibility()
        self.usage: ModelUsage | None = None
        self.retry_admission = None

        self._text_registry = build_text_registry(settings)
        self._image_registry = build_image_registry(settings)

        self._text_router: dict[str, Callable] = {
            "gemini": self._generate_credential_text,
            "gigachat": self._generate_credential_text,
            "cloudflare": self._generate_foundation,
            "zveno": self._generate_foundation,
            "open_router": self._generate_openai_compat,
            "hugging_face": self._generate_openai_compat,
        }
        self._image_router: dict[str, Callable] = {
            "cloudflare": self._generate_foundation,
            "kandinsky": self._generate_foundation,
            "pollen": self._generate_pollen_image,
            "hugging_face_spaces": self._generate_hf_spaces_image,
        }

    def _make_client(self) -> httpx.AsyncClient:
        kwargs: dict = {"timeout": httpx.Timeout(min(self._timeout, 30), connect=5)}
        if self._proxy:
            kwargs["proxies"] = self._proxy.to_httpx()
        return httpx.AsyncClient(**kwargs)

    async def generate(self, prompt: str) -> GeneratedPost:
        if not prompt or not prompt.strip():
            raise ValueError("Prompt не может быть пустым")

        text_config = self._text_registry[self._text_model]
        image_config = self._image_registry[self._image_model]

        text_handler = self._text_router[text_config.provider]
        image_handler = self._image_router[image_config.provider]

        # один клиент на весь generate
        await self.preflight_pair()
        async with self._make_client() as client:
            text, image_bytes = await asyncio.gather(
                self._dispatch(text_handler, prompt, text_config, client),
                self._dispatch(image_handler, prompt, image_config, client),
            )

        return GeneratedPost(
            text=text,
            image_bytes=image_bytes,
            text_model_used=text_config.model,
            image_model_used=image_config.model,
            prompt=prompt,
        )

    async def generate_text(self, prompt: str) -> tuple[str, str]:
        """Generate text only. Returns (text, provider_name)."""
        if not prompt or not prompt.strip():
            raise ValueError("Prompt не может быть пустым")

        text_config = self._text_registry[self._text_model]
        text_handler = self._text_router[text_config.provider]
        if text_config.route_key is not None:
            status = await self.provider_status(self._text_model)
            if not status.allowed:
                await self._deny(text_config, status)

        async with self._make_client() as client:
            text = await self._dispatch(text_handler, prompt, text_config, client)

        return text, text_config.provider

    @property
    def supports_image_seed(self) -> bool:
        route = ROUTES.get(self._image_registry[self._image_model].route_key)
        return route is not None and route.supports_seed

    async def generate_image(
        self, prompt: str, *, seed: int | None = None
    ) -> tuple[bytes, str]:
        """Generate image only. Returns (image_bytes, provider_name)."""
        if not prompt or not prompt.strip():
            raise ValueError("Prompt не может быть пустым")

        image_config = self._image_registry[self._image_model]
        image_handler = self._image_router[image_config.provider]
        if seed is not None:
            if (
                not self.supports_image_seed
                or not isinstance(seed, int)
                or isinstance(seed, bool)
                or not 1 <= seed <= MAX_IMAGE_SEED
            ):
                raise ValueError("Unsupported image seed")
            image_handler = partial(image_handler, seed=seed)
        if image_config.route_key is not None:
            status = await self.provider_status(self._image_model, image=True)
            if not status.allowed:
                await self._deny(image_config, status)

        async with self._make_client() as client:
            image_bytes = await self._dispatch(
                image_handler, prompt, image_config, client
            )

        return image_bytes, image_config.provider

    async def generate_ranked_images(
        self,
        prompt: str,
        *,
        dispatch: "Dispatch",
        provider: "RankedModelScope",
        _obs=None,
    ) -> "RankedResult":
        """Internal queue-only alternative; never mutates the selected default image route."""
        # Import only on explicit private invocation. Normal stock construction and
        # public text/image fallback must not load dormant provider modules.
        from app.core.services.generation.credential_routes.modelscope_ranked import (
            PROFILE as RANKED_IMAGE_PROFILE,
        )
        from app.core.services.generation.credential_routes.modelscope_ranked import (
            RankedModelScope,
        )

        if type(provider) is not RankedModelScope:
            raise credential_text.CredentialRouteError("generation_not_authorized")
        return await provider.generate(
            prompt, dispatch, profile=RANKED_IMAGE_PROFILE, _obs=_obs
        )

    def registered_models(self):
        for image, registry in (
            (False, self._text_registry),
            (True, self._image_registry),
        ):
            for key, config in registry.items():
                yield image, key, config

    def quota_status(self, model_key: str, *, image: bool = False):
        registry = self._image_registry if image else self._text_registry
        return self.quota_visibility.observe(registry[model_key])

    async def collect_quota_status(self, model_key: str, *, image: bool = False):
        registry = self._image_registry if image else self._text_registry
        config = registry[model_key]
        adapter = {
            "open_router": OpenRouterQuotaAdapter,
            "pollen": PollinationsQuotaAdapter,
        }.get(config.provider)
        if adapter is None or not config.api_key:
            return self.quota_status(model_key, image=image)
        async with self._make_client() as client:
            return evaluate(config, await adapter().read(config, client))

    def selected_models(self):
        return (
            (False, self._text_model, self._text_registry[self._text_model]),
            (True, self._image_model, self._image_registry[self._image_model]),
        )

    async def preflight_pair(self):
        # Evaluate both before any inference. Dispatch rechecks each snapshot.
        text = self._text_registry[self._text_model]
        if text.route_key in CREDENTIAL_TEXT_MODEL_KEYS:
            await self._deny(text, self._credential_status())
        statuses = []
        for image, key, config in self.selected_models():
            statuses.append((config, await self.provider_status(key, image=image)))
        for config, status in statuses:
            if not status.allowed:
                await self._deny(config, status)

    def _bind_daily_workers_free(self, policy):
        self._daily_workers_free_policy = policy

    async def _foundation_status(self, config):
        if self._daily_workers_free_policy is not None:
            return await self._daily_workers_free_policy.status(config)
        return self._foundation_policy.status(config)

    async def provider_status(self, model_key: str, *, image: bool = False):
        registry = self._image_registry if image else self._text_registry
        config = registry[model_key]
        if config.route_key in CREDENTIAL_TEXT_MODEL_KEYS:
            return self._credential_status()
        if config.route_key is not None:
            return await self._foundation_status(config)
        async with self._make_client() as client:
            return await self._free_guard.check(config, client)

    @staticmethod
    def _credential_status():
        return FreeStatus("unsupported", "no_verified_zero_cost_policy")

    def _usage_route(self, config):
        for image, key, registered in self.registered_models():
            if registered is config:
                return ModelRoute(
                    "image" if image else "text", key, config.provider, config.model
                )
        return None

    async def record_blocker(self, reason, *, key, image=False):
        registry = self._image_registry if image else self._text_registry
        config = registry.get(key)
        if self.usage is not None and config is not None:
            await self._report_blocker(self._usage_route(config), reason)

    async def _report_blocker(self, route, reason):
        if (record := _DISPATCH_RECORD.get()) is not None:
            record.terminal_blocker = reason
            record.mark_initial_blocker()
        else:
            await self.usage.blocked(route, reason)

    async def _deny(self, config, status):
        if self.usage is not None and (route := self._usage_route(config)) is not None:
            await self._report_blocker(route, Blocker.FREE_POLICY)
        raise FreeOnlyDenied(config.provider, status)

    async def _check_dispatch(self, config, client):
        if config.route_key in CREDENTIAL_TEXT_MODEL_KEYS:
            await self._deny(config, self._credential_status())
        status = (
            await self._foundation_status(config)
            if config.route_key is not None
            else await self._free_guard.check(config, client)
        )
        if not status.allowed:
            await self._deny(config, status)

    def _retry_budget(self):
        return _RETRY_BUDGET.get() or RetryBudget(self._timeout)

    async def _observed_request(self, config, action):
        if self.usage is not None and (route := self._usage_route(config)) is not None:
            record = _DISPATCH_RECORD.get()
            return await self.usage.observe(
                route,
                action,
                on_blocked=record.mark_initial_blocker if record else None,
                defer=record.defer if record else None,
            )
        return await action()

    async def _retry_inference(self, config, client, action):
        async def revalidate():
            route = self._usage_route(config)
            if route is None:
                raise GenerationTransportLimitError("retry_route_not_registered")
            if self.retry_admission is not None:
                await self.retry_admission(route.kind, route.model_key)
            await self._check_dispatch(config, client)
            if config.route_key is not None:
                # The adapter's own private server policy was checked before the
                # first handoff; it is checked again for any transport retry.
                await self._foundation_policy.authorize(ROUTES[config.route_key])

        return await self._retry_budget().run(action, before_retry=revalidate)

    async def _infer_request(
        self, config, request, *args, metadata_client=None, **kwargs
    ):
        async def send(seconds):
            return await self._observed_request(
                config,
                lambda: request(
                    *args, **kwargs, timeout=httpx.Timeout(**timeout_fields(seconds))
                ),
            )

        return await self._retry_inference(config, metadata_client, send)

    async def _dispatch(self, handler, prompt, config, client):
        await self._check_dispatch(config, client)
        route = self._usage_route(config)
        record = _DispatchRecord()
        token = _DISPATCH_RECORD.set(record)
        budget_token = _RETRY_BUDGET.set(
            self._daily_operation_budget or RetryBudget(self._timeout)
        )
        try:
            return await handler(prompt, config, client)
        except GenerationTransportLimitError as exc:
            if (
                self.usage is not None
                and route is not None
                and not record.initial_blocker
            ):
                record.terminal_blocker = Blocker.PROVIDER_FAILURE
            raise ProviderError(config.provider, exc.reason) from None
        except DefinitiveQuotaDeniedError:
            if (
                self.usage is not None
                and route is not None
                and not record.initial_blocker
            ):
                record.terminal_blocker = Blocker.PROVIDER_LIMIT
            # The orchestration layer decides whether another slot is eligible.
            raise
        except FreeOnlyDenied:
            if (
                self.usage is not None
                and route is not None
                and not record.initial_blocker
            ):
                record.terminal_blocker = Blocker.FREE_POLICY
            raise
        except (
            ProviderError,
            httpx.HTTPError,
            ValueError,
            KeyError,
            TypeError,
            IndexError,
        ):
            if (
                self.usage is not None
                and route is not None
                and not record.initial_blocker
            ):
                record.terminal_blocker = Blocker.PROVIDER_RESULT_FAILURE
            raise
        finally:
            _RETRY_BUDGET.reset(budget_token)
            _DISPATCH_RECORD.reset(token)
            # Finish analytics after internal network deadlines have exited.
            # An outer caller's cancellation still propagates normally.
            if self.usage is not None and route is not None:
                await self.usage.flush(
                    record.pending_writes, route, record.terminal_blocker
                )

    async def _generate_credential_text(self, prompt, config, client):
        # Second, independent denial: do not inject any authorizing policy.
        try:
            if config.route_key == TextModels.GOOGLE_GEMINI_FLASH_LITE:
                return await credential_text.gemini_text(prompt, config.api_key)
            if config.route_key == TextModels.GIGACHAT_2:
                return await credential_text.gigachat_text(
                    prompt, config.api_key, scope=config.extra.get("scope")
                )
        except credential_text.CredentialRouteError:
            raise FreeOnlyDenied(config.provider, self._credential_status()) from None
        raise FreeOnlyDenied(config.provider, self._credential_status())

    async def _generate_foundation(self, prompt, config, client, *, seed=None):
        # Policy is server-owned; no request/config boolean, DB enable, or estimate
        # supplies billing authorization. No discovery or auth HTTP is performed.
        try:
            credentials = Credentials(config.api_key, config.account_id)
            registry = ProviderRegistry(
                transport=_GenerationFoundationTransport(
                    (
                        self._foundation_transport_factory()
                        if self._foundation_transport_factory is not None
                        else httpx.AsyncHTTPTransport(retries=0)
                    ),
                    self,
                    config,
                    client,
                ),
                policy=self._daily_workers_free_policy or self._foundation_policy,
                caption_rejected=self._daily_caption_rejected,
                generation_rejected=self._daily_generation_rejected,
            )
            try:
                # The transport wait stops at response headers. The enclosing
                # budget also caps body streaming, decode, and status polling.
                async with asyncio.timeout(
                    self._retry_budget().remaining
                    if self._daily_operation_budget is None
                    else None
                ):
                    result = await registry.generate(
                        config.route_key,
                        prompt,
                        credentials,
                        **({"seed": seed} if seed is not None else {}),
                    )
            except TimeoutError:
                raise GenerationTransportLimitError(
                    "generation_deadline_reached"
                ) from None
            return result.data if isinstance(result, Image) else result
        except FoundationError:
            raise ProviderError(
                config.provider, "foundation_dispatch_denied_or_failed"
            ) from None

    async def _generate_openai_compat(
        self, prompt: str, config: APIConfig, client: httpx.AsyncClient
    ) -> str:
        try:
            response = await self._infer_request(
                config,
                client.post,
                config.url,
                metadata_client=client,
                headers={"Authorization": f"Bearer {config.api_key}"},
                json={
                    "model": config.model,
                    "messages": [{"role": "user", "content": prompt}],
                },
            )
            response.raise_for_status()
            return response.json()["choices"][0]["message"]["content"]
        except httpx.HTTPStatusError as e:
            raise ProviderError(config.provider, f"HTTP {e.response.status_code}")
        except httpx.RequestError:
            raise ProviderError(config.provider, "connection_failed")

    async def _generate_pollen_image(
        self, prompt: str, config: APIConfig, client: httpx.AsyncClient
    ) -> bytes:
        from urllib.parse import quote

        try:
            url = f"{config.url}{quote(prompt)}"
            headers = {"Authorization": f"Bearer {config.api_key}"}
            params = {"model": config.model}

            response = await self._infer_request(
                config,
                client.get,
                url,
                metadata_client=client,
                headers=headers,
                params=params,
            )
            response.raise_for_status()
            return response.content
        except httpx.HTTPStatusError as e:
            raise ProviderError(config.provider, f"HTTP {e.response.status_code}")
        except httpx.RequestError:
            raise ProviderError(config.provider, "connection_failed")

    async def _generate_hf_spaces_image(
        self, prompt: str, config: APIConfig, client: httpx.AsyncClient
    ) -> bytes:
        extra = config.extra
        try:
            response = await self._infer_request(
                config,
                client.post,
                config.url,
                metadata_client=client,
                headers={
                    "Authorization": f"Bearer {config.api_key}",
                    "Content-Type": "application/json",
                },
                json={
                    "data": [
                        prompt,
                        "",
                        0,
                        True,
                        extra.get("width", 1024),
                        extra.get("height", 1024),
                        0.0,
                        extra.get("steps", 2),
                    ]
                },
            )
            response.raise_for_status()
            event_id = response.json()["event_id"]
            if not isinstance(event_id, str) or not re.fullmatch(
                r"[A-Za-z0-9_-]{1,128}", event_id
            ):
                raise ProviderError(config.provider, "invalid_event_id")

            base = "https://needchat-img-model.hf.space"

            async def accepted_result(seconds):
                async with client.stream(
                    "GET",
                    f"{base}/gradio_api/call/infer/{event_id}",
                    headers={
                        "Authorization": f"Bearer {config.api_key}",
                        "Accept-Encoding": "identity",
                    },
                    timeout=httpx.Timeout(**timeout_fields(seconds)),
                ) as sse:
                    sse.raise_for_status()
                    return await _gradio_terminal_result(sse, config.provider)

            budget = self._retry_budget()
            image_url = await budget.run(accepted_result, accepted_read=True)
            async with asyncio.timeout(budget.remaining):
                img_response = await client.get(image_url)
                img_response.raise_for_status()
                return img_response.content

        except ProviderError:
            raise
        except httpx.HTTPStatusError as e:
            raise ProviderError(config.provider, f"HTTP {e.response.status_code}")
        except httpx.RequestError:
            raise ProviderError(config.provider, "connection_failed")

        raise ProviderError(config.provider, "No complete event received")
