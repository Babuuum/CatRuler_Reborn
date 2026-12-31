"""Private, explicitly synthetic regeneration protocol. No real transport factory."""

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID
from weakref import WeakSet

import httpx
from sqlalchemy import text

from app.core.services.generation.post_generator import APIConfig, PostGenerator
from app.core.services.generation.provider_foundation.adapters import ProviderError
from app.core.services.generation.provider_foundation.routes import ROUTES
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.services.catruler_daily import cat_caption_prompt, cat_prompt
from app.services.catruler_workers_free import DAILY_PAIR, DailyWorkersFreePolicy
from app.services.cloudflare_billing_evidence import BillingFreeProof

from .derivative_admission import require
from .derivative_regenerate_r4a import (
    _ARGS,
    RegenerationScopeTicketV4,
    _compact,
    _configure,
    _hex,
    _uuid,
    claim_regeneration_r4a,
    verify_regeneration_r4a,
)
from .derivative_regenerate_r4b1 import _claim_params
from .domain import digest
from .generation_adapter import (
    GenerationObservation,
    _ObservedGenerationTransport,
    image_fingerprint,
    item_bytes,
)
from .prep_worker import DirectFreeAuthority
from .runtime import RuntimeSpec

_LIMITS = ",:deployment_until,:free_until,:billing_until"
_CLAIM = _ARGS + ",:owner,:claim_at,:lease,:claim_deployment_until,:day,:used"
_START = _CLAIM + _LIMITS + ",:attempt_nonce"
_SLOT = _START + ",:start_id"
_RESERVE = _SLOT + ",:ordinal"
_FENCE = _SLOT + ",:reservation_nonce,:ordinal"
_RESULT = _SLOT + ",:reservation_nonce,:fence_id,:request_sha,:ordinal"
_TOKEN = "synthetic-only-b2-no-real-credential"
_ISSUE = object()


@dataclass(frozen=True, repr=False)
class SyntheticBillingObservationV4:
    provider: str
    account_id: str
    dashboard_status: str
    machine_status: str
    dashboard_observed_at: datetime
    zero_cost_guaranteed: bool
    machine_verified_at: datetime | None = None
    machine_expires_at: datetime | None = None


@dataclass(frozen=True, repr=False)
class SyntheticB2Fixture:
    observation: SyntheticBillingObservationV4
    billing: BillingFreeProof
    authority: DirectFreeAuthority
    mock_handler: object


@dataclass(frozen=True, repr=False)
class RegeneratedRecipeV4:
    account: str
    slot: str
    prompts: tuple
    prompt_sha: tuple
    seeds: tuple
    item_hashes: tuple
    new_recipe_sha: str
    source_recipe_sha: str
    occurrence: UUID
    plan_hash: str

    def item(self, k):
        require(type(k) in (int,) and 0 <= k <= 4)
        kind = "text" if k == 0 else "image"
        route = ROUTES[DAILY_PAIR[kind]]
        return kind, route.key, route.model, self.seeds[k - 1] if k else None

    def fingerprint(self, k):
        return _compact(
            (
                "catruler-derivative-regeneration-item-v4",
                4,
                self.new_recipe_sha,
                str(self.occurrence),
                self.plan_hash,
                k,
                self.prompt_sha[k],
                self.account,
                self.item(k),
            )
        )

    def wire_sha(self, k):
        _, route, model, seed = self.item(k)
        return _compact(
            (
                "catruler-derivative-regeneration-wire-v4",
                4,
                self.new_recipe_sha,
                str(self.occurrence),
                self.plan_hash,
                k,
                self.item_hashes[k],
                self.prompt_sha[k],
                self.account,
                route,
                model,
                seed,
                "POST",
                "https://api.cloudflare.com",
            )
        )

    def valid(self):
        return (
            bool(re.fullmatch(r"[0-9]{8}-[0-9]{2}", self.slot))
            and self.prompts
            == (cat_caption_prompt(self.slot),) + (cat_prompt(self.slot),) * 4
            and self.prompt_sha == tuple(digest(p.encode()) for p in self.prompts)
            and all(0 < len(p.encode()) <= 16384 for p in self.prompts)
            and len(self.seeds) == 4
            and len(set(self.seeds)) == 4
            and all(type(v) in (int,) and 1 <= v <= 2147483647 for v in self.seeds)
            and all(
                _hex(v)
                for v in (self.new_recipe_sha, self.source_recipe_sha, self.plan_hash)
            )
            and self.item_hashes == tuple(self.fingerprint(k) for k in range(5))
        )


class _Cap:
    __slots__ = ("issuer", "stage", "values", "__weakref__")

    def __init__(self, sentinel, issuer, stage, values):
        require(sentinel is _ISSUE)
        object.__setattr__(self, "issuer", issuer)
        object.__setattr__(self, "stage", stage)
        object.__setattr__(self, "values", values)

    def __setattr__(self, *_):
        raise AttributeError("private capability")

    def __delattr__(self, *_):
        raise AttributeError("private capability")

    def __reduce__(self):
        raise TypeError("private capability")

    def __reduce_ex__(self, _):
        raise TypeError("private capability")

    def __copy__(self):
        raise TypeError("private capability")

    def __deepcopy__(self, _):
        raise TypeError("private capability")

    def __repr__(self):
        return "<private synthetic B2 capability>"


class MockOnlyPostGenerator(PostGenerator):
    def _make_client(self):
        async def deny_all(_request):
            raise ProviderError("inert outer transport denied")

        return httpx.AsyncClient(
            transport=httpx.MockTransport(deny_all),
            trust_env=False,
            follow_redirects=False,
            timeout=httpx.Timeout(min(self._timeout, 30), connect=5),
        )


def _unique_pairs(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


async def _body_matches(request, recipe, k):
    raw = await request.aread()
    require(len(raw) <= 32768)
    ct = request.headers.get("content-type", "")
    if k == 0:
        require(ct == "application/json")
        doc = json.loads(raw, object_pairs_hook=_unique_pairs)
        require(
            doc
            == {
                "messages": [{"role": "user", "content": recipe.prompts[0]}],
                "chat_template_kwargs": {"enable_thinking": False},
                "max_completion_tokens": 160,
            }
            and type(doc["chat_template_kwargs"]["enable_thinking"]) in (bool,)
            and type(doc["max_completion_tokens"]) in (int,)
        )
    else:
        boundary = re.fullmatch(r"multipart/form-data; boundary=([0-9a-f]{32})", ct)
        require(boundary is not None)
        chunks = raw.split(b"--" + boundary[1].encode())
        require(len(chunks) == 4 and chunks[0] == b"" and chunks[-1] == b"--\r\n")
        fields = {}
        for chunk in chunks[1:-1]:
            require(chunk.startswith(b"\r\n") and chunk.endswith(b"\r\n"))
            header, sep, value = chunk[2:-2].partition(b"\r\n\r\n")
            match = re.fullmatch(
                rb'Content-Disposition: form-data; name="(prompt|seed)"', header
            )
            require(sep and match is not None and match[1] not in fields)
            fields[match[1]] = value
        require(
            fields
            == {
                b"prompt": recipe.prompts[k].encode(),
                b"seed": str(recipe.seeds[k - 1]).encode(),
            }
        )


class RegenerationB2:
    """Direct synthetic fixture owner/worker binding. Reports never mint capabilities."""

    def __init__(self, runtime, scope, fixture, *, catalog_version="r4b2"):
        require(type(catalog_version) in (str,) and catalog_version in ("r4b2", "r4c"))
        self.catalog_version = catalog_version
        self.runtime, self.scope, self.fixture = runtime, scope, fixture
        self.engine = runtime.engine
        self._issued = WeakSet()
        self._stored_pixels = set()
        require(self.matches())
        self.policy = DailyWorkersFreePolicy(
            runtime.spec.generation_account,
            self._read,
            billing_proof=self._billing,
            plan_hash=runtime.spec.plan_hash(),
        )

    def matches(self):
        s = self.runtime.spec
        if self.catalog_version == "r4c":
            from .derivative_regenerate_r4c import (
                SyntheticRegenerationVKRoles,
                SyntheticRegenerationVKTransportFactory,
            )

            if (
                type(self.runtime.roles) is not SyntheticRegenerationVKRoles
                or not self.runtime.roles.matches(s)
                or type(self.runtime.transport_factory)
                is not SyntheticRegenerationVKTransportFactory
            ):
                return False
        return (
            type(self.scope) is RegenerationScopeTicketV4
            and self.catalog_version in ("r4b2", "r4c")
            and type(s) in (RuntimeSpec,)
            and s.valid()
            and not s.stock()
            and s.derivative_mode == "regenerate"
            and s.database == "cancellation_fixture"
            and s.host == "synthetic-host"
            and s.schema == "publication_f6"
            and s.db_role == "catruler_queue_worker"
            and s.entry_source
            == "app.publication_queue.deployment_resolver:resolve_runtime"
            and self.runtime._admin_prep is None
            and self.runtime._reuse_scope is None
            and type(self.fixture) is SyntheticB2Fixture
            and type(self.fixture.observation) is SyntheticBillingObservationV4
            and type(self.fixture.billing) in (BillingFreeProof,)
            and type(self.fixture.authority) in (DirectFreeAuthority,)
            and callable(self.fixture.mock_handler)
            and (
                self.scope.target,
                self.scope.due,
                self.scope.occurrence,
                self.scope.plan_hash,
                self.scope.request_id,
                self.scope.approval_id,
            )
            == (
                s.target,
                s.due,
                s.occurrence,
                s.plan_hash(),
                s.derivative_request_id,
                s.derivative_approval_id,
            )
            and not self.engine.echo
            and self.engine.sync_engine.hide_parameters
        )

    async def _read(self, account):
        return (
            self.fixture.observation
            if account == self.fixture.observation.account_id
            else None
        )

    async def _billing(self):
        return self.fixture.billing

    def _config(self, kind):
        route = ROUTES[DAILY_PAIR[kind]]
        return APIConfig(
            url="",
            api_key=_TOKEN,
            model=route.model,
            provider="cloudflare",
            route_key=route.key,
            account_id=self.runtime.spec.generation_account,
        )

    def _mint(self, stage, *values):
        cap = _Cap(_ISSUE, self, stage, values)
        self._issued.add(cap)
        return cap

    def _check(self, cap, stage):
        require(
            type(cap) is _Cap
            and cap.issuer is self
            and cap.stage == stage
            and cap in self._issued
        )

    def _take(self, cap, stage):
        self._check(cap, stage)
        self._issued.remove(cap)
        return cap.values

    async def report(self):
        require(self.matches())
        report_name = (
            "report_regeneration_r4c_prep_v4"
            if self.catalog_version == "r4c"
            else "report_regeneration_b2_v4"
        )
        async with self.engine.begin() as conn:
            await _configure(
                conn, worker=True, read_only=True, catalog_version=self.catalog_version
            )
            row = (
                await conn.execute(
                    text(f"SELECT * FROM publication_f6.{report_name}({_ARGS})"),
                    self.scope.params(),
                )
            ).one_or_none()
        require(row is not None)
        return row

    async def gate(self, phase, prefix=None):
        row = await self.report()
        spec = self.runtime.spec
        now = row.observed_at
        require(
            row.within_window is True
            and row.stage == phase
            and (prefix is None or row.prefix == prefix)
            and spec.prepare_at <= now < spec.due
        )
        proof = await self.runtime._validated_deployment_proof(spec, now)
        b = self.fixture.billing
        a = self.fixture.authority
        require(
            b.current(spec.generation_account, spec.plan_hash(), now)
            and type(a.valid_until) is datetime
            and a.valid_until.tzinfo is UTC
            and now < a.valid_until <= now + timedelta(minutes=5)
            and a.permits(SimpleNamespace(account=spec.generation_account), now)
        )
        for kind in DAILY_PAIR:
            require((await self.policy.status(self._config(kind))).allowed)
            await self.policy.authorize(ROUTES[DAILY_PAIR[kind]])
        # Re-read DB clock and exact stage after proof/policy awaits, before
        # any mock outer constructor or durable mutation. SQL independently
        # narrows every gate against the actual immutable lease/bound.
        latest = await self.report()
        require(
            latest.stage == phase
            and latest.within_window is True
            and (prefix is None or latest.prefix == prefix)
            and spec.prepare_at <= latest.observed_at < spec.due
            and all(
                type(v) is datetime
                and v.tzinfo is UTC
                and latest.observed_at < v <= latest.observed_at + timedelta(minutes=5)
                for v in (proof.valid_until, a.valid_until, b.expires)
            )
            and b.current(spec.generation_account, spec.plan_hash(), latest.observed_at)
            and a.permits(
                SimpleNamespace(account=spec.generation_account), latest.observed_at
            )
        )
        return dict(
            deployment_until=proof.valid_until,
            free_until=a.valid_until,
            billing_until=b.expires,
        )

    async def ready_proof(self):
        row = await self.report()
        spec = self.runtime.spec
        require(
            row.stage == "ready"
            and row.prefix == 5
            and row.within_window is True
            and spec.prepare_at <= row.observed_at < spec.deadline
        )
        proof = await self.runtime._validated_deployment_proof(spec, row.observed_at)
        latest = await self.report()
        require(
            latest.stage == "ready"
            and latest.prefix == 5
            and latest.within_window is True
            and spec.prepare_at <= latest.observed_at < spec.deadline
            and type(proof.valid_until) is datetime
            and proof.valid_until.tzinfo is UTC
            and latest.observed_at
            < proof.valid_until
            <= latest.observed_at + timedelta(minutes=5)
        )
        return True

    async def preflight(self):
        row = await self.report()
        require(row.stage in ("pending", "claimed", "ready"))
        if row.stage == "ready":
            await self.ready_proof()
        else:
            await self.gate(row.stage)
        return row.stage

    async def claim(self):
        limits = await self.gate("pending", 0)
        status, ticket = await claim_regeneration_r4a(
            self.engine,
            self.scope,
            limits["deployment_until"],
            catalog_version=self.catalog_version,
        )
        if status == "prep_budget_exhausted":
            return status, None
        require(status == "regen-prep-claimed-r4a" and ticket.scope == self.scope)
        return "prep_claimed", self._mint("claim", ticket)

    async def verify(self, cap):
        self._check(cap, "claim")
        await self.gate("claimed", 0)
        return await verify_regeneration_r4a(
            self.engine, cap.values[0], catalog_version=self.catalog_version
        )

    async def _call(self, conn, name, args, p, *, row=False):
        # Only private, literal routine names.
        result = await conn.execute(
            text(f"SELECT {'* FROM ' if row else ''}publication_f6.{name}({args})"), p
        )
        return result.one_or_none() if row else result.scalar_one()

    async def _tx(self, name, args, p, *, read_only=False):
        async with self.engine.begin() as c:
            await _configure(
                c,
                worker=True,
                read_only=read_only,
                catalog_version=self.catalog_version,
            )
            value = await self._call(c, name, args, p)
            require(value is not None and value is not False)
        return value

    async def start(self, cap):
        (claim,) = self._take(cap, "claim")
        limits = await self.gate("claimed", 0)
        p = _claim_params(claim) | limits
        async with self.engine.begin() as c:
            await _configure(c, worker=True, catalog_version=self.catalog_version)
            ident = (
                await c.execute(
                    text(
                        "SELECT pg_backend_pid(),pg_current_xact_id()::text,backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid() AND datname=current_database() AND usename=session_user"
                    )
                )
            ).one()
            nonce = await self._tx(
                "begin_regeneration_prepare_b2_v4",
                _CLAIM + _LIMITS + ",:pid,:xid,:backend_start",
                p | dict(pid=ident[0], xid=ident[1], backend_start=ident[2]),
            )
            nonce = UUID(str(nonce))
            require(_uuid(nonce))
            p |= await self.gate("attempt_db_only", 0)
            p["attempt_nonce"] = nonce
            r = await self._call(
                c, "start_regeneration_prepare_b2_v4", _START, p, row=True
            )
            require(r is not None)
            start_id = UUID(str(r.start_id))
            require(_uuid(start_id))
            recipe = RegeneratedRecipeV4(
                r.account,
                r.old_slot,
                tuple(r.prompts),
                tuple(r.prompt_sha),
                tuple(r.new_seeds),
                tuple(r.item_hashes),
                r.new_recipe_sha,
                r.source_recipe_sha,
                self.scope.occurrence,
                self.scope.plan_hash,
            )
            require(
                recipe.account == self.runtime.spec.generation_account
                and recipe.valid()
            )
        return self._mint("next", claim, nonce, start_id, recipe, 0)

    async def reserve(self, cap):
        claim, nonce, start, recipe, k = self._take(cap, "next")
        require(0 <= k <= 4)
        p = (
            _claim_params(claim)
            | await self.gate("planned", k)
            | dict(attempt_nonce=nonce, start_id=start, ordinal=k)
        )
        rn = await self._tx("reserve_regeneration_item_b2_v4", _RESERVE, p)
        rn = UUID(str(rn))
        require(_uuid(rn))
        return self._mint("reserved", claim, nonce, start, recipe, k, rn)

    async def generate(self, cap):
        claim, nonce, start, recipe, k, rn = self._take(cap, "reserved")
        require(recipe.valid())
        p = _claim_params(claim) | dict(
            attempt_nonce=nonce, start_id=start, ordinal=k, reservation_nonce=rn
        )
        await self.gate("reserved", k)
        observation = GenerationObservation()
        leaf = None
        entered = False
        http_status = None
        route = recipe.item(k)[1]
        kind, _, _, seed = recipe.item(k)
        called = False

        async def before_wire():
            nonlocal leaf
            require(leaf is None)
            f = await self._tx(
                "fence_regeneration_wire_b2_v4",
                _FENCE,
                p | await self.gate("reserved", k),
            )
            f = UUID(str(f))
            require(_uuid(f))
            # A delayed commit ACK must not permit construction of a mock
            # leaf on proof that expired after the durable possible-wire row.
            await self.gate("possible_wire", k)
            leaf = self._mint("leaf", f)

        def factory():
            require(leaf is not None)
            self._check(leaf, "leaf")

            async def handle(req):
                nonlocal entered, http_status
                (f,) = self._take(leaf, "leaf")
                require(self.policy.matches_request(self._config(kind), req))
                await _body_matches(req, recipe, k)
                current = (
                    p
                    | await self.gate("possible_wire", k)
                    | dict(fence_id=f, request_sha=recipe.wire_sha(k))
                )
                require(
                    await self._tx(
                        "current_regeneration_wire_b2_v4",
                        _RESULT,
                        current,
                        read_only=True,
                    )
                    is True
                )
                entered = True
                response = await self.fixture.mock_handler(req)
                require(type(response) is httpx.Response)
                http_status = response.status_code
                return response

            return httpx.MockTransport(handle)

        settings = SimpleNamespace(
            CLOUDFLARE_API_TOKEN=_TOKEN,
            CLOUDFLARE_ACCOUNT_ID=recipe.account,
            OPEN_ROUTER_API_KEY="",
            HUGGING_FACE_API_KEY="",
            POLLEN_API_KEY="",
        )
        gen = MockOnlyPostGenerator(
            settings,
            text_model=DAILY_PAIR["text"],
            image_model=DAILY_PAIR["image"],
            foundation_transport_factory=lambda: _ObservedGenerationTransport(
                factory, before_wire, observation
            ),
        )
        gen._bind_daily_workers_free(self.policy)
        gen._daily_generation_rejected = lambda reason: setattr(
            observation, "generation_reason", reason
        )
        if k == 0:
            gen._daily_caption_rejected = lambda reason: setattr(
                observation, "caption_reason", reason
            )

        async def consume(actual_kind, actual_route):
            nonlocal called
            require(not called and (actual_kind, actual_route) == (kind, route))
            called = True

        gen.retry_admission = consume
        try:
            async with asyncio.timeout(30):
                if k == 0:
                    result, provider = await gen.generate_text(recipe.prompts[k])
                else:
                    result, provider = await gen.generate_image(
                        recipe.prompts[k], seed=seed
                    )
            require(
                called
                and provider == "cloudflare"
                and entered
                and http_status is not None
                and 200 <= http_status <= 299
            )
            payload = item_bytes(k, result, caption_version=2)
            pixel = image_fingerprint(payload) if k else None
            require(k == 0 or pixel not in self._stored_pixels)
            status = "ready"
        except DefinitiveQuotaDeniedError:
            require(called and entered and http_status == 429)
            status, payload, pixel = "free_cap_exhausted", None, None
        require(leaf is not None and leaf not in self._issued)
        return self._mint(
            "parsed",
            claim,
            nonce,
            start,
            recipe,
            k,
            rn,
            leaf.values[0],
            status,
            payload,
            pixel,
            http_status,
        )

    async def store(self, cap):
        claim, nonce, start, recipe, k, rn, f, status, payload, pixel, http_status = (
            self._take(cap, "parsed")
        )
        p = (
            _claim_params(claim)
            | await self.gate("possible_wire", k)
            | dict(
                attempt_nonce=nonce,
                start_id=start,
                reservation_nonce=rn,
                fence_id=f,
                request_sha=recipe.wire_sha(k),
                ordinal=k,
                status=status,
                payload=payload,
                pixel_sha=pixel,
                handler=True,
                http=http_status,
            )
        )
        r = await self._tx(
            "store_regeneration_result_b2_v4",
            _RESULT + ",:status,:payload,:pixel_sha,:handler,:http",
            p,
        )
        require(_uuid(UUID(str(r))))
        if status != "ready":
            return None
        if k:
            require(pixel not in self._stored_pixels)
            self._stored_pixels.add(pixel)
        return self._mint("next", claim, nonce, start, recipe, k + 1)

    async def finish(self, cap):
        claim, nonce, start, recipe, k = self._take(cap, "next")
        require(k == 5)
        p = (
            _claim_params(claim)
            | await self.gate("all_stored", 5)
            | dict(attempt_nonce=nonce, start_id=start)
        )
        async with self.engine.begin() as c:
            await _configure(c, worker=True, catalog_version=self.catalog_version)
            r = await self._call(c, "load_regeneration_ready_b2_v4", _SLOT, p, row=True)
            require(r is not None and _uuid(UUID(str(r.origin_id))))
            payloads = (bytes(r.caption),) + tuple(bytes(x) for x in r.frame_bytes)
            require(
                len(payloads) == 5
                and tuple(r.item_sha) == recipe.item_hashes
                and tuple(r.payload_sha) == tuple(digest(v) for v in payloads)
                and tuple(r.payload_lengths) == tuple(len(v) for v in payloads)
                and item_bytes(0, payloads[0].decode("utf-8"), caption_version=2)
                == payloads[0]
            )
            pixels = tuple(image_fingerprint(v) for v in payloads[1:])
            require(len(set(pixels)) == 4 and pixels == tuple(r.pixel_sha))
            refreshed = await self.gate("all_stored", 5)
            require(min(refreshed.values()) >= r.origin_until)
            require(
                await self._call(
                    c,
                    "finish_regeneration_ready_b2_v4",
                    _SLOT + ",:origin_id",
                    p | refreshed | dict(origin_id=r.origin_id),
                )
                is True
            )
        return "prepared"

    async def prepare(self, cap):
        current = await self.start(cap)
        for _ in range(5):
            current = await self.store(await self.generate(await self.reserve(current)))
            if current is None:
                return "free_cap_exhausted"
        return await self.finish(current)
