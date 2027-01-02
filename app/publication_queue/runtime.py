"""Explicit, single-occurrence service composition; import has no side effects."""

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum
from time import time
from uuid import UUID

import httpx
from sqlalchemy import text

from app.core.services.posters.poster import Platform, VKAdapter
from app.services.catruler_workers_free import DailyWorkersFreePolicy

from . import admin_prep, provider_wire_trace, vk_identity, vk_temp
from .admin_prep_ticket import AdminPrepTicket
from .caption_fallback import CaptionFallback
from .domain import Claim, Evidence, Slot, digest, utc
from .generation_adapter import DailyGeneration
from .prep_worker import DirectFreeAuthority, GenerationQueue, PreparationWorker
from .repository import _IDENTITY_PREDECESSOR, _PREDECESSOR
from .runtime_vk import (
    AuthAdmissionError,
    BoundVKTransport,
    CommunityAuthProbe,
    PhotoRole,
    VerifiedReadRole,
    WallRead,
    role_secret,
)
from .stock_ticket import MARKER as STOCK_MARKER
from .stock_timing import AUTH_COMMUNITY_SECONDS, AUTH_WORK_SECONDS, CLAIM_WINDOW
from .stock_timing import LEAD as STOCK_LEAD
from .stock_timing import remaining as stock_remaining
from .vk_diagnostics import (
    Guard,
    Mark,
    denied,
    failed,
    headers,
    mark,
    temp_headers,
    temp_request,
)
from .vk_queue import VKQueue, diagnostic_schema_ready, identity_schema_ready
from .vk_worker import VKWorker


class AdminPrepPhase(Enum):
    """Explicit, disjoint read/admission phases for one-shot preparation."""

    BOOTSTRAP = False
    POST_FENCE = True


class RuntimeDeniedError(Exception):
    """No credentials, paths or exceptions are returned to operators."""


class BillingEvidenceBlockedError(RuntimeDeniedError):
    """The admitted Billing Read operation failed closed; do not retry this slot."""


def require(condition):
    if not condition:
        raise RuntimeDeniedError("runtime_not_admitted")


DERIVATIVE_FIELDS = frozenset(
    {
        "derivative_version",
        "derivative_mode",
        "derivative_request_id",
        "derivative_request_digest",
        "derivative_approval_id",
    }
)


@dataclass(frozen=True)
class RuntimeSpec:
    source: str
    image: str
    host: str
    schema: str
    database: str
    db_role: str
    restore_floor: int
    target: str
    owner: UUID
    channel: UUID
    group: int
    photo_account: str
    generation_account: str
    occurrence: UUID
    due: datetime
    deadline: datetime
    epoch: int
    photo_source: str
    wall_source: str
    reader_source: str
    entry_source: str
    enabled: bool = False
    identity_policy_version: int | None = None
    identity_source_tree: str | None = None
    derivative_version: int | None = None
    derivative_mode: str | None = None
    derivative_request_id: UUID | None = None
    derivative_request_digest: str | None = None
    derivative_approval_id: UUID | None = None
    stock_version: str | None = None
    photo_album_id: int | None = None

    def marked_stock(self):
        return self.stock_version == STOCK_MARKER and self.stock()

    def stock(self) -> bool:
        return all(getattr(self, name) is None for name in DERIVATIVE_FIELDS)

    def derivative_valid(self) -> bool:
        return self.stock() or (
            type(self.derivative_version) in (int,)
            and self.derivative_version == 2
            and type(self.derivative_mode) in (str,)
            and self.derivative_mode in ("reuse", "regenerate")
            and type(self.derivative_request_id) is UUID
            and bool(self.derivative_request_id.int)
            and type(self.derivative_approval_id) is UUID
            and bool(self.derivative_approval_id.int)
            and type(self.derivative_request_digest) in (str,)
            and re.fullmatch(r"[a-f0-9]{64}", self.derivative_request_digest)
            is not None
            and self.identity_policy_version == vk_identity.VERSION
        )

    def protected_fields(self):
        """Stock descriptors keep the exact pre-derivative wire field set."""
        fields = vars(self).copy()
        if self.stock_version is None:
            fields.pop("stock_version")
        if self.photo_album_id is None:
            fields.pop("photo_album_id")
        if self.stock():
            for name in DERIVATIVE_FIELDS:
                fields.pop(name)
        return fields

    def valid(self) -> bool:
        return bool(
            self.enabled is True
            and self.derivative_valid()
            and (
                self.photo_album_id is None
                or (
                    self.marked_stock()
                    and self.identity_policy_version == vk_identity.VERSION
                    and type(self.photo_album_id) in (int,)
                    and 0 < self.photo_album_id < 2**63
                )
            )
            and (
                self.stock_version is None
                or (
                    self.marked_stock()
                    and self.identity_policy_version == vk_identity.VERSION
                )
            )
            and re.fullmatch(r"[a-f0-9]{40}", self.source)
            and re.fullmatch(r"sha256:[a-f0-9]{64}", self.image)
            and (
                (
                    self.identity_policy_version is None
                    and self.identity_source_tree is None
                )
                or (
                    type(self.identity_policy_version) in (int,)
                    and self.identity_policy_version == vk_identity.VERSION
                    and self.db_role == "catruler_queue_worker"
                    and type(self.identity_source_tree) in (str,)
                    and re.fullmatch(r"[a-f0-9]{40}", self.identity_source_tree)
                )
            )
            and self.schema == "publication_f6"
            and all(
                type(value) in (str,)
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value)
                for value in (
                    self.host,
                    self.database,
                    self.db_role,
                    self.target,
                    self.photo_source,
                    self.wall_source,
                    self.reader_source,
                    self.entry_source,
                )
            )
            and len(
                {
                    self.photo_source,
                    self.wall_source,
                    self.reader_source,
                    self.entry_source,
                }
            )
            == 4
            and all(
                type(value) in (UUID,) and value.int
                for value in (self.owner, self.channel, self.occurrence)
            )
            and all(
                type(value) in (int,) and 0 < value < 2**31
                for value in (self.group, self.epoch, self.restore_floor)
            )
            and re.fullmatch(r"[1-9][0-9]{0,18}", self.photo_account)
            and re.fullmatch(r"[a-f0-9]{32}", self.generation_account)
            and self.due.utcoffset() == timedelta(0)
            and self.deadline.utcoffset() == timedelta(0)
            and timedelta(0) < self.deadline - self.due <= timedelta(minutes=5)
        )

    @property
    def prepare_at(self):
        return self.due - timedelta(seconds=STOCK_LEAD if self.marked_stock() else 600)

    def plan_hash(self):
        fields = self.protected_fields()
        if self.identity_policy_version is None and self.identity_source_tree is None:
            fields.pop("identity_policy_version")
            fields.pop("identity_source_tree")
        return digest(
            json.dumps(
                {key: str(value) for key, value in fields.items()},
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        )

    def identity_policy(self):
        if self.identity_policy_version is None:
            return None
        return vk_identity.IdentityPolicy(
            self.occurrence,
            self.plan_hash(),
            self.source,
            self.identity_source_tree,
            self.image,
            self.identity_policy_version,
        )


@dataclass(frozen=True)
class DeploymentProof:
    plan_hash: str
    source: str
    image: str
    host: str
    restore_generation: int
    old_publisher_disabled: bool
    exclusive_authority: bool
    valid_until: datetime
    identity_source_tree: str | None = None


@dataclass(frozen=True)
class ProviderRole:
    source: str
    settings: object = field(repr=False)
    policy: DailyWorkersFreePolicy = field(repr=False)
    authority: Callable[[], Awaitable[DirectFreeAuthority]] = field(repr=False)
    caption_roles: tuple | None = field(default=None, repr=False)


@dataclass(frozen=True)
class RoleBindings:
    provider: Callable[[], Awaitable[ProviderRole]] = field(repr=False)
    photo: Callable[[], Awaitable[object]] = field(repr=False)
    community: Callable[[], Awaitable[object]] = field(repr=False)
    reader: Callable[..., Awaitable[object]] = field(repr=False)


class _GatedTransport(httpx.AsyncBaseTransport):
    def __init__(self, check, factory, *, check_request=None):
        self._check, self._factory = check, factory
        self._check_request = check_request
        self._inner = None

    async def handle_async_request(self, request):
        mark(Mark.GATE)
        try:
            await self._check()
            if self._check_request is not None:
                await self._check_request(self, request)
        except RuntimeDeniedError:
            denied(Guard.SCOPE_DENIED)
            raise
        mark(Mark.GATE_OK)
        if self._inner is None:
            mark(Mark.FACTORY)
            self._inner = self._factory()
        handle = self._inner.handle_async_request
        try:
            vk_temp.enter_inner(self, request, self._inner)
        except vk_temp.AliasError:
            # The leaf may alias a previously owned transport. Never close a
            # borrowed leaf from the fresh wrapper.
            self._inner = None
            raise
        vk_identity.enter_inner(self, request)
        mark(Mark.INNER)
        temp_request(request)
        try:
            response = await handle(request)
        except BaseException as exc:
            failed(exc)
            raise
        if isinstance(response, httpx.Response):
            headers(response.status_code)
            temp_headers(response)
        return response

    async def aclose(self):
        if self._inner is not None:
            await self._inner.aclose()


def direct_transport():
    return httpx.AsyncHTTPTransport(retries=0, verify=True, trust_env=False)


class Runtime:
    def __init__(
        self,
        spec,
        engine,
        prove,
        roles,
        *,
        transport_factory=direct_transport,
        clock=lambda: datetime.now(UTC),
        close=None,
        bind_photo=None,
        shared_photo=False,
        provider_trace_sink=None,
    ):
        self.spec, self.engine, self.prove, self.roles = spec, engine, prove, roles
        self.transport_factory, self.clock = transport_factory, clock
        self._close = close
        self._bind_photo = bind_photo
        self._shared_photo = shared_photo
        self._provider_trace_sink = provider_trace_sink
        self._admin_prep = None
        self._regeneration_b2 = None
        self._reuse_scope = None
        self._reuse_catalog_version = 2
        self._stock_authority = None
        self._active_prep_ticket = None
        self._used_prep_ticket = False
        self._diagnostic_identity = None
        self._diagnostic_run = None
        self._diagnostic_outer_deadline = None
        self._diagnostic_observation_until = None
        self._temp_close_until = None

    def bind_diagnostic_run(self, invocation, *, outer_deadline=None):
        self._diagnostic_run = invocation if type(invocation) is UUID else None
        self._diagnostic_outer_deadline = (
            outer_deadline if type(outer_deadline) in (float,) else None
        )

    def provider_wire_scope(self):
        spec = self.spec
        if (
            self._provider_trace_sink is None
            or type(spec) is not RuntimeSpec
            or not spec.stock()
            or spec.identity_policy_version != 1
        ):
            return None
        try:
            return provider_wire_trace.WireScope(
                spec.occurrence,
                spec.due,
                spec.epoch,
                spec.plan_hash(),
                self._diagnostic_run,
            )
        except (TypeError, ValueError):
            return None

    async def aclose(self):
        if self._close is not None:
            await self._close()

    def bind_admin_prep(self, envelope):
        require(
            type(envelope) is admin_prep.AdminEnvelope
            and self.spec.stock()
            and self._admin_prep is None
            and envelope.matches(self.spec)
        )
        self._admin_prep = envelope

    async def _validated_deployment_proof(self, spec, now):
        proof = await self.prove(spec)
        require(
            type(proof) is DeploymentProof
            and (proof.plan_hash, proof.source, proof.image, proof.host)
            == (spec.plan_hash(), spec.source, spec.image, spec.host)
            and proof.identity_source_tree == spec.identity_source_tree
            and spec.restore_floor <= proof.restore_generation
            and proof.old_publisher_disabled is True
            and proof.exclusive_authority is True
            and now < utc(proof.valid_until) <= now + timedelta(minutes=5)
        )
        return proof

    def _reuse_scope_matches(self, scope):
        from .derivative_reuse_r1 import ReuseScopeTicketV2

        spec = self.spec
        return (
            type(scope) is ReuseScopeTicketV2
            and type(spec) is RuntimeSpec
            and spec.valid()
            and not spec.stock()
            and spec.derivative_mode == "reuse"
            and spec.database == "cancellation_fixture"
            and spec.host == "synthetic-host"
            and spec.schema == "publication_f6"
            and spec.db_role == "catruler_queue_worker"
            and spec.entry_source
            == "app.publication_queue.deployment_resolver:resolve_runtime"
            and self._admin_prep is None
            and (
                scope.target,
                scope.due,
                scope.occurrence,
                scope.plan_hash,
                scope.request_id,
                scope.approval_id,
            )
            == (
                spec.target,
                spec.due,
                spec.occurrence,
                spec.plan_hash(),
                spec.derivative_request_id,
                spec.derivative_approval_id,
            )
        )

    def bind_regeneration_b2_scope(self, scope, fixture, *, catalog_version="r4b2"):
        """Explicit direct synthetic fixture only; no generic/host/CLI admission."""
        from .derivative_regenerate_r4b2 import RegenerationB2

        require(
            type(catalog_version) in (str,)
            and catalog_version == "r4b2"
            and self._regeneration_b2 is None
        )
        self._regeneration_b2 = RegenerationB2(self, scope, fixture)

    def bind_regeneration_r4c_scope(self, scope, fixture, *, catalog_version="r4c"):
        from .derivative_regenerate_r4b2 import RegenerationB2
        from .derivative_regenerate_r4c import (
            SyntheticRegenerationVKRoles,
            SyntheticRegenerationVKTransportFactory,
        )

        require(
            type(catalog_version) in (str,)
            and catalog_version == "r4c"
            and self._regeneration_b2 is None
            and self._reuse_scope is None
            and type(self.transport_factory) is SyntheticRegenerationVKTransportFactory
            and type(self.roles) is SyntheticRegenerationVKRoles
            and self.roles.matches(self.spec)
            and not self._shared_photo
            and self._bind_photo is None
        )
        self._regeneration_b2 = RegenerationB2(
            self, scope, fixture, catalog_version="r4c"
        )

    def bind_reuse_scope(self, scope, *, catalog_version=2):
        """Typed direct synthetic scope; explicit complete catalog version."""
        require(
            type(catalog_version) in (int,)
            and catalog_version in (2, 3)
            and self._reuse_scope is None
            and self._regeneration_b2 is None
            and self._reuse_scope_matches(scope)
        )
        scope.params()
        self._reuse_scope = scope
        self._reuse_catalog_version = catalog_version

    async def _reuse_preflight(self, *, ready_proof=False):
        from .derivative_reuse_r2 import preflight_reuse_scope_r2

        scope = self._reuse_scope
        require(self._reuse_scope_matches(scope))
        now = utc(self.clock())
        proof = await self._validated_deployment_proof(self.spec, now)
        until = utc(proof.valid_until)
        status = await preflight_reuse_scope_r2(
            self.engine,
            scope,
            until,
            now,
            ready_proof=ready_proof,
            catalog_version=self._reuse_catalog_version,
        )
        return status, until

    async def _preflight(
        self, *, enforce_window=True, admin_stage=None, ticket=None, admin_started=None
    ):
        prior_diagnostic_identity = self._diagnostic_identity
        self._diagnostic_identity = None
        spec = self.spec
        require(type(spec) is RuntimeSpec and spec.valid() and spec.stock())
        now = utc(self.clock())
        if enforce_window:
            require(spec.prepare_at <= now < spec.deadline)
        proof = await self._validated_deployment_proof(spec, now)
        require(not self.engine.echo and self.engine.sync_engine.hide_parameters)
        async with self.engine.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            db = (
                await conn.execute(
                    text(
                        """
                SELECT current_database(),current_user,session_user,
                    to_regnamespace('publication_f6') IS NOT NULL, clock_timestamp(),
                    to_regnamespace('catruler_admin_prep') IS NOT NULL,
                    CASE WHEN to_regclass('publication_f6.vk_intent') IS NULL OR to_regclass('publication_f6.event') IS NULL OR to_regclass('publication_f6.vk_verify_observation') IS NULL THEN false
                    ELSE has_column_privilege('publication_f6.vk_intent','diagnostic_reason','UPDATE')
                      AND has_column_privilege('publication_f6.vk_intent','diagnostic_v3','UPDATE')
                      AND has_column_privilege('publication_f6.event','diagnostic_v3','INSERT')
                      AND has_table_privilege('publication_f6.vk_verify_observation','INSERT') END
            """
                    )
                )
            ).one()
            require(tuple(db[:4]) == (spec.database, spec.db_role, spec.db_role, True))
            require(db[6] is True)
            identity = (self.engine, spec, db[0], db[1], db[2], proof.source)
            if prior_diagnostic_identity != identity:
                async with asyncio.timeout(2):
                    require(
                        await diagnostic_schema_ready(
                            conn, album=spec.photo_album_id is not None
                        )
                    )
            await self._identity_preflight(
                conn, spec, validate_catalog=prior_diagnostic_identity != identity
            )
            if spec.marked_stock():
                from .repository import stock_marked

                require(await stock_marked(conn, spec.target, spec.due))
            db_now = utc(db[4])
            require(abs(db_now - now) <= timedelta(seconds=5))
            if (
                enforce_window
                and len(db) > 5
                and db[5] is True
                and self._admin_prep is None
            ):
                marked = await conn.execute(
                    text("SELECT catruler_admin_prep.is_marked_v1(:target,:due)"),
                    dict(target=spec.target, due=spec.due),
                )
                require(marked.scalar_one() is False)
            row = (
                await conn.execute(
                    text(
                        """
                SELECT t.epoch,t.wall_group_id,t.armed,t.legacy_stopped,t.restore_verified,
                       t.free_account,t.free_model,t.bridge_fixture,a.plan_hash,a.enabled
                FROM publication_f6.runtime_arm a
                JOIN publication_f6.target t ON t.name=a.target
                WHERE a.target=:target AND a.due=:due
            """
                    ),
                    dict(target=spec.target, due=spec.due),
                )
            ).one_or_none()
            require(
                row
                == (
                    spec.epoch,
                    spec.group,
                    True,
                    True,
                    True,
                    spec.generation_account,
                    "cf_flux_klein",
                    False,
                    spec.plan_hash(),
                    True,
                )
            )
            if admin_stage is not None:
                require(type(self._admin_prep) is admin_prep.AdminEnvelope)
                if admin_stage == "prepare":
                    require(
                        await admin_prep.verify_on(
                            conn, spec, self._admin_prep, ticket, started=admin_started
                        )
                    )
                elif admin_stage == "send":
                    require(
                        await admin_prep.verify_send_on(conn, spec, self._admin_prep)
                    )
                else:
                    require(False)
            end = min(proof.valid_until, spec.deadline)
            if enforce_window:
                require(spec.prepare_at <= utc(self.clock()) < end)
        self._diagnostic_identity = identity
        return end

    async def _identity_preflight(self, conn, spec, *, validate_catalog):
        # The additive deployment gate must match the immutable approved policy;
        # absence is legacy, not permission to silently upgrade a slot.
        has_table = (
            await conn.execute(
                text(
                    "SELECT to_regclass('publication_f6.vk_identity_policy') IS NOT NULL"
                )
            )
        ).scalar_one()
        policy = spec.identity_policy()
        if not has_table:
            require(policy is None)
            return
        row = (
            await conn.execute(
                text(
                    """
            SELECT occurrence,plan_hash,source_sha,source_tree,installed_oci,policy_version
            FROM publication_f6.vk_identity_policy WHERE target=:target AND due=:due
        """
                ),
                dict(target=spec.target, due=spec.due),
            )
        ).one_or_none()
        if validate_catalog:
            async with asyncio.timeout(2):
                require(
                    await identity_schema_ready(conn, require_writer=policy is not None)
                )
        if policy is None:
            require(row is None)
            return
        require(
            tuple(row or ())
            == (
                policy.occurrence,
                policy.plan_hash,
                policy.source_sha,
                policy.source_tree,
                policy.installed_oci,
                policy.version,
            )
        )
        require(
            (
                await conn.execute(
                    text(
                        f"""SELECT EXISTS(SELECT 1 FROM publication_f6.appointment a
            WHERE a.target=:target AND a.due=:due AND {_IDENTITY_PREDECESSOR})"""
                    ),
                    dict(target=spec.target, due=spec.due),
                )
            ).scalar_one()
            is True
        )

    async def auth_preflight(self):
        spec = self.spec
        try:
            require(spec.marked_stock() and self._stock_authority is None)
            end = min(spec.due, spec.prepare_at + timedelta(seconds=CLAIM_WINDOW))
            seconds = min(AUTH_WORK_SECONDS, (end - self.clock()).total_seconds())
            require(seconds > 0)
            async with asyncio.timeout(seconds):
                await self._preflight()
                candidate = await self.roles.photo()
                photo = role_secret(candidate, spec.photo_source, photo=True)
                require(
                    (
                        candidate.scope.account,
                        candidate.scope.group,
                        candidate.scope.channel,
                        candidate.scope.profile,
                    )
                    == (
                        spec.photo_account,
                        spec.group,
                        str(spec.channel),
                        spec.photo_source,
                    )
                )
                read = (
                    await self.roles.reader(candidate)
                    if self._shared_photo
                    else await self.roles.reader()
                )
                reader = role_secret(read, spec.reader_source)
                wall_role = await self.roles.community()
                wall = role_secret(wall_role, spec.wall_source)
                require(
                    type(read) is VerifiedReadRole
                    and read.current(spec.group, int(time()))
                )
                require(
                    photo != wall
                    and (
                        (photo == reader and reader != wall)
                        if self._shared_photo
                        else photo != reader
                    )
                )
                await CommunityAuthProbe(
                    spec.group,
                    frozenset({"wall"}),
                    self.transport_factory,
                    lambda: candidate.still_current() is True
                    and read.current(spec.group, int(time())),
                ).verify(
                    wall_role,
                    spec.wall_source,
                    seconds=min(AUTH_COMMUNITY_SECONDS, seconds),
                )
                require(
                    role_secret(await self.roles.community(), spec.wall_source) == wall
                )
                await self._preflight()
            return "auth_ok"
        except AuthAdmissionError as exc:
            return str(exc)
        except Exception:
            return "auth_unresolved"

    async def recovered_ready_proof(self):
        from .ready_transfer import spec_receipt

        try:
            require(self.spec.marked_stock())
            async with self.engine.connect() as conn:
                proof = await spec_receipt(conn, self.spec)
            if proof is None:
                return "recovery_absent"
            await self._preflight(enforce_window=False)
            status = await self._status()
            require(status is not None and status.state == "ready")
            require(
                status.prepare_at == self.spec.prepare_at
                and status.deadline == self.spec.deadline
            )
            return "recovered_ready"
        except Exception:
            return "not_admitted"

    async def preflight(self):
        try:
            async with asyncio.timeout(5):
                if self._regeneration_b2 is not None:
                    await self._regeneration_b2.preflight()
                elif self._reuse_scope is not None:
                    await self._reuse_preflight()
                else:
                    await self._preflight(enforce_window=False)
            return "preflight_ok"
        except Exception:
            return "not_admitted"

    async def _evidence(self):
        expires = await self._preflight()
        spec = self.spec
        return Evidence(
            spec.target,
            spec.epoch,
            spec.generation_account,
            "cf_flux_klein",
            expires,
            True,
            True,
            spec.group,
        )

    async def _prep_proof(self, ticket=None, *, started=None):
        require(utc(self.clock()) < self.spec.due)
        if ticket is None:
            checked = await self._preflight()
        else:
            checked = await self._preflight(
                admin_stage="prepare", ticket=ticket, admin_started=started
            )
        end = min(checked, self.spec.due)
        require(utc(self.clock()) < end)
        return end

    async def _check_prep_candidate(self, *, phase=None):
        if (
            self._admin_prep is not None
            or type(self._active_prep_ticket) is AdminPrepTicket
        ):
            ticket = self._active_prep_ticket
            require(
                self._admin_prep is not None
                and type(ticket) is AdminPrepTicket
                and ticket.matches_spec(self.spec)
                and type(phase) is AdminPrepPhase
            )
            end = await self._prep_proof(ticket, started=phase.value)
            end = min(end, ticket.lease, ticket.expires)
            require(utc(self.clock()) < end)
            return end
        require(phase is None)
        end = await self._prep_proof()
        if self._active_prep_ticket is not None:
            e = self._prep_evidence_at(end)
            require(
                await GenerationQueue(self.engine).current_pending_prep_claim(
                    self.spec, e, self._active_prep_ticket, started=None
                )
            )
            return min(end, self._active_prep_ticket.lease)
        async with self.engine.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            eligible = (
                await conn.execute(
                    text(
                        f"""
                SELECT 1 FROM publication_f6.appointment a
                WHERE a.target=:target AND a.due=:due
                  AND a.prepare_at=:prepare AND a.deadline=:deadline
                  AND a.state IN ('pending','preparing') AND {_PREDECESSOR}
            """
                    ),
                    dict(
                        target=self.spec.target,
                        due=self.spec.due,
                        prepare=self.spec.prepare_at,
                        deadline=self.spec.deadline,
                    ),
                )
            ).scalar_one_or_none()
        require(eligible == 1 and utc(self.clock()) < end)
        return end

    async def preparation_preflight(self):
        try:
            async with asyncio.timeout(5):
                if self._regeneration_b2 is not None:
                    status = await self._regeneration_b2.preflight()
                    return "standby" if status == "ready" else "preflight_ok"
                if self._reuse_scope is not None:
                    status, _ = await self._reuse_preflight()
                    if status == "ready":
                        return "standby"
                    require(
                        self.spec.prepare_at <= utc(self.clock()) < self.spec.due
                        and status in ("pending", "claimed")
                    )
                    return "preflight_ok"
                await self._prep_proof()
                row = await self._status()
                if row is not None and row == (
                    "ready",
                    self.spec.prepare_at,
                    self.spec.deadline,
                ):
                    return "standby"
                await self._check_prep_candidate()
            return "preflight_ok"
        except Exception:
            return "not_admitted"

    async def _prep_evidence(self):
        return self._prep_evidence_at(await self._prep_proof())

    def _prep_evidence_at(self, expires):
        return Evidence(
            self.spec.target,
            self.spec.epoch,
            self.spec.generation_account,
            "cf_flux_klein",
            expires,
            True,
            True,
            self.spec.group,
        )

    async def prepare_claim(self):
        if self.spec.marked_stock():
            from .stock_repository import StockRepository

            try:
                require(self._stock_authority is not None and self._admin_prep is None)
                await self._preflight()
                from .ready_transfer import spec_receipt

                async with self.engine.connect() as conn:
                    require(await spec_receipt(conn, self.spec) is None)
                permit = await self._stock_authority.current_stock_authority("claim")
                ticket = await StockRepository(self.engine, self.spec).claim(permit)
                return "prep_claimed", ticket
            except Exception:
                return "prep_unresolved", None
        try:
            async with asyncio.timeout(5):
                if self._regeneration_b2 is not None:
                    return await self._regeneration_b2.claim()
                if self._reuse_scope is not None:
                    from .derivative_reuse_r2 import claim_reuse_r2

                    status, until = await self._reuse_preflight()
                    require(
                        status == "pending"
                        and self.spec.prepare_at <= utc(self.clock()) < self.spec.due
                    )
                    claimed, ticket = await claim_reuse_r2(
                        self.engine,
                        self._reuse_scope,
                        until,
                        catalog_version=self._reuse_catalog_version,
                    )
                    if claimed == "reuse-prep-claimed-r1":
                        return "prep_claimed", ticket
                    if claimed == "prep_budget_exhausted":
                        return claimed, None
                    return "prep_unresolved", None
                e = await self._prep_evidence()
                if self._admin_prep is not None:
                    ticket = await admin_prep.claim(
                        self.engine, self.spec, self._admin_prep, e.expires
                    )
                    if ticket is None:
                        return "admin_prep_blocked", None
                    return "prep_claimed", ticket
                return await GenerationQueue(self.engine).claim_pending_prep(
                    self.spec, e
                )
        except Exception:
            return "prep_unresolved", None

    async def verify_prepare_claim(self, ticket):
        if self.spec.marked_stock():
            from .stock_repository import StockRepository
            from .stock_ticket import StockTicket

            try:
                require(type(ticket) is StockTicket and self._admin_prep is None)
                await self._preflight()
                await StockRepository(self.engine, self.spec).verify(ticket)
                return "prep_claim_current"
            except Exception:
                return "prep_unresolved"
        try:
            async with asyncio.timeout(5):
                if self._regeneration_b2 is not None:
                    return (
                        "prep_claim_current"
                        if await self._regeneration_b2.verify(ticket)
                        else "prep_unresolved"
                    )
                if self._reuse_scope is not None:
                    from .derivative_reuse_r1 import ReuseClaimTicketV2
                    from .derivative_reuse_r2 import verify_reuse_claim_r2

                    require(
                        type(ticket) is ReuseClaimTicketV2
                        and ticket.scope == self._reuse_scope
                    )
                    status, until = await self._reuse_preflight()
                    require(
                        status == "claimed"
                        and utc(self.clock()) < min(until, ticket.lease_until)
                    )
                    return (
                        "prep_claim_current"
                        if await verify_reuse_claim_r2(
                            self.engine,
                            ticket,
                            catalog_version=self._reuse_catalog_version,
                        )
                        else "prep_unresolved"
                    )
                if self._admin_prep is not None:
                    if type(ticket) is AdminPrepTicket:
                        await self._prep_proof(ticket, started=False)
                        return "prep_claim_current"
                    return "prep_unresolved"
                if type(ticket) is AdminPrepTicket:
                    return "prep_unresolved"
                e = await self._prep_evidence()
                if await GenerationQueue(self.engine).current_pending_prep_claim(
                    self.spec, e, ticket
                ):
                    return "prep_claim_current"
        except Exception:
            pass
        return "prep_unresolved"

    async def prepare_from_claim(self, ticket):
        if self._used_prep_ticket:
            return "prep_unresolved"
        self._used_prep_ticket = True
        if self.spec.marked_stock():
            from .stock_worker import prepare_marked

            try:
                require(self._stock_authority is not None and self._admin_prep is None)
                async with asyncio.timeout(
                    stock_remaining(self.spec, "runtime", utc(self.clock()))
                ):
                    if await self.verify_prepare_claim(ticket) != "prep_claim_current":
                        return "prep_unresolved"
                    return await prepare_marked(self, ticket)
            except Exception:
                return "prep_unresolved"
        if self._regeneration_b2 is not None:
            try:
                return await self._regeneration_b2.prepare(ticket)
            except Exception:
                return "prep_unresolved"
        if self._reuse_scope is not None:
            try:
                from .derivative_reuse_r1 import ReuseClaimTicketV2
                from .derivative_reuse_r2 import prepare_reuse_r2, verify_reuse_claim_r2

                require(
                    type(ticket) is ReuseClaimTicketV2
                    and ticket.scope == self._reuse_scope
                )
                async with asyncio.timeout(5):
                    status, until = await self._reuse_preflight()
                    require(
                        status == "claimed"
                        and utc(self.clock()) < min(until, ticket.lease_until)
                    )
                    require(
                        await verify_reuse_claim_r2(
                            self.engine,
                            ticket,
                            catalog_version=self._reuse_catalog_version,
                        )
                    )

                async def refresh_deployment():
                    require(self._reuse_scope_matches(ticket.scope))
                    now = utc(self.clock())
                    proof = await self._validated_deployment_proof(self.spec, now)
                    return utc(proof.valid_until)

                return await prepare_reuse_r2(
                    self.engine,
                    ticket,
                    until,
                    refresh_deployment,
                    catalog_version=self._reuse_catalog_version,
                )
            except Exception:
                return "prep_unresolved"
        if await self.verify_prepare_claim(ticket) != "prep_claim_current":
            return "prep_unresolved"
        self._active_prep_ticket = ticket
        try:
            return await self.once(preparation_only=True)
        finally:
            self._active_prep_ticket = None

    async def publish_once(self):
        return await self.once(publication_only=True)

    async def _status(self):
        spec = self.spec
        async with self.engine.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            return (
                await conn.execute(
                    text(
                        """
                SELECT state,prepare_at,deadline FROM publication_f6.appointment
                WHERE target=:target AND due=:due
            """
                    ),
                    dict(target=spec.target, due=spec.due),
                )
            ).one_or_none()

    async def preparation_ready_proof(self):
        """Read-only material proof for exact admin control or synthetic reuse."""
        try:
            async with asyncio.timeout(5):
                if self._regeneration_b2 is not None:
                    require(await self._regeneration_b2.ready_proof())
                    return "ready_proven"
                if self._reuse_scope is not None:
                    await self._reuse_preflight(ready_proof=True)
                    return "ready_proven"
                require(self._admin_prep is not None)
                await self._preflight()
                spec = self.spec
                async with self.engine.begin() as conn:
                    await conn.execute(text("SET TRANSACTION READ ONLY"))
                    proven = (
                        await conn.execute(
                            text(
                                """
                                SELECT EXISTS (
                                  SELECT 1 FROM publication_f6.appointment a
                                  JOIN publication_f6.runtime_arm r USING(target,due)
                                  JOIN publication_f6.target t ON t.name=a.target
                                  WHERE (a.target,a.due,a.prepare_at,a.deadline,a.epoch,a.wall_group_id)
                                    =(:target,:due,:prep,:end,:epoch,:group)
                                    AND r.enabled AND r.plan_hash=:plan AND t.epoch=:epoch
                                    AND a.state='ready' AND a.prepare_started
                                    AND a.prep_attempts=1 AND NOT a.dispatch_started
                                    AND a.owner IS NOT NULL AND a.lease_until IS NULL
                                    AND a.caption IS NOT NULL AND cardinality(a.frames)=4
                                    AND cardinality(a.frame_hashes)=4
                                    AND (SELECT count(*) FROM publication_f6.generation_item i
                                      WHERE (i.target,i.due)=(a.target,a.due)
                                      AND i.account=:account AND i.reserved_owner=a.owner
                                      AND i.status='ready'
                                      AND i.payload_hash=encode(sha256(i.payload),'hex')
                                      AND ((i.ordinal=0 AND i.payload=convert_to(a.caption,'UTF8'))
                                        OR (i.ordinal BETWEEN 1 AND 4 AND i.payload=a.frames[i.ordinal]
                                          AND i.payload_hash=a.frame_hashes[i.ordinal])))=5
                                    AND EXISTS (SELECT 1 FROM publication_f6.event e
                                      WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='ready')
                                )
                                """
                            ),
                            dict(
                                target=spec.target,
                                due=spec.due,
                                prep=spec.prepare_at,
                                end=spec.deadline,
                                epoch=spec.epoch,
                                group=spec.group,
                                plan=spec.plan_hash(),
                                account=spec.generation_account,
                            ),
                        )
                    ).scalar_one()
                    require(proven is True)
                    if utc(self.clock()) >= spec.due:
                        require(
                            await admin_prep.verify_send_on(
                                conn, spec, self._admin_prep
                            )
                        )
                return "ready_proven"
        except Exception:
            return "not_admitted"

    async def reuse_publication_report(self):
        if self._reuse_catalog_version != 3 or self._reuse_scope is None:
            return None
        from .derivative_reuse_r3 import current_report

        try:
            async with asyncio.timeout(5):
                return await current_report(self)
        except Exception:
            return None

    async def regeneration_publication_report(self):
        if (
            self._regeneration_b2 is None
            or self._regeneration_b2.catalog_version != "r4c"
        ):
            return None
        from .derivative_regenerate_r4c import current_report

        try:
            async with asyncio.timeout(5):
                return await current_report(self)
        except Exception:
            return None

    async def publication_proof(self):
        if (
            self._regeneration_b2 is not None
            and self._regeneration_b2.catalog_version == "r4c"
        ):
            report = await self.regeneration_publication_report()
            if report is None:
                return "not_admitted"
            if report.state == "confirmed":
                return (
                    "confirmed"
                    if report.content_status == "exact_ref_match"
                    else "confirmed_unverified"
                )
            return (
                "accepted_unverified" if report.state == "accepted" else "not_admitted"
            )
        if self._reuse_catalog_version == 3 and self._reuse_scope is not None:
            report = await self.reuse_publication_report()
            if report is None:
                return "not_admitted"
            if report.state == "confirmed":
                return (
                    "confirmed"
                    if report.content_status == "exact_ref_match"
                    else "confirmed_unverified"
                )
            return (
                "accepted_unverified" if report.state == "accepted" else "not_admitted"
            )
        try:
            async with asyncio.timeout(5):
                await self._preflight(enforce_window=False)
                spec = self.spec
                proof_open = "SELECT EXISTS (SELECT 1"
                proof_close = ")"
                identity_params = {}
                if spec.identity_policy_version is not None:
                    proof_open = """SELECT (SELECT ic.content_status FROM publication_f6.vk_identity_confirmed ic
                        WHERE (ic.target,ic.due,ic.plan_hash,ic.occurrence,ic.known_post,ic.source_sha,ic.source_tree,ic.installed_oci,ic.policy_version)
                          =(a.target,a.due,arm.plan_hash,:occurrence,a.post_id,:source,:source_tree,:image,:version))"""
                    proof_close = ""
                    identity_params = dict(
                        occurrence=spec.occurrence,
                        source=spec.source,
                        source_tree=spec.identity_source_tree,
                        image=spec.image,
                        version=spec.identity_policy_version,
                    )
                async with self.engine.begin() as conn:
                    await conn.execute(text("SET TRANSACTION READ ONLY"))
                    proven = (
                        await conn.execute(
                            text(
                                f"""
                        {proof_open}
                            FROM publication_f6.appointment a
                            JOIN publication_f6.runtime_arm arm USING (target,due)
                            JOIN publication_f6.target t ON t.name=a.target
                            WHERE (a.target,a.due,a.prepare_at,a.deadline,a.epoch,a.wall_group_id)
                              =(:target,:due,:prepare,:deadline,:epoch,:group)
                              AND arm.plan_hash=:digest AND arm.enabled AND t.epoch=:epoch
                              AND a.state='confirmed' AND a.post_id IS NOT NULL
                              AND a.accepted_at IS NOT NULL AND a.dispatch_started
                              AND EXISTS (SELECT 1 FROM publication_f6.event e
                                          WHERE e.target=a.target AND e.due=a.due AND e.kind='confirmed'
                                            AND e.at>=a.accepted_at)
                        {proof_close}
                    """
                            ),
                            dict(
                                target=spec.target,
                                due=spec.due,
                                prepare=spec.prepare_at,
                                deadline=spec.deadline,
                                epoch=spec.epoch,
                                group=spec.group,
                                digest=spec.plan_hash(),
                                **identity_params,
                            ),
                        )
                    ).scalar_one_or_none()
                    if spec.identity_policy_version is None:
                        return "confirmed" if proven is True else "not_admitted"
                    if proven == "exact_ref_match":
                        return "confirmed"
                    if proven == "unverified":
                        return "confirmed_unverified"
                    return "not_admitted"
        except Exception:
            return "not_admitted"

    async def once(self, *, publication_only=False, preparation_only=False):
        try:
            async with asyncio.timeout(125) as inner:
                self._temp_close_until = (
                    min(inner.when(), self._diagnostic_outer_deadline)
                    if self._diagnostic_outer_deadline is not None
                    else inner.when()
                )
                self._diagnostic_observation_until = (
                    min(self._diagnostic_outer_deadline, inner.when())
                    if self._diagnostic_outer_deadline is not None
                    else None
                )
                if self.spec.identity_policy_version is not None:
                    require(
                        type(self._diagnostic_run) is UUID
                        and bool(self._diagnostic_run.int)
                    )
                if (
                    self._regeneration_b2 is not None
                    and self._regeneration_b2.catalog_version == "r4c"
                ):
                    require(publication_only is True and preparation_only is False)
                    from .derivative_regenerate_r4c import publish_regeneration_r4c

                    return await publish_regeneration_r4c(self)
                if self._reuse_scope is not None and self._reuse_catalog_version == 3:
                    require(publication_only is True and preparation_only is False)
                    from .derivative_reuse_r3 import publish_reuse_r3

                    return await publish_reuse_r3(self)
                return await self._once(
                    publication_only=publication_only, preparation_only=preparation_only
                )
        except BillingEvidenceBlockedError:
            return "billing_blocked"
        except Exception:
            return "not_admitted"

    async def _once(self, *, publication_only=False, preparation_only=False):
        spec = self.spec
        require(type(spec) is RuntimeSpec and spec.valid() and spec.stock())
        now = utc(self.clock())
        if (
            now < spec.prepare_at
            or (publication_only and now < spec.due)
            or (preparation_only and now >= spec.due)
        ):
            return "standby"
        if now >= spec.deadline:
            return "closed"
        await self._preflight()
        queue = GenerationQueue(self.engine)
        queue.exact_prep_due = spec.due
        status = await self._status()
        if (
            now < spec.due
            and status is None
            and not preparation_only
            and not spec.marked_stock()
        ):
            await queue.schedule(
                (Slot(spec.target, spec.due, spec.prepare_at, spec.deadline),)
            )
            status = await self._status()
        if status is None:
            return "no_catchup"
        require(
            status.prepare_at == spec.prepare_at and status.deadline == spec.deadline
        )
        if now < spec.due:
            require(not spec.marked_stock())
            if status.state not in ("pending", "preparing"):
                return "standby"
            acquired = None
            if preparation_only:
                if type(self._active_prep_ticket) is AdminPrepTicket:
                    try:
                        await self._check_prep_candidate(phase=AdminPrepPhase.BOOTSTRAP)
                    except Exception:
                        return "admin_bootstrap_denied"
                else:
                    await self._check_prep_candidate()
                ticket = self._active_prep_ticket
                require(ticket is not None)
                acquired = Claim(
                    spec.target, spec.due, ticket.owner, spec.epoch, spec.group
                )
            try:
                role = await self.roles.provider()
                require(type(role) is ProviderRole and role.source == spec.entry_source)
            except BillingEvidenceBlockedError:
                raise
            except Exception:
                if self._admin_prep is not None:
                    return "admin_bootstrap_role_denied"
                raise

            async def before_generation_wire():
                if preparation_only:
                    await self._check_prep_candidate(
                        phase=(
                            AdminPrepPhase.POST_FENCE
                            if self._admin_prep is not None
                            else None
                        )
                    )
                else:
                    await self._prep_proof()
                if role.policy.uses_subscription_evidence:
                    fresh = await role.authority()
                    require(
                        type(fresh) is DirectFreeAuthority
                        and fresh.account == spec.generation_account
                        and utc(self.clock()) < fresh.valid_until
                    )

            provider_scope = self.provider_wire_scope()
            provider_trace_options = (
                dict(trace_scope=provider_scope, trace_sink=self._provider_trace_sink)
                if provider_scope is not None
                else {}
            )
            generator = DailyGeneration(
                role.settings,
                role.policy,
                transport_factory=self.transport_factory,
                before_wire=before_generation_wire,
                **provider_trace_options,
            )
            fallback = (
                CaptionFallback(
                    spec.generation_account,
                    *role.caption_roles,
                    self.transport_factory,
                    before_generation_wire,
                    clock=self.clock,
                    **provider_trace_options,
                )
                if role.caption_roles is not None
                else None
            )

            async def admin_bootstrap_evidence():
                return self._prep_evidence_at(
                    await self._check_prep_candidate(phase=AdminPrepPhase.BOOTSTRAP)
                )

            async def admin_post_fence_evidence():
                return self._prep_evidence_at(
                    await self._check_prep_candidate(phase=AdminPrepPhase.POST_FENCE)
                )

            admin = self._admin_prep is not None
            return await PreparationWorker(
                queue,
                generator,
                admin_post_fence_evidence if admin else self._prep_evidence,
                role.authority,
                caption=fallback,
                caption_version=2,
                before_fence=admin_bootstrap_evidence if admin else None,
            ).prep_once(acquired=acquired)
        if status.state not in ("ready", "accepted"):
            return "standby"
        if spec.marked_stock() and status.state == "ready":
            async with self.engine.connect() as conn:
                from .ready_transfer import spec_receipt

                proof = await spec_receipt(conn, spec)
                require(
                    proof is not None
                    or (
                        (
                            await conn.execute(
                                text(
                                    """
                    SELECT EXISTS (
                        SELECT FROM publication_f6.stock_scope s
                        JOIN publication_f6.appointment a USING(target,due)
                        WHERE (s.target,s.due,s.plan_hash,s.occurrence)=(:target,:due,:plan,:occurrence)
                          AND s.claim=a.owner AND s.run IS NOT NULL AND NOT s.held
                          AND a.state='ready' AND NOT a.dispatch_started
                    )
                """
                                ),
                                dict(
                                    target=spec.target,
                                    due=spec.due,
                                    plan=spec.plan_hash(),
                                    occurrence=spec.occurrence,
                                ),
                            )
                        ).scalar_one()
                        is True
                    )
                )
        if status.state == "accepted" and spec.identity_policy_version is not None:
            # No automatic new independent read after a split-policy ACK or
            # process restart. A future authorized reconciliation is separate.
            return "accepted_unverified"
        if status.state == "ready" and self._admin_prep is not None:
            await self._preflight(admin_stage="send")
        candidate = None
        if self._shared_photo:
            # Until an independently authorized receipt-only ticket is proven, do
            # not turn a recovery-only child into a photo grant consumer.
            if status.state == "accepted":
                return "accepted_unverified"
            candidate = await self.roles.photo()
            require(type(candidate) is PhotoRole and candidate.still_current())
            read_role = await self.roles.reader(candidate)
        else:
            read_role = await self.roles.reader()
        reader = role_secret(read_role, spec.reader_source)

        def reader_current():
            return (
                not self._shared_photo
                or (candidate is not None and candidate.still_current())
            ) and (
                type(read_role) is not VerifiedReadRole
                or read_role.current(spec.group, int(time()))
            )

        require(reader_current())

        def gate():
            return _GatedTransport(self._preflight, self.transport_factory)

        read = WallRead(
            spec.group, reader, gate, clock=lambda: int(time()), current=reader_current
        )

        async def admin_send(conn, owner):
            return await admin_prep.admit_send_on(conn, spec, self._admin_prep, owner)

        vk_queue = (
            VKQueue(
                self.engine,
                self._evidence,
                diagnostic_scope=(spec.occurrence, self._diagnostic_run),
                observation_until=self._diagnostic_observation_until,
                identity_policy=spec.identity_policy(),
                identity_close_until=self._temp_close_until,
            )
            if self._admin_prep is None
            else VKQueue(
                self.engine,
                self._evidence,
                admin_send=admin_send,
                diagnostic_scope=(spec.occurrence, self._diagnostic_run),
                observation_until=self._diagnostic_observation_until,
                identity_policy=spec.identity_policy(),
                identity_close_until=self._temp_close_until,
            )
        )
        if status.state == "accepted":
            return await VKWorker(vk_queue, None, None, read).verify_known(
                spec.due, spec.target
            )
        wall_role = await self.roles.community()
        wall = role_secret(wall_role, spec.wall_source)
        if candidate is None:
            candidate = await self.roles.photo()
        photo = role_secret(candidate, spec.photo_source, photo=True)
        require(
            (
                candidate.scope.account,
                candidate.scope.group,
                candidate.scope.channel,
                candidate.scope.profile,
            )
            == (spec.photo_account, spec.group, str(spec.channel), spec.photo_source)
        )
        require(photo != wall)
        if self._shared_photo:
            require(
                self._bind_photo is not None
                and photo == reader
                and reader != wall
                and type(read_role) is VerifiedReadRole
                and read_role.anchor == 193
                and spec.group == 209710041
                and reader_current()
            )
        else:
            require(photo != reader)
        if wall == reader:
            require(type(read_role) is VerifiedReadRole and reader_current())

        if spec.marked_stock():
            await CommunityAuthProbe(
                spec.group,
                frozenset({"wall"}),
                self.transport_factory,
                lambda: candidate.still_current() is True and reader_current(),
            ).verify(wall_role, spec.wall_source, seconds=10)
            require(role_secret(await self.roles.community(), spec.wall_source) == wall)

        async def send_admitted():
            if self._admin_prep is None:
                await self._preflight()
            else:
                await self._preflight(admin_stage="send")
            require(candidate.still_current() is True and reader_current())

        def send_transport():
            return _GatedTransport(send_admitted, self.transport_factory)

        transport = BoundVKTransport(
            spec.group,
            photo,
            wall,
            send_transport,
            candidate.still_current,
            reader_current,
            blank_until=self._diagnostic_observation_until,
            close_until=self._temp_close_until,
            clock=self.clock,
            album_id=spec.photo_album_id,
            photo_account=(
                spec.photo_account if spec.photo_album_id is not None else None
            ),
        )
        wire = VKAdapter(
            Platform("vk", str(spec.group), wall, photo, True, spec.photo_album_id), 30
        )
        try:
            worker = VKWorker(vk_queue, wire, transport, read)
            if self._bind_photo is None:
                return await worker.send_once(spec.due)
            return await worker.send_once(spec.due, bind_photo=self._bind_photo)
        finally:
            await transport.aclose()
