"""Explicit, single-occurrence service composition; import has no side effects."""

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from time import time
from uuid import UUID

import httpx
from sqlalchemy import text

from app.core.services.generation.cloudflare_observation import (
    POST,
    current_capture,
    scope_stage,
    selected_observer,
    selected_request,
)
from app.core.services.generation.observation import (
    PhysicalSource,
    Reason,
    Signal,
    Stage,
)
from app.core.services.posters.poster import Platform, VKAdapter
from app.services.catruler_workers_free import DailyWorkersFreePolicy

from .domain import Evidence, Slot, digest, utc
from .generation_adapter import DailyGeneration
from .lifecycle_observation import for_spec, lifecycle, occurrence_observer
from .prep_worker import DirectFreeAuthority, GenerationQueue, PreparationWorker
from .repository import _PREDECESSOR
from .runtime_vk import (
    BoundVKTransport,
    PhotoRole,
    VerifiedReadRole,
    WallRead,
    role_secret,
)
from .vk_observation import current_wire, scoped
from .vk_queue import VKQueue
from .vk_worker import VKWorker


class RuntimeDeniedError(Exception):
    """No credentials, paths or exceptions are returned to operators."""


class BillingEvidenceBlockedError(RuntimeDeniedError):
    """The admitted Billing Read operation failed closed; do not retry this slot."""


def require(condition):
    if not condition:
        raise RuntimeDeniedError("runtime_not_admitted")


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

    def valid(self) -> bool:
        return bool(
            self.enabled is True
            and re.fullmatch(r"[a-f0-9]{40}", self.source)
            and re.fullmatch(r"sha256:[a-f0-9]{64}", self.image)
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
        return self.due - timedelta(minutes=10)

    def plan_hash(self):
        return digest(
            json.dumps(
                {key: str(value) for key, value in vars(self).items()},
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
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


@dataclass(frozen=True)
class ProviderRole:
    source: str
    settings: object = field(repr=False)
    policy: DailyWorkersFreePolicy = field(repr=False)
    authority: Callable[[], Awaitable[DirectFreeAuthority]] = field(repr=False)


@dataclass(frozen=True)
class RoleBindings:
    provider: Callable[[], Awaitable[ProviderRole]] = field(repr=False)
    photo: Callable[[], Awaitable[object]] = field(repr=False)
    community: Callable[[], Awaitable[object]] = field(repr=False)
    reader: Callable[..., Awaitable[object]] = field(repr=False)


class _GatedTransport(httpx.AsyncBaseTransport):
    def __init__(
        self,
        check,
        factory,
        *,
        _generation=False,
        _vk=False,
        _source=None,
        _release=False,
    ):
        self._check, self._factory = check, factory
        self._inner = None
        self._generation, self._source, self._release = _generation, _source, _release
        self._vk = _vk

    async def handle_async_request(self, request):
        trace = current_capture() if self._generation else None
        if selected_observer(trace) is None:
            trace = None
        if self._vk:
            trace = current_wire()
        try:
            await self._check()
            if self._inner is None:
                self._inner = self._factory()
        except BaseException:
            if trace is not None:
                trace.event(scope_stage(trace), Signal.DENIED, Reason.NO_WIRE)
            raise
        if trace is not None:
            return await selected_request(
                self._inner,
                request,
                trace,
                scope_stage(trace),
                POST,
                self._source,
                self._release,
            )
        return await self._inner.handle_async_request(request)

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
        _observation=None,
        _generation_source=None,
        _vk_source=None,
    ):
        self.spec, self.engine, self.prove, self.roles = spec, engine, prove, roles
        self.transport_factory, self.clock = transport_factory, clock
        self._close = close
        self._bind_photo = bind_photo
        self._shared_photo = shared_photo
        self._observation = _observation
        self._generation_source = _generation_source
        self._vk_source = _vk_source

    async def aclose(self):
        if self._close is not None:
            await self._close()

    async def _preflight(self, *, enforce_window=True):
        spec = self.spec
        require(type(spec) is RuntimeSpec and spec.valid())
        now = utc(self.clock())
        if enforce_window:
            require(spec.prepare_at <= now < spec.deadline)
        proof = await self.prove(spec)
        require(
            type(proof) is DeploymentProof
            and (proof.plan_hash, proof.source, proof.image, proof.host)
            == (spec.plan_hash(), spec.source, spec.image, spec.host)
            and spec.restore_floor <= proof.restore_generation
            and proof.old_publisher_disabled is True
            and proof.exclusive_authority is True
            and now < utc(proof.valid_until) <= now + timedelta(minutes=5)
        )
        require(not self.engine.echo and self.engine.sync_engine.hide_parameters)
        async with self.engine.begin() as conn:
            await conn.execute(text("SET TRANSACTION READ ONLY"))
            db = (
                await conn.execute(
                    text(
                        """
                SELECT current_database(),current_user,session_user,
                    to_regnamespace('publication_f6') IS NOT NULL, clock_timestamp()
            """
                    )
                )
            ).one()
            require(tuple(db[:4]) == (spec.database, spec.db_role, spec.db_role, True))
            db_now = utc(db[4])
            require(abs(db_now - now) <= timedelta(seconds=5))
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
            end = min(proof.valid_until, spec.deadline)
            if enforce_window:
                require(spec.prepare_at <= utc(self.clock()) < end)
            return end

    async def preflight(self):
        try:
            async with asyncio.timeout(5):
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

    async def _prep_proof(self):
        require(utc(self.clock()) < self.spec.due)
        end = min(await self._preflight(), self.spec.due)
        require(utc(self.clock()) < end)
        return end

    async def _check_prep_candidate(self):
        end = await self._prep_proof()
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
                await self._check_prep_candidate()
            return "preflight_ok"
        except Exception:
            return "not_admitted"

    async def _prep_evidence(self):
        return Evidence(
            self.spec.target,
            self.spec.epoch,
            self.spec.generation_account,
            "cf_flux_klein",
            await self._prep_proof(),
            True,
            True,
            self.spec.group,
        )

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

    async def once(self):
        try:
            async with asyncio.timeout(125):
                return await self._once()
        except BillingEvidenceBlockedError:
            lifecycle(
                for_spec(self._observation, self.spec),
                Stage.ADMISSION,
                Signal.DENIED,
                Reason.AUTHORITY,
            )
            return "billing_blocked"
        except Exception:
            lifecycle(
                for_spec(self._observation, self.spec),
                Stage.OPERATION,
                Signal.UNKNOWN,
                Reason.UNRESOLVED,
            )
            return "not_admitted"

    async def _once(self):
        spec = self.spec
        require(type(spec) is RuntimeSpec and spec.valid())
        obs = for_spec(self._observation, spec)
        now = utc(self.clock())
        if now < spec.prepare_at:
            lifecycle(obs, Stage.WINDOW, Signal.DENIED, Reason.BEFORE_WINDOW)
            return "standby"
        try:
            await self._preflight(enforce_window=now < spec.deadline)
        except RuntimeDeniedError:
            lifecycle(obs, Stage.DEPLOYMENT, Signal.DENIED, Reason.AUTHORITY)
            raise
        lifecycle(obs, Stage.DEPLOYMENT, Signal.PROOF_CHECKED)
        queue = GenerationQueue(self.engine)
        queue.exact_prep_due = spec.due
        if now >= spec.deadline:
            lifecycle(obs, Stage.WINDOW, Signal.DENIED, Reason.EXPIRED)
            if obs is None:
                await queue.sweep(limit=1, slot=(spec.target, spec.due))
            else:
                await queue.sweep(
                    limit=1, slot=(spec.target, spec.due), _observation=obs
                )
            return "closed"
        lifecycle(obs, Stage.WINDOW, Signal.PROOF_CHECKED)
        status = await self._status()
        if now < spec.due and status is None:
            added = await queue.schedule(
                (Slot(spec.target, spec.due, spec.prepare_at, spec.deadline),)
            )
            if type(added) is int and added == 1:  # noqa: E721 - exact trusted result
                lifecycle(obs, Stage.INSTALL, Signal.DURABLE_COMMIT_ACK)
            status = await self._status()
        if status is None:
            lifecycle(obs, Stage.SEQUENCE, Signal.DENIED, Reason.NOT_CLAIMED)
            return "no_catchup"
        require(
            status.prepare_at == spec.prepare_at and status.deadline == spec.deadline
        )
        if now < spec.due:
            if status.state not in ("pending", "preparing"):
                lifecycle(obs, Stage.ADMISSION, Signal.DENIED, Reason.INACTIVE)
                return "standby"
            role = await self.roles.provider()
            require(type(role) is ProviderRole and role.source == spec.entry_source)

            async def before_generation_wire():
                await self._prep_proof()
                if role.policy.uses_subscription_evidence:
                    fresh = await role.authority()
                    require(
                        type(fresh) is DirectFreeAuthority
                        and fresh.account == spec.generation_account
                        and utc(self.clock()) < fresh.valid_until
                    )

            generator = DailyGeneration(
                role.settings,
                role.policy,
                transport_factory=lambda: _GatedTransport(
                    before_generation_wire,
                    self.transport_factory,
                    _generation=obs is not None,
                    _source=(
                        PhysicalSource.VERIFIED_DIRECT_TLS
                        if self.transport_factory is direct_transport
                        else self._generation_source
                    ),
                    _release=obs is not None,
                ),
            )
            worker = PreparationWorker(
                queue, generator, self._prep_evidence, role.authority
            )
            if obs is None:
                return await worker.prep_once()
            return await worker.prep_once(_observation=obs)
        if status.state not in ("ready", "accepted"):
            lifecycle(obs, Stage.SEQUENCE, Signal.DENIED, Reason.INACTIVE)
            return "standby"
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

        vk_obs = scoped(occurrence_observer(obs))
        vk_source = (
            PhysicalSource.VERIFIED_DIRECT_TLS
            if self.transport_factory is direct_transport
            else self._vk_source
        )

        def gate():
            return _GatedTransport(
                self._preflight,
                self.transport_factory,
                _vk=vk_obs is not None,
                _source=vk_source,
                _release=vk_obs is not None,
            )

        read = WallRead(
            spec.group, reader, gate, clock=lambda: int(time()), current=reader_current
        )
        vk_queue = VKQueue(self.engine, self._evidence)
        if status.state == "accepted":
            return await VKWorker(
                vk_queue, None, None, read, _observation=vk_obs
            ).verify_known(spec.due, spec.target)
        wall = role_secret(await self.roles.community(), spec.wall_source)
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

        async def send_admitted():
            await self._preflight()
            require(candidate.still_current() is True and reader_current())

        def send_transport():
            return _GatedTransport(
                send_admitted,
                self.transport_factory,
                _vk=vk_obs is not None,
                _source=vk_source,
                _release=vk_obs is not None,
            )

        transport = BoundVKTransport(
            spec.group,
            photo,
            wall,
            send_transport,
            candidate.still_current,
            reader_current,
        )
        wire = VKAdapter(Platform("vk", str(spec.group), wall, photo, True), 30)
        try:
            worker = VKWorker(vk_queue, wire, transport, read, _observation=vk_obs)
            if self._bind_photo is None:
                return await worker.send_once(spec.due)
            return await worker.send_once(spec.due, bind_photo=self._bind_photo)
        finally:
            await transport.aclose()
