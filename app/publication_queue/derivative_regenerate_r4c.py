"""Private direct generated-material publication, owned synthetic MockTransport only."""

from dataclasses import dataclass, field
from datetime import timedelta
from uuid import UUID

import httpx
from sqlalchemy import text

from .derivative_admission import require
from .derivative_regenerate_r4a import _ARGS, _configure
from .derivative_regenerate_r4b2 import RegenerationB2
from .derivative_reuse_r3 import _publish_scoped, _ReuseVKQueue
from .domain import Evidence, Material, utc
from .photo_grant_candidate import Scope
from .runtime import RuntimeSpec
from .runtime_vk import PhotoRole, RoleSecret
from .vk_contract import Attempt
from .vk_queue import Lease

_SYNTHETIC_TOKENS = {
    "photo": "vk1.a.synthetic-r4c-photo",
    "community": "vk1.a.synthetic-r4c-wall",
    "reader": "vk1.a.synthetic-r4c-reader",
}


@dataclass(frozen=True, repr=False)
class SyntheticRegenerationVKRoles:
    """No caller credential resolver: fixed fixture tokens and local counters."""

    spec: RuntimeSpec
    photo_current: bool = True
    _hits: list = field(default_factory=list, init=False, repr=False, compare=False)

    def matches(self, spec):
        return (
            type(spec) in (RuntimeSpec,)
            and type(self.spec) in (RuntimeSpec,)
            and type(self.photo_current) in (bool,)
            and self.spec == spec
            and spec.valid()
            and spec.derivative_mode == "regenerate"
        )

    @property
    def hits(self):
        return tuple(self._hits)

    async def provider(self):
        self._hits.append("provider")
        require(False)

    async def reader(self):
        self._hits.append("reader")
        return RoleSecret(self.spec.reader_source, _SYNTHETIC_TOKENS["reader"])

    async def community(self):
        self._hits.append("community")
        return RoleSecret(self.spec.wall_source, _SYNTHETIC_TOKENS["community"])

    async def photo(self):
        self._hits.append("photo")
        return PhotoRole(
            self.spec.photo_source,
            _SYNTHETIC_TOKENS["photo"],
            lambda: self.photo_current is True,
            Scope(
                self.spec.photo_account,
                self.spec.group,
                str(self.spec.channel),
                self.spec.photo_source,
            ),
        )


@dataclass(frozen=True, repr=False)
class SyntheticRegenerationVKTransportFactory:
    handler: object

    def __call__(self):
        require(callable(self.handler))
        return httpx.MockTransport(self.handler)


@dataclass(frozen=True, repr=False)
class RegeneratedPublicationReport:
    state: str
    known_post: int | None
    publication_status: str
    content_status: str
    content_reason: str
    source_digest: str


def _matches(runtime):
    c = runtime._regeneration_b2
    return (
        type(c) is RegenerationB2
        and c.catalog_version == "r4c"
        and c.matches()
        and type(runtime.transport_factory) is SyntheticRegenerationVKTransportFactory
        and type(runtime.roles) is SyntheticRegenerationVKRoles
        and runtime.roles.matches(runtime.spec)
        and not runtime._shared_photo
        and runtime._bind_photo is None
        and runtime._admin_prep is None
        and runtime._reuse_scope is None
    )


async def _db_now(runtime):
    require(_matches(runtime))
    async with runtime.engine.begin() as q:
        await _configure(q, worker=True, read_only=True, catalog_version="r4c")
        return utc((await q.execute(text("SELECT clock_timestamp()"))).scalar_one())


async def _fresh(runtime):
    now = await _db_now(runtime)
    spec = runtime.spec
    proof = await runtime._validated_deployment_proof(spec, now)
    latest = await _db_now(runtime)
    require(
        now <= latest < utc(proof.valid_until) <= latest + timedelta(minutes=5)
        and abs(utc(runtime.clock()) - latest) <= timedelta(seconds=5)
    )
    return latest, utc(proof.valid_until)


async def current_report(runtime):
    _, until = await _fresh(runtime)
    scope = runtime._regeneration_b2.scope
    async with runtime.engine.begin() as conn:
        await _configure(conn, worker=True, read_only=True, catalog_version="r4c")
        row = (
            await conn.execute(
                text(
                    f"SELECT * FROM publication_f6.report_regeneration_send_v4({_ARGS},:current_until)"
                ),
                scope.params() | dict(current_until=until),
            )
        ).one_or_none()
    return None if row is None else RegeneratedPublicationReport(*row)


class _GeneratedVKQueue(_ReuseVKQueue):
    """Reuse only private stock core; distinct generated witness/binder/catalog."""

    def __init__(self, runtime):
        require(_matches(runtime))
        self._init_scoped(runtime, runtime._regeneration_b2.scope)

    async def _current_evidence(self):
        _, until = await _fresh(self._runtime)
        s = self._runtime.spec
        return Evidence(
            s.target,
            s.epoch,
            s.generation_account,
            "cf_flux_klein",
            until,
            True,
            True,
            s.group,
        )

    async def acquire(self):
        require(
            self._lease is None
            and type(self._invocation) is UUID
            and bool(self._invocation.int)
        )
        # Fresh exact marker, generated READY and deployment proof before claim.
        require(await self._runtime._regeneration_b2.ready_proof())
        now, until = await _fresh(self._runtime)
        require(self._scope.due <= now < self._runtime.spec.deadline)
        async with self.engine.begin() as conn:
            await _configure(conn, worker=True, catalog_version="r4c")
            row = (
                await conn.execute(
                    text(
                        f"SELECT * FROM publication_f6.claim_regeneration_send_v4({_ARGS},:current_until,:invocation)"
                    ),
                    self._scope.params()
                    | dict(current_until=until, invocation=self._invocation),
                )
            ).one_or_none()
            require(row is not None)
            material = Material(tuple(bytes(v) for v in row.frames), row.caption)
            material.hashes()
            lease = Lease(
                self._scope.target,
                self._scope.due,
                UUID(str(row.send_owner)),
                row.epoch,
                utc(row.lease_until),
                Attempt(UUID(str(row.attempt)), row.group_id, material),
            )
        # Only known committed ACK mints local lease; lost ACK leaves no role/
        # wire authority. No readback or re-claim path.
        self._lease = lease
        self._source_post = row.source_post
        return lease

    async def _bind_fields(self, conn, e, state, stage=None, ordinal=None, seq=None):
        lease = self._lease
        require(
            lease is not None
            and _matches(self._runtime)
            and e.target == lease.target
            and e.epoch == lease.epoch
            and e.group_id == lease.attempt.group
        )
        await _configure(conn, worker=True, catalog_version="r4c")
        result = (
            await conn.execute(
                text(
                    f"SELECT publication_f6.bind_regeneration_send_v4({_ARGS},:current_until,:invocation,:owner,:attempt,:state,:stage,:ordinal,:seq)"
                ),
                self._scope.params()
                | dict(
                    current_until=utc(e.expires),
                    invocation=self._invocation,
                    owner=lease.owner,
                    attempt=lease.attempt.key,
                    state=state,
                    stage=stage,
                    ordinal=ordinal,
                    seq=seq,
                ),
            )
        ).scalar_one()
        require(result is True)

    async def _bind(self, conn, e, state, stage=None, ordinal=None, seq=None):
        require(self._delivered)
        await self._bind_fields(conn, e, state, stage, ordinal, seq)

    async def _before_role(self):
        # Called only by private scoped orchestrator after known committed
        # claim and before each mock role; no local worker lease delivered yet.
        require(not self._delivered and self._lease is not None)
        e = await self._current_evidence()
        async with self.engine.begin() as conn:
            await self._bind_fields(conn, e, "uploading")

    def _role_secret_allowed(self, kind, value):
        require(value == _SYNTHETIC_TOKENS[kind])


async def publish_regeneration_r4c(runtime):
    require(_matches(runtime))
    require(await runtime._regeneration_b2.ready_proof())
    return await _publish_scoped(runtime, _GeneratedVKQueue(runtime), current_report)
