"""Exact direct synthetic R3 reuse send; no host/CLI or generic fallback."""

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from time import time
from uuid import UUID

import httpx
from sqlalchemy import text

from app.core.services.posters.poster import Platform, VKAdapter

from . import vk_identity, vk_temp
from .derivative_admission import require
from .derivative_reuse_r2 import _SCOPE_ARGS, _configure
from .domain import Evidence, Material, digest, utc
from .runtime_vk import (
    BoundVKTransport,
    PhotoRole,
    VerifiedReadRole,
    WallRead,
    _token_form,
    role_secret,
)
from .vk_contract import Attempt, Committed, Intent
from .vk_queue import BlockedError, Lease, VKQueue
from .vk_worker import VKWorker

# Independent catalog-only verified synthetic pin, never learned at runtime.
_R3_OVERLAY_SHA = "4b1f7f757d97f2d4797a88c054bda97662e10b4fd8dbcfc30c15f6be152ed6c7"
_CATALOG_QUERY_SHA = "ce771cb1135f4c58421ce496d8aa406e7f434f14797f9b8f4e59d485e44c6db3"


async def exact_r3_catalog(conn):
    path = (
        Path(__file__).resolve().parents[2]
        / "deploy/catruler-queue/derivative-fixture/catalog.sql"
    )
    query = path.read_bytes()
    require(_R3_OVERLAY_SHA is not None and digest(query) == _CATALOG_QUERY_SHA)
    observed = (await conn.execute(text(query.decode()))).scalar_one()
    require(observed == _R3_OVERLAY_SHA)


# Exact R3 manifest is generated from independently reviewed source bodies.
_ROUTINES_R3 = {
    "reuse_send_witness_guard_v2": (
        "",
        "2541e3cf8a0689c7c43bb4c262f15592388983670ae22ab6def45fb5784178d8",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_send_lock_v2": (
        "text, timestamp with time zone",
        "e2623bfa74e4ff153f9684b799364bc20575a8a252f8dc6fb128d7b8ef502ea0",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_send_binding_v2": (
        "publication_f6.reuse_send_witness_v2",
        "ab31da793d7f5ff0aeed75400bca4f30e8b7d68e30e6075ec5f872d705f0a48c",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_send_shape_v2": (
        "publication_f6.reuse_send_witness_v2, text",
        "c05d81d35ac189c9ded4c51a1552c9852573003aae9bcaf8c9db6dbd138a4923",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "claim_reuse_send_v2": (
        "text, timestamp with time zone, uuid, uuid, text, "
        "uuid, uuid, text, timestamp with time zone, uuid",
        "d0b7025a09e63322316afa8c9aa08f2ab584eb99ee008f28d06b9ac47e8958a8",
        True,
        True,
        "v",
        {
            "search_path": "pg_catalog, pg_temp",
            "timezone": "UTC",
            "lock_timeout": "500ms",
        },
        2,
    ),
    "bind_reuse_send_v2": (
        "text, timestamp with time zone, uuid, uuid, text, "
        "uuid, uuid, text, timestamp with time zone, uuid, "
        "uuid, uuid, text, text, integer, integer",
        "15aca7234681c390a6c266b1e6a1548ae0f5031150e111bb5e2bf803662f0a6f",
        True,
        False,
        "v",
        {
            "search_path": "pg_catalog, pg_temp",
            "timezone": "UTC",
            "lock_timeout": "500ms",
        },
        2,
    ),
    "report_reuse_send_v2": (
        "text, timestamp with time zone, uuid, uuid, text, "
        "uuid, uuid, text, timestamp with time zone",
        "f1cb509bdd303ae227f796df3cde970bac8e0fa557c8015347fd32401466cc26",
        True,
        True,
        "v",
        {"search_path": "pg_catalog, pg_temp", "timezone": "UTC"},
        2,
    ),
    "reuse_send_final_v2": (
        "",
        "b9ed174d96845f23a6c1b9d24956658c812feea375be8fe638624e373b7bcc0e",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "derivative_appointment_guard_v2": (
        "",
        "6740fae2ce2dfceea95672b13211e016c051e39b122fc0e0fb2b65164074fdc0",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
}
_TRIGGERS_R3 = {
    "reuse_send_witness_guard_v2": (
        "reuse_send_witness_v2",
        31,
        "reuse_send_witness_guard_v2",
        False,
        False,
    ),
    "reuse_send_witness_truncate_v2": (
        "reuse_send_witness_v2",
        34,
        "reuse_send_witness_guard_v2",
        False,
        False,
    ),
    "reuse_send_witness_final_v2": (
        "reuse_send_witness_v2",
        5,
        "reuse_send_final_v2",
        True,
        True,
    ),
    "reuse_send_appointment_final_v2": (
        "appointment",
        17,
        "reuse_send_final_v2",
        True,
        True,
    ),
    "reuse_send_run_final_v2": ("vk_run", 21, "reuse_send_final_v2", True, True),
    "reuse_send_item_final_v2": ("vk_item", 21, "reuse_send_final_v2", True, True),
    "reuse_send_intent_final_v2": ("vk_intent", 21, "reuse_send_final_v2", True, True),
    "reuse_send_event_final_v2": ("event", 21, "reuse_send_final_v2", True, True),
    "reuse_send_read_final_v2": (
        "vk_identity_read_lifecycle",
        5,
        "reuse_send_final_v2",
        True,
        True,
    ),
    "reuse_send_observation_final_v2": (
        "vk_identity_observation",
        5,
        "reuse_send_final_v2",
        True,
        True,
    ),
}


@dataclass(frozen=True, repr=False)
class SyntheticReuseTransportFactory:
    """Explicit in-process test leaf composition, never a default network client."""

    handler: object

    def __call__(self):
        require(callable(self.handler))
        return httpx.MockTransport(self.handler)


@dataclass(frozen=True, repr=False)
class ReusePublicationReport:
    state: str
    known_post: int | None
    content_status: str


async def _fresh(runtime):
    require(
        runtime._reuse_catalog_version == 3
        and runtime._reuse_scope_matches(runtime._reuse_scope)
    )
    now = utc(runtime.clock())
    proof = await runtime._validated_deployment_proof(runtime.spec, now)
    return now, utc(proof.valid_until)


async def current_report(runtime):
    now, until = await _fresh(runtime)
    scope = runtime._reuse_scope
    async with runtime.engine.begin() as conn:
        await _configure(conn, scope, read_only=True, catalog_version=3)
        db_now = utc(
            (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        )
        require(abs(db_now - now) <= timedelta(seconds=5))
        row = (
            await conn.execute(
                text(
                    f"SELECT * FROM publication_f6.report_reuse_send_v2({_SCOPE_ARGS},:current_until)"
                ),
                scope.params() | {"current_until": until},
            )
        ).one_or_none()
    return None if row is None else ReusePublicationReport(*row)


class _ReuseVKQueue(VKQueue):
    """Only exact committed one-shot claim and explicit current bind. No stock fallback."""

    def __init__(self, runtime):
        self._init_scoped(runtime, runtime._reuse_scope)

    def _init_scoped(self, runtime, scope):
        self._runtime = runtime
        self._scope = scope
        self._invocation = runtime._diagnostic_run
        self._lease = None
        self._source_post = None
        self._delivered = False
        self._committed = None
        self._acknowledged_post = None
        self._wire_used = set()
        self._gates = []
        self._payload = None
        super().__init__(
            runtime.engine,
            self._current_evidence,
            diagnostic_scope=(runtime.spec.occurrence, self._invocation),
            observation_until=runtime._diagnostic_observation_until,
            identity_policy=runtime.spec.identity_policy(),
            identity_close_until=runtime._temp_close_until,
        )

    async def _before_role(self):
        # Original exact R3 path unchanged. Generated R4C additionally
        # revalidates the acquired witness before each synthetic role.
        return None

    def _role_secret_allowed(self, kind, value):
        return None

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
        now, until = await _fresh(self._runtime)
        require(self._scope.due <= now < self._runtime.spec.deadline)
        async with self.engine.begin() as conn:
            await _configure(conn, self._scope, catalog_version=3)
            db_now = utc(
                (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
            )
            require(abs(db_now - now) <= timedelta(seconds=5))
            row = (
                await conn.execute(
                    text(
                        f"SELECT * FROM publication_f6.claim_reuse_send_v2({_SCOPE_ARGS},:current_until,:invocation)"
                    ),
                    self._scope.params()
                    | {"current_until": until, "invocation": self._invocation},
                )
            ).one_or_none()
            require(row is not None)
            material = Material(tuple(row.frames), row.caption)
            material.hashes()
            lease = Lease(
                self._scope.target,
                self._scope.due,
                UUID(str(row.send_owner)),
                row.epoch,
                utc(row.lease_until),
                Attempt(UUID(str(row.attempt)), row.group_id, material),
            )
        self._lease = lease
        self._source_post = row.source_post
        return lease

    async def claim(self, due):
        # VKWorker consumes the one already observed committed lease, never claims again.
        if self._delivered or self._lease is None or due != self._scope.due:
            return None
        self._delivered = True
        return self._lease

    async def _bind(self, conn, e, state, stage=None, ordinal=None, seq=None):
        lease = self._lease
        require(
            lease is not None
            and self._delivered
            and e.target == lease.target
            and e.epoch == lease.epoch
            and e.group_id == lease.attempt.group
        )
        await _configure(conn, self._scope, catalog_version=3)
        db_now = utc(
            (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        )
        require(abs(db_now - utc(self._runtime.clock())) <= timedelta(seconds=5))
        result = (
            await conn.execute(
                text(
                    f"SELECT publication_f6.bind_reuse_send_v2({_SCOPE_ARGS},:current_until,:invocation,:owner,:attempt,:state,:stage,:ordinal,:seq)"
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

    async def _bound(self, conn, e, due, state, expected=None):
        require(
            due == self._scope.due and (expected is None or expected == self._lease)
        )
        await self._bind(conn, e, state)
        result = await super()._bound_stock_rows(
            conn, e, due, state, expected=self._lease
        )
        require(result[0] == self._lease)
        return result

    async def reserve(self, lease, request, previous):
        require(lease is self._lease and self._payload is None)
        ack = await super().reserve(lease, request, previous)
        require(type(ack) is Committed and ack.request is request)
        self._committed = request
        return ack

    def bind_payload(self, intent, value):
        require(
            type(intent) is Intent
            and intent is self._committed
            and self._payload is None
            and intent.stage in ("save", "wall")
        )
        if intent.stage == "save":
            require(
                type(value) in (dict,) and set(value) == {"photo", "server", "hash"}
            )
            self._payload = {k: str(v) for k, v in value.items()}
        else:
            require(type(value) in (str,) and len(value) <= 1200)
            entries = value.split(",")
            require(
                len(entries) == 4
                and all(
                    entry.startswith(f"photo{ref.owner}_{ref.photo}")
                    and (
                        entry == f"photo{ref.owner}_{ref.photo}"
                        or entry.startswith(f"photo{ref.owner}_{ref.photo}_")
                    )
                    for entry, ref in zip(entries, intent.refs)
                )
            )
            self._payload = value

    async def finish(self, lease, intent, result):
        require(lease is self._lease and intent is self._committed)
        self._committed = None
        self._payload = None
        acknowledged = await super().finish(lease, intent, result)
        if acknowledged and intent.stage == "wall":
            self._acknowledged_post = result.value.post
        return acknowledged

    async def known(self, due, confirm=None):
        require(confirm is None)
        return await super().known(due)

    async def observe_unmatched(self, snapshot):
        raise BlockedError

    def register_gate(self, gate):
        require(all(gate is not x for x in self._gates))
        self._gates.append(gate)

    async def gate_wire(self, gate, request, photo, wall, reader):
        require(
            any(gate is x for x in self._gates)
            and type(request) is httpx.Request
            and request.method == "POST"
            and request.url.scheme == "https"
            and not request.url.userinfo
            and not request.url.fragment
            and not request.headers.get("authorization")
        )
        lease = self._lease
        require(lease is not None and self._delivered)
        url = str(request.url)
        intent = self._committed
        if url == "https://api.vk.com/method/wall.getById":
            ticket = vk_identity._context.get()
            require(
                ticket is not None
                and ticket is self._identity_authority._ticket
                and ticket.gate is gate
                and ticket.invocation == self._invocation
                and ticket.snapshot[0] == lease
                and not ticket.inner_entered
                and ticket.known.post != self._source_post
            )
            require(
                _token_form(request)
                == {
                    "posts": f"-{lease.attempt.group}_{ticket.known.post}",
                    "access_token": reader,
                    "v": "5.199",
                }
            )
            stage, ordinal, seq, state, operation = "read", 0, 1, "accepted", "read"
        else:
            require(type(intent) is Intent and intent.attempt is lease.attempt)
            stage, ordinal, seq, state = (
                intent.stage,
                intent.ordinal or 0,
                intent.number,
                "intent" if intent.stage == "wall" else "uploading",
            )
            if stage == "temp":
                ticket = vk_temp.current()
                require(
                    ticket is not None
                    and ticket.lease == lease
                    and ticket.intent is intent
                    and ticket.gate is gate
                    and ticket.request is request
                )
                if url == "https://api.vk.ru/method/photos.getWallUploadServer":
                    require(ticket.phase == "grant" and not ticket.grant_inner)
                    require(
                        _token_form(request)
                        == {
                            "group_id": str(lease.attempt.group),
                            "access_token": photo,
                            "v": "5.199",
                        }
                    )
                    operation = "grant"
                else:
                    require(
                        ticket.phase == "upload"
                        and not (ticket.bits & 1)
                        and ticket.grant_url == request.url
                        and ticket.format in (1, 2)
                        and request.headers.get("content-type", "").startswith(
                            "multipart/form-data;"
                        )
                    )
                    operation = "upload"
            elif stage == "save":
                require(
                    url == "https://api.vk.ru/method/photos.saveWallPhoto"
                    and type(self._payload) in (dict,)
                )
                require(
                    _token_form(request)
                    == self._payload
                    | {
                        "group_id": str(lease.attempt.group),
                        "access_token": photo,
                        "v": "5.199",
                    }
                )
                operation = "save"
            else:
                require(
                    stage == "wall"
                    and url == "https://api.vk.com/method/wall.post"
                    and type(self._payload) in (str,)
                )
                require(
                    _token_form(request)
                    == {
                        "owner_id": f"-{lease.attempt.group}",
                        "from_group": "1",
                        "message": lease.attempt.material.caption,
                        "attachments": self._payload,
                        "guid": lease.attempt.key.hex,
                        "access_token": wall,
                        "v": "5.199",
                    }
                )
                operation = "wall"
        # Irrevocable process-local one-shot before the first await. Concurrent
        # invocation of the same committed operation cannot both pass; no
        # refund after denial, timeout, cancellation or uncertain outcome.
        operation_key = (
            self._scope.occurrence,
            self._invocation,
            lease.attempt.key,
            lease.owner,
            stage,
            ordinal,
            seq,
            operation,
        )
        require(operation_key not in self._wire_used)
        self._wire_used.add(operation_key)
        e = await self._current_evidence()
        async with self.engine.begin() as conn:
            await self._bind(conn, e, state, stage, ordinal, seq)
        if operation in ("save", "wall"):
            self._payload = None


async def publish_reuse_r3(runtime):
    require(
        type(runtime.transport_factory) is SyntheticReuseTransportFactory
        and not runtime._shared_photo
        and runtime._bind_photo is None
        and runtime._admin_prep is None
        and runtime._reuse_scope_matches(runtime._reuse_scope)
    )
    status, _ = await runtime._reuse_preflight(ready_proof=True)
    require(status is True)
    return await _publish_scoped(runtime, _ReuseVKQueue(runtime), current_report)


async def _publish_scoped(runtime, queue, report_callback):
    """Shared private stock wire orchestration; callers bind exact typed scope."""
    from .runtime import _GatedTransport

    s = runtime.spec
    await queue.acquire()
    # Only after committed claim: acquire exact existing role bindings.
    await queue._before_role()
    read_role = await runtime.roles.reader()
    reader = role_secret(read_role, s.reader_source)
    queue._role_secret_allowed("reader", reader)
    await queue._before_role()
    wall = role_secret(await runtime.roles.community(), s.wall_source)
    queue._role_secret_allowed("community", wall)
    await queue._before_role()
    candidate = await runtime.roles.photo()
    photo = role_secret(candidate, s.photo_source, photo=True)
    queue._role_secret_allowed("photo", photo)
    await queue._before_role()
    require(
        type(candidate) is PhotoRole
        and candidate.still_current() is True
        and (
            candidate.scope.account,
            candidate.scope.group,
            candidate.scope.channel,
            candidate.scope.profile,
        )
        == (s.photo_account, s.group, str(s.channel), s.photo_source)
    )

    def reader_current():
        return type(read_role) is not VerifiedReadRole or read_role.current(
            s.group, int(time())
        )

    require(
        reader_current()
        and photo != wall
        and photo != reader
        and (wall != reader or type(read_role) is VerifiedReadRole)
    )

    async def role_check():
        require(candidate.still_current() is True and reader_current())

    async def check_request(gate, request):
        await queue.gate_wire(gate, request, photo, wall, reader)

    def gate():
        candidate_gate = _GatedTransport(
            role_check, runtime.transport_factory, check_request=check_request
        )
        queue.register_gate(candidate_gate)
        return candidate_gate

    read = WallRead(
        s.group, reader, gate, clock=lambda: int(time()), current=reader_current
    )
    transport = BoundVKTransport(
        s.group,
        photo,
        wall,
        gate,
        candidate.still_current,
        reader_current,
        blank_until=runtime._diagnostic_observation_until,
        close_until=runtime._temp_close_until,
        clock=runtime.clock,
        reuse_authority=queue,
    )
    wire = VKAdapter(Platform("vk", str(s.group), wall, photo, True), 30)
    try:
        worker = VKWorker(queue, wire, transport, read)
        result = await worker.send_once(s.due)
        if result in ("confirmed", "confirmed_unverified"):
            try:
                async with asyncio.timeout(5):
                    report = await report_callback(runtime)
            except Exception:
                return "accepted_unverified"
            if (
                report is None
                or report.state != "confirmed"
                or queue._acknowledged_post is None
                or report.known_post != queue._acknowledged_post
            ):
                return "accepted_unverified"
            return (
                "confirmed"
                if result == "confirmed" and report.content_status == "exact_ref_match"
                else "confirmed_unverified"
            )
        return result
    finally:
        await transport.aclose()
