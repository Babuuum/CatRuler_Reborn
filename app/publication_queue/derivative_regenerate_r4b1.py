"""Exact owned-synthetic B1 database protocol; no execution/provider authority."""

from dataclasses import dataclass
from datetime import UTC, date, datetime
from uuid import UUID
from weakref import WeakSet

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from .derivative_admission import DerivativeAdmissionError, require
from .derivative_guard import DerivativeHoldError, derivative_key
from .derivative_regenerate_r4a import (
    RegenerationClaimTicketV4,
    RegenerationScopeTicketV4,
    _configure,
    _uuid,
    claim_regeneration_r4a,
)

_ARGS = ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:owner,:claim_at,:lease,:claim_deployment_until,:day,:used"
_LIMITS = ":deployment_until,:free_until,:billing_until"
_HOLD = ("regeneration_b1_hold", None)
_ERRORS = (DerivativeAdmissionError, DerivativeHoldError, DBAPIError)


@dataclass(frozen=True, repr=False)
class SyntheticB1RestrictionsV4:
    """Finite UTC restrictions only; never actual Deployment/Free/Billing proof."""

    deployment_until: datetime
    free_until: datetime
    billing_until: datetime

    def params(self):
        require(
            all(
                type(v) is datetime and v.tzinfo is UTC
                for v in (self.deployment_until, self.free_until, self.billing_until)
            )
        )
        return dict(
            deployment_until=self.deployment_until,
            free_until=self.free_until,
            billing_until=self.billing_until,
        )


# Trusted process-local capability registry. Weak identity entries disappear
# on consumption or garbage collection; never reconstructed from DB receipts.
_ISSUE = object()
_ISSUED = WeakSet()


class _Capability:
    __slots__ = ("_issuer", "__weakref__")

    def __init__(self, sentinel, issuer):
        require(sentinel is _ISSUE)
        object.__setattr__(self, "_issuer", issuer)

    def __setattr__(self, name, value):
        raise AttributeError("private immutable capability")

    def __delattr__(self, name):
        raise AttributeError("private immutable capability")

    def __repr__(self):
        return "<private B1 one-shot capability>"

    def __reduce__(self):
        raise TypeError("private capability cannot be serialized")

    def __reduce_ex__(self, protocol):
        raise TypeError("private capability cannot be serialized")

    def __copy__(self):
        raise TypeError("private capability cannot be copied")

    def __deepcopy__(self, memo):
        raise TypeError("private capability cannot be copied")


class _KnownClaimV4(_Capability):
    __slots__ = ("claim",)

    def __init__(self, sentinel, issuer, claim):
        super().__init__(sentinel, issuer)
        object.__setattr__(self, "claim", claim)


class _KnownStartedV4(_Capability):
    __slots__ = ("claim", "start_id", "attempt_nonce")

    def __init__(self, sentinel, issuer, claim, start_id, attempt_nonce):
        super().__init__(sentinel, issuer)
        object.__setattr__(self, "claim", claim)
        object.__setattr__(self, "start_id", start_id)
        object.__setattr__(self, "attempt_nonce", attempt_nonce)


class _KnownReservedV4(_Capability):
    __slots__ = ("started", "reservation_nonce")

    def __init__(self, sentinel, issuer, started, reservation_nonce):
        super().__init__(sentinel, issuer)
        object.__setattr__(self, "started", started)
        object.__setattr__(self, "reservation_nonce", reservation_nonce)


def _mint(cls, issuer, *args):
    cap = cls(_ISSUE, issuer, *args)
    _ISSUED.add(cap)
    return cap


def _take(cap, cls, issuer):
    # Synchronous before first await/SQL, same identity/issuer only. No
    # restoration on error, cancellation, rollback, timeout or unknown ACK.
    require(type(cap) is cls and cap._issuer is issuer and cap in _ISSUED)
    _ISSUED.remove(cap)


@dataclass(frozen=True, repr=False)
class B1FixtureFenceReceiptV4:
    """Metadata only. No nonce, provider operation or executable capability."""

    fence_id: UUID
    status: str = "fixture_only_fenced"


def _claim_params(claim):
    require(
        type(claim) is RegenerationClaimTicketV4
        and _uuid(claim.owner)
        and all(
            type(v) is datetime and v.tzinfo is UTC
            for v in (claim.claimed_at, claim.lease_until, claim.deployment_until)
        )
        and type(claim.quota_day) is date
        and type(claim.quota_used) in (int,)
        and claim.quota_used > 0
    )
    return claim.scope.params() | dict(
        owner=claim.owner,
        claim_at=claim.claimed_at,
        lease=claim.lease_until,
        claim_deployment_until=claim.deployment_until,
        day=claim.quota_day,
        used=claim.quota_used,
    )


def _params(engine, claim, restrictions=None, *, read_only=False):
    require(not engine.echo and engine.sync_engine.hide_parameters)
    p = _claim_params(claim)
    if not read_only:
        require(type(restrictions) is SyntheticB1RestrictionsV4)
        p |= restrictions.params()
    return p


async def _connection(conn, claim, *, read_only=False):
    await _configure(conn, worker=True, read_only=read_only, catalog_version="r4b1")
    # Exact marker is scoped to the claim; no row/material locks before creator.
    require(await derivative_key(conn, claim.scope.target, claim.scope.due))


async def _call(conn, name, args, p):
    # Only internal literal procedure names; no caller identifiers.
    return (
        await conn.execute(text(f"SELECT publication_f6.{name}({args})"), p)
    ).scalar_one()


async def claim_regeneration_b1(engine, scope, restrictions):
    """Only a known committed exact B1 claim mints the private begin capability."""
    try:
        require(
            type(scope) is RegenerationScopeTicketV4
            and type(restrictions) is SyntheticB1RestrictionsV4
        )
        restrictions.params()
        status, claim = await claim_regeneration_r4a(
            engine, scope, restrictions.deployment_until, catalog_version="r4b1"
        )
        require(
            status == "regen-prep-claimed-r4a"
            and type(claim) is RegenerationClaimTicketV4
            and claim.scope == scope
        )
        return status, _mint(_KnownClaimV4, engine, claim)
    except _ERRORS:
        return _HOLD


async def begin_and_start_regeneration_b1(engine, known_claim, restrictions):
    """Reserve original start xid, commit durable attempt separately, then start.

    Return a private capability only after both known commit ACKs. Any failure
    or uncertain result burns/retains the prior fence and has no retry path.
    """
    try:
        _take(known_claim, _KnownClaimV4, engine)
        claim = known_claim.claim
        p = _params(engine, claim, restrictions)
        async with engine.begin() as start_conn:
            await _connection(start_conn, claim)
            ident = (
                await start_conn.execute(
                    text(
                        "SELECT pg_backend_pid(),pg_current_xact_id()::text,backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid() AND datname=current_database() AND usename=session_user"
                    )
                )
            ).one()
            async with engine.begin() as creator:
                await _connection(creator, claim)
                attempt_nonce = await _call(
                    creator,
                    "begin_regeneration_prepare_b1_v4",
                    _ARGS + "," + _LIMITS + ",:pid,:xid,:backend_start",
                    p | dict(pid=ident[0], xid=ident[1], backend_start=ident[2]),
                )
                require(attempt_nonce is not None)
                attempt_nonce = UUID(str(attempt_nonce))
                require(_uuid(attempt_nonce))
            # Original xid remains reserved; no material/target/roster lock until now.
            start_id = await _call(
                start_conn,
                "start_regeneration_prepare_b1_v4",
                _ARGS + "," + _LIMITS + ",:attempt_nonce",
                p | dict(attempt_nonce=attempt_nonce),
            )
            require(start_id is not None)
            start_id = UUID(str(start_id))
            require(_uuid(start_id))
        return "started_db_only", _mint(
            _KnownStartedV4, engine, claim, start_id, attempt_nonce
        )
    except _ERRORS:
        return _HOLD


async def reserve_regeneration_b1(engine, started, restrictions, ordinal=0):
    """Only a prior known start ACK may request synthetic ordinal0 reservation."""
    try:
        require(
            type(started) is _KnownStartedV4
            and _uuid(started.start_id)
            and _uuid(started.attempt_nonce)
            and type(ordinal) in (int,)
            and ordinal == 0
        )
        _take(started, _KnownStartedV4, engine)
        claim = started.claim
        p = _params(engine, claim, restrictions)
        async with engine.begin() as conn:
            await _connection(conn, claim)
            reservation_nonce = await _call(
                conn,
                "reserve_regeneration_caption_b1_v4",
                _ARGS + "," + _LIMITS + ",:attempt_nonce,:start_id,:ordinal",
                p
                | dict(
                    attempt_nonce=started.attempt_nonce,
                    start_id=started.start_id,
                    ordinal=ordinal,
                ),
            )
            require(reservation_nonce is not None)
            reservation_nonce = UUID(str(reservation_nonce))
            require(_uuid(reservation_nonce))
        return "reserved_db_only", _mint(
            _KnownReservedV4, engine, started, reservation_nonce
        )
    except _ERRORS:
        return _HOLD


async def fence_regeneration_b1(engine, reserved, restrictions, ordinal=0):
    """Fixture-only metadata receipt, not possible-wire or external permission."""
    try:
        require(
            type(reserved) is _KnownReservedV4
            and type(reserved.started) is _KnownStartedV4
            and _uuid(reserved.reservation_nonce)
            and _uuid(reserved.started.start_id)
            and _uuid(reserved.started.attempt_nonce)
            and type(ordinal) in (int,)
            and ordinal == 0
        )
        _take(reserved, _KnownReservedV4, engine)
        started = reserved.started
        claim = started.claim
        p = _params(engine, claim, restrictions)
        async with engine.begin() as conn:
            await _connection(conn, claim)
            fence_id = await _call(
                conn,
                "fence_regeneration_dispatch_b1_v4",
                _ARGS
                + ","
                + _LIMITS
                + ",:attempt_nonce,:start_id,:reservation_nonce,:ordinal",
                p
                | dict(
                    attempt_nonce=started.attempt_nonce,
                    start_id=started.start_id,
                    reservation_nonce=reserved.reservation_nonce,
                    ordinal=ordinal,
                ),
            )
            require(fence_id is not None)
            fence_id = UUID(str(fence_id))
            require(_uuid(fence_id))
        return "fixture_only_fenced", B1FixtureFenceReceiptV4(fence_id)
    except _ERRORS:
        return _HOLD


async def report_regeneration_b1(engine, claim):
    """Read-only bounded stage/clock metadata, cannot mint a capability."""
    try:
        p = _params(engine, claim, read_only=True)
        async with engine.begin() as conn:
            await _connection(conn, claim, read_only=True)
            row = (
                await conn.execute(
                    text(
                        f"SELECT * FROM publication_f6.report_regeneration_b1_v4({_ARGS})"
                    ),
                    p,
                )
            ).one_or_none()
            require(
                row is not None
                and row.stage
                in (
                    "claim_only",
                    "attempt_fenced_db_only",
                    "started_db_only",
                    "reserved_db_only",
                    "fixture_only_fenced",
                    "drift_hold",
                )
                and type(row.within_window) in (bool,)
            )
            return row.stage, row.within_window
    except _ERRORS:
        return "regeneration_b1_hold", False
