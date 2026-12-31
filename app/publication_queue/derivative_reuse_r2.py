"""Private direct synthetic R2 preparation; no provider or publication adapter."""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from .derivative_admission import DerivativeAdmissionError, require
from .derivative_guard import DerivativeHoldError, derivative_key
from .derivative_reuse_r1 import (
    ReuseClaimTicketV2,
    ReuseScopeTicketV2,
    _catalog,
    _worker_call,
    _worker_fixture,
    seal_reuse_scope_r1,
)
from .domain import Material, digest, utc
from .generation_adapter import ImagePayloadError, image_fingerprint

# Complete R2 overlay manifest; R1's unchanged routines remain mandatory.
_ROUTINES_R2 = {
    "reuse_copy_identity_r2_v2": (
        "publication_f6.reuse_prepare_attempt_v2",
        "d335c7e1a5e2d0fdc6ddde556b6dbe132b7e48047af4d19d28bd6459ccc239ff",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_attempt_binding_r2_v2": (
        "publication_f6.reuse_execution_scope_v2, publication_f6.reuse_claim_witness_v2, publication_f6.reuse_prepare_attempt_v2",
        "632dfbc28ee8b4828467f809e2dd8c98af909d329f124efa0c3aa7d22c29332e",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_origin_binding_r2_v2": (
        "publication_f6.reuse_execution_scope_v2, publication_f6.reuse_claim_witness_v2, publication_f6.reuse_prepare_attempt_v2, publication_f6.reuse_material_origin_v2",
        "c6c34696b4ec803c95cf7c70119e5fd76469c676eebb5f268706a882b8628d98",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_historical_identity_r2_v2": (
        "publication_f6.reuse_execution_scope_v2",
        "8d00593bbfe91d41fc10ef4609ab56abb628c4ba8d8fb0bde45cdf6de968dd3b",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_r2_shape_v2": (
        "publication_f6.reuse_execution_scope_v2, publication_f6.reuse_claim_witness_v2, publication_f6.reuse_prepare_attempt_v2, publication_f6.reuse_material_origin_v2, text",
        "ca0a10d7f16020b293cd914e7c23de2c2239ca06f97ff9708c8d9487297c3435",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_attempt_guard_r2_v2": (
        "",
        "849cdae3ca9202e17c8fb8317efa801de03e574bc1a8e5e3eafbac0b59843a87",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_origin_guard_r2_v2": (
        "",
        "c4b1b33b42379a220ac25051b40aa3d3f35e29b7fe6ef67e5f631eaa32198f8d",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp", "timezone": "UTC"},
        1,
    ),
    "begin_reuse_prepare_r2_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, uuid, timestamp with time zone, timestamp with time zone, timestamp with time zone, date, integer, timestamp with time zone, integer, text, timestamp with time zone",
        "ac9170bd1d9a20f49d7ed549cef69070ff0e6924acd926e3f7f055f5afb6c454",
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
    "load_reuse_material_r2_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, uuid, timestamp with time zone, timestamp with time zone, timestamp with time zone, date, integer, timestamp with time zone, uuid",
        "254276957058e2f9190a87da603ed7eff4d284d918d79df6d47da4d8beb6dda8",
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
    "finish_reuse_material_r2_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, uuid, timestamp with time zone, timestamp with time zone, timestamp with time zone, date, integer, timestamp with time zone, uuid",
        "f34773a3934dd586102150ea69dcefe626b49794cb88af23b3406275cee80533",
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
    "reuse_origin_final_r2_v2": (
        "",
        "587a2ee2d5c50510a08bfb7bd5a147ee639a5457cccb436755636d57dc49c5a1",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "preflight_reuse_r2_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, timestamp with time zone",
        "0a053cabb1000d261c346c23621a0b8c42ac559c7350e7ba894cf8ad8d091cdd",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp", "timezone": "UTC"},
        2,
    ),
    "proof_reuse_ready_r2_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, timestamp with time zone",
        "9660352f63b94db0eeebf2a2d17ac37359177a907e0ff14ac9be831c9a7d2067",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        2,
    ),
    "derivative_appointment_guard_v2": (
        "",
        "a74d91a117baf034f7a056e11e4624e12eaf2be01be7b387dfdeb5db5aed76a2",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
}

_SCOPE_ARGS = ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest"
_CLAIM_ARGS = (
    _SCOPE_ARGS + ",:owner,:claimed,:lease,:claim_until,:day,:used,:current_until"
)


@dataclass(frozen=True, repr=False)
class _CopyIdentity:
    pid: int
    xid: str
    backend_start: datetime


def _bound(until):
    require(type(until) is datetime and until.tzinfo is UTC)
    return until


def _ticket_params(ticket, until):
    require(
        type(ticket) is ReuseClaimTicketV2 and type(ticket.scope) is ReuseScopeTicketV2
    )
    return ticket.scope.params() | dict(
        owner=ticket.owner,
        claimed=ticket.claimed_at,
        lease=ticket.lease_until,
        claim_until=ticket.deployment_until,
        day=ticket.quota_day,
        used=ticket.quota_used,
        current_until=_bound(until),
    )


async def _configure(conn, scope, *, read_only=False, catalog_version=2):
    if read_only:
        await conn.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        )
    for stmt in (
        "SET LOCAL lock_timeout='500ms'",
        "SET LOCAL statement_timeout='5s'",
        "SET LOCAL search_path=pg_catalog,pg_temp",
        "SET LOCAL timezone='UTC'",
    ):
        await conn.execute(text(stmt))
    await _worker_fixture(conn)
    await _catalog(conn, catalog_version)
    require(await derivative_key(conn, scope.target, scope.due))


async def seal_reuse_scope_r2(engine, plan, authority, *, catalog_version=2):
    return await seal_reuse_scope_r1(
        engine, plan, authority, _catalog_version=catalog_version
    )


async def claim_reuse_r2(engine, scope, until, *, catalog_version=2):
    return await _worker_call(
        engine,
        scope,
        "claim",
        current_deployment_until=until,
        catalog_version=catalog_version,
    )


async def verify_reuse_claim_r2(engine, ticket, *, catalog_version=2):
    if type(ticket) is not ReuseClaimTicketV2:
        return False
    return await _worker_call(
        engine, ticket.scope, "verify", ticket, catalog_version=catalog_version
    )


async def reconcile_reuse_claim_r2(engine, scope, *, catalog_version=2):
    return await _worker_call(engine, scope, "proof", catalog_version=catalog_version)


async def preflight_reuse_scope_r2(
    engine, scope, until, local_now, *, ready_proof=False, catalog_version=2
):
    require(
        type(scope) is ReuseScopeTicketV2
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    async with engine.begin() as conn:
        await _configure(conn, scope, read_only=True, catalog_version=catalog_version)
        now = utc((await conn.execute(text("SELECT clock_timestamp()"))).scalar_one())
        require(abs(now - local_now) <= timedelta(seconds=5))
        sql_name = "proof_reuse_ready_r2_v2" if ready_proof else "preflight_reuse_r2_v2"
        result = (
            await conn.execute(
                text(f"SELECT publication_f6.{sql_name}({_SCOPE_ARGS},:current_until)"),
                scope.params() | {"current_until": _bound(until)},
            )
        ).scalar_one()
        require(
            result is True if ready_proof else result in ("pending", "claimed", "ready")
        )
        return result


async def _reserve_copy_identity(conn, scope, *, catalog_version=2):
    # No app target/material/row lock before the durable attempt commits.
    await _configure(conn, scope, catalog_version=catalog_version)
    row = (
        await conn.execute(
            text(
                """
      SELECT pg_backend_pid(),pg_current_xact_id()::text,a.backend_start,current_setting('transaction_isolation')
      FROM pg_stat_activity a WHERE a.pid=pg_backend_pid() AND a.datname=current_database() AND a.usename=session_user
    """
            )
        )
    ).one()
    require(row[3] == "read committed" and row[0] > 0 and row[1].isdigit())
    return _CopyIdentity(row[0], row[1], row[2])


async def _begin_attempt(engine, ticket, until, copy, *, catalog_version=2):
    require(type(copy) is _CopyIdentity)
    p = _ticket_params(ticket, until) | dict(
        copy_pid=copy.pid, copy_xid=copy.xid, copy_start=copy.backend_start
    )
    # Separate committed transaction. Nonce is never returned from any
    # readback, exception or Runtime status; no redispatch after unknown ACK.
    async with engine.begin() as creator:
        await _configure(creator, ticket.scope, catalog_version=catalog_version)
        nonce = (
            await creator.execute(
                text(
                    f"SELECT publication_f6.begin_reuse_prepare_r2_v2({_CLAIM_ARGS},:copy_pid,:copy_xid,:copy_start)"
                ),
                p,
            )
        ).scalar_one()
        require(nonce is not None)
        nonce = UUID(str(nonce))
    return nonce


async def _load_copy(conn, ticket, until, nonce):
    require(type(nonce) is UUID and bool(nonce.int))
    row = (
        await conn.execute(
            text(
                f"SELECT * FROM publication_f6.load_reuse_material_r2_v2({_CLAIM_ARGS},:nonce)"
            ),
            _ticket_params(ticket, until) | {"nonce": nonce},
        )
    ).one_or_none()
    require(row is not None)
    return row


def _validate_loaded(row):
    # Inspect the exact bounded bytes returned by the same locked copy
    # transaction. Never normalize/re-encode or supply material to finish.
    try:
        material = Material(tuple(row.frames), row.caption)
        hashes = material.hashes()
        pixels = tuple(image_fingerprint(frame) for frame in material.frames)
        require(
            digest(material.caption.encode("utf-8")) == row.caption_sha
            and hashes == tuple(row.frame_hashes)
            and tuple(map(len, material.frames)) == tuple(row.frame_lengths)
            and len(set(pixels)) == 4
            and pixels == tuple(row.pixel_hashes)
        )
    except (ValueError, TypeError, ImagePayloadError):
        raise DerivativeAdmissionError("reuse_copy_decode_hold") from None


async def _finish_copy(conn, ticket, until, nonce):
    return (
        await conn.execute(
            text(
                f"SELECT publication_f6.finish_reuse_material_r2_v2({_CLAIM_ARGS},:nonce)"
            ),
            _ticket_params(ticket, until) | {"nonce": nonce},
        )
    ).scalar_one() is True


async def prepare_reuse_r2(
    engine, ticket, until, refresh_deployment, *, catalog_version=2
):
    """One creator + one copy transaction; never retry a consumed attempt."""
    require(
        type(ticket) is ReuseClaimTicketV2
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    try:
        async with asyncio.timeout(15):
            async with engine.connect() as conn:
                tx = await conn.begin()
                try:
                    identity = await _reserve_copy_identity(
                        conn, ticket.scope, catalog_version=catalog_version
                    )
                    nonce = await _begin_attempt(
                        engine, ticket, until, identity, catalog_version=catalog_version
                    )
                    row = await _load_copy(conn, ticket, until, nonce)
                    _validate_loaded(row)
                    del row
                    # Revalidate the actual trusted Runtime DeploymentProof
                    # after decoding, before server-side material copy.
                    fresh_until = _bound(await refresh_deployment())
                    require(await _finish_copy(conn, ticket, fresh_until, nonce))
                    # The immutable origin's deferred trigger independently
                    # checks final READY shape/time. No constraint-mode change.
                    await tx.commit()
                finally:
                    if tx.is_active:
                        await tx.rollback()
        return "ready"
    except (DerivativeAdmissionError, DerivativeHoldError, DBAPIError, TimeoutError):
        return "prep_unresolved"
