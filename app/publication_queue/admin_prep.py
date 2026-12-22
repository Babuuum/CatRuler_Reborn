"""Private administrator admission; all effects authorized by scoped SQL."""

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from asyncpg.pgproto.pgproto import UUID as PGUUID
from sqlalchemy import text

from .admin_prep_ticket import AdminPrepTicket

_KEYS = frozenset({"version", "approval", "plan", "configuration", "expires"})
_CLAIM = text(
    """SELECT * FROM catruler_admin_prep.claim_v1(
    :approval,:occurrence,:target,:due,:epoch,:group,:account,:source,:image,
    :configuration,:plan,:deadline,:proof_expiry)"""
)
_PROOF = text(
    """SELECT catruler_admin_prep.proof_v1(
    :approval,:occurrence,:target,:due,:epoch,:group,:account,:source,:image,
    :configuration,:plan,:prep_owner,:lease,:expiry,:day,CAST(:started AS boolean))"""
)
_SEND = text(
    """SELECT catruler_admin_prep.send_scope_v1(
    :approval,:occurrence,:target,:due,:epoch,:group,:account,:source,:image,
    :configuration,:plan,:deadline,:request_expiry)"""
)
_ADMIT_SEND = text(
    """SELECT catruler_admin_prep.admit_send_v1(
    :approval,:occurrence,:target,:due,:epoch,:group,:account,:source,:image,
    :configuration,:plan,:deadline,:request_expiry,:vk_owner)"""
)
_ISSUE = text(
    """SELECT catruler_admin_prep.issue_v1(
    :approval,:occurrence,:target,:due,:epoch,:group,:account,:source,:image,
    :configuration,:plan,CAST(:worker AS name),:request_expiry)"""
)
_REVOKE = text("SELECT catruler_admin_prep.revoke_v1(:approval)")


def _unique(values):
    out = dict(values)
    if len(out) != len(values):
        raise ValueError("invalid admin prep envelope")
    return out


@dataclass(frozen=True, repr=False)
class AdminEnvelope:
    approval: UUID
    plan: str
    configuration: str
    expires: datetime

    @classmethod
    def parse(cls, raw):
        if type(raw) not in (bytes,) or not 1 <= len(raw) <= 1024:
            raise ValueError("invalid admin prep envelope")
        obj = json.loads(raw.decode("ascii"), object_pairs_hook=_unique)
        if (
            type(obj) not in (dict,)
            or obj.keys() != _KEYS
            or type(obj["version"]) not in (int,)
            or obj["version"] != 1
        ):
            raise ValueError("invalid admin prep envelope")
        result = cls(
            UUID(obj["approval"]),
            obj["plan"],
            obj["configuration"],
            datetime.fromisoformat(obj["expires"]),
        )
        if result.payload() != obj:
            raise ValueError("invalid admin prep envelope")
        return result

    def payload(self):
        if (
            type(self.approval) is not UUID
            or not self.approval.int
            or not all(
                type(x) in (str,) and re.fullmatch(r"[a-f0-9]{64}", x)
                for x in (self.plan, self.configuration)
            )
            or type(self.expires) is not datetime
            or self.expires.tzinfo is not UTC
        ):
            raise ValueError("invalid admin prep envelope")
        return dict(
            version=1,
            approval=str(self.approval),
            plan=self.plan,
            configuration=self.configuration,
            expires=self.expires.isoformat(),
        )

    def matches(self, spec):
        self.payload()
        return (
            self.plan == spec.plan_hash()
            and spec.prepare_at.date() == spec.due.date()
            and spec.due < self.expires <= spec.deadline
            and self.expires
            <= datetime.combine(
                spec.due.date() + timedelta(days=1), datetime.min.time(), UTC
            )
        )


def role_configuration_digest(record):
    """Fingerprint the root-verified descriptor mapping, never a secret FD."""
    return hashlib.sha256(
        json.dumps(
            record, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
    ).hexdigest()


def params(spec, envelope):
    if type(envelope) is not AdminEnvelope or not envelope.matches(spec):
        raise ValueError("invalid admin prep binding")
    return dict(
        approval=envelope.approval,
        occurrence=spec.occurrence,
        target=spec.target,
        due=spec.due,
        epoch=spec.epoch,
        group=spec.group,
        account=spec.generation_account,
        source=spec.source,
        image=spec.image,
        configuration=envelope.configuration,
        plan=envelope.plan,
        deadline=spec.deadline,
    )


async def issue(engine, spec, envelope):
    values = params(spec, envelope)
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL lock_timeout='500ms'"))
        result = await conn.execute(
            _ISSUE, values | dict(worker=spec.db_role, request_expiry=envelope.expires)
        )
        accepted = result.scalar_one() is True
    return accepted


async def revoke(engine, spec, envelope):
    values = params(spec, envelope)
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL lock_timeout='500ms'"))
        result = await conn.execute(_REVOKE, dict(approval=values["approval"]))
        accepted = result.scalar_one() is True
    return accepted


def db_uuid(value):
    # The pinned asyncpg UUID is a distinct immutable subtype; normalize only
    # these two known database scalar types before the exact private codec.
    if type(value) not in (UUID, PGUUID):
        raise ValueError("invalid admin prep owner")
    return UUID(int=value.int)


async def claim(engine, spec, envelope, proof_expiry):
    values = params(spec, envelope)
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL lock_timeout='500ms'"))
        row = (
            await conn.execute(_CLAIM, values | dict(proof_expiry=proof_expiry))
        ).one_or_none()
        if row is None:
            return None
        ticket = AdminPrepTicket(
            envelope.approval,
            spec.occurrence,
            db_uuid(row.owner),
            spec.target,
            spec.epoch,
            spec.group,
            spec.generation_account,
            "cf_flux_klein",
            spec.source,
            spec.image,
            envelope.plan,
            envelope.configuration,
            row.utc_day,
            spec.prepare_at,
            spec.due,
            spec.deadline,
            row.expires_at.astimezone(UTC),
            row.lease_until.astimezone(UTC),
        )
        if not ticket.valid() or ticket.expires != envelope.expires:
            raise ValueError("invalid admin prep acknowledgement")
    return ticket


async def verify_on(conn, spec, envelope, ticket, *, started):
    if (
        type(ticket) is not AdminPrepTicket
        or not ticket.matches_spec(spec)
        or (ticket.approval, ticket.settings, ticket.expires)
        != (envelope.approval, envelope.configuration, envelope.expires)
    ):
        return False
    values = params(spec, envelope)
    result = await conn.execute(
        _PROOF,
        values
        | dict(
            prep_owner=ticket.owner,
            lease=ticket.lease,
            expiry=ticket.expires,
            day=ticket.utc_day,
            started=started,
        ),
    )
    return result.scalar_one() is True


async def verify_send_on(conn, spec, envelope):
    values = params(spec, envelope)
    result = await conn.execute(_SEND, values | dict(request_expiry=envelope.expires))
    return result.scalar_one() is True


async def admit_send_on(conn, spec, envelope, vk_owner):
    values = params(spec, envelope)
    result = await conn.execute(
        _ADMIT_SEND, values | dict(request_expiry=envelope.expires, vk_owner=vk_owner)
    )
    return result.scalar_one() is True
