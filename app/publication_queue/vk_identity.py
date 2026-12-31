"""Private, one-use evidence for an independently observed known VK post.

No payload, credentials, or raw response is persisted. The process boundary is
trusted, not a cryptographic proof of VK's response. The DB checks exact bindings
and atomically couples eligible evidence with the publication transition.
"""

import asyncio
import math
import re
import struct
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
from uuid import UUID

from .domain import utc
from .vk_contract import KnownPost, PhotoRef

VERSION = 1
_context = ContextVar("vk_identity_private_read", default=None)


def digest_refs(refs):
    if (
        type(refs) is not tuple
        or len(refs) != 4
        or any(type(ref) is not PhotoRef for ref in refs)
        or len(set(refs)) != 4
    ):
        raise ValueError("invalid identity references")
    return sha256(
        b"".join(struct.pack(">qq", ref.owner, ref.photo) for ref in refs)
    ).digest()


@dataclass(frozen=True, slots=True)
class IdentityPolicy:
    occurrence: UUID
    plan_hash: str
    source_sha: str
    source_tree: str
    installed_oci: str
    version: int = VERSION

    def __post_init__(self):
        if not (
            type(self.version) in (int,)
            and self.version == VERSION
            and type(self.occurrence) is UUID
            and self.occurrence.int
            and all(
                type(x) in (str,) and re.fullmatch(pattern, x)
                for x, pattern in (
                    (self.plan_hash, r"[a-f0-9]{64}"),
                    (self.source_sha, r"[a-f0-9]{40}"),
                    (self.source_tree, r"[a-f0-9]{40}"),
                    (self.installed_oci, r"sha256:[a-f0-9]{64}"),
                )
            )
        ):
            raise ValueError("invalid publication identity policy")

    def parameters(self):
        return dict(
            occurrence=self.occurrence,
            plan_hash=self.plan_hash,
            source_sha=self.source_sha,
            source_tree=self.source_tree,
            installed_oci=self.installed_oci,
            policy_version=self.version,
        )


@dataclass(frozen=True, slots=True, repr=False)
class _Receipt:
    started: datetime
    finished: datetime
    elapsed_ms: int
    provider_date: int | None
    refs: tuple[PhotoRef, ...] | None
    proof_bits: int

    @property
    def publication(self):
        return "confirmed" if self.refs is not None else "unverified"


@dataclass(slots=True, eq=False, repr=False)
class _Ticket:
    snapshot: tuple
    invocation: UUID
    reserved_at: datetime
    accepted_at: datetime
    wall_finished_at: datetime
    read_start_at: datetime
    deadline: datetime
    close_until: float
    gate: object = field(default=None, repr=False)
    wall_clock: object = field(default=None, repr=False)
    current: object = field(default=None, repr=False)
    inner_entered: bool = False
    read_entered: bool = False
    response_complete: bool = False
    transport_closed: bool = False
    role_current: bool = False
    receipt: _Receipt | None = None
    receipt_consumed: bool = False
    record_dispatched: bool = False
    abandoned: bool = False

    @property
    def known(self):
        return self.snapshot[1]


class ReadAuthority:
    """One exact ticket per invocation. No public StageResult authorizes confirmation."""

    def __init__(self):
        self._ticket = None
        self._issued = False

    def issue(
        self,
        snapshot,
        invocation,
        reserved_at,
        accepted_at,
        wall_finished_at,
        read_start_at,
        deadline,
        close_until,
    ):
        if (
            self._issued
            or type(snapshot) is not tuple
            or len(snapshot) != 2
            or type(snapshot[1]) is not KnownPost
            or type(invocation) is not UUID
            or not invocation.int
            or type(close_until) not in (float,)
            or not math.isfinite(close_until)
            or not utc(reserved_at)
            <= utc(wall_finished_at)
            <= utc(accepted_at)
            <= utc(read_start_at)
            < utc(deadline)
        ):
            raise ValueError("identity read not admitted")
        self._issued = True
        self._ticket = _Ticket(
            snapshot,
            invocation,
            utc(reserved_at),
            utc(accepted_at),
            utc(wall_finished_at),
            utc(read_start_at),
            utc(deadline),
            close_until,
        )
        return self._ticket

    def consume(self, snapshot, ticket, receipt):
        if (
            ticket is not self._ticket
            or ticket is None
            or snapshot is not ticket.snapshot
            or receipt is not ticket.receipt
            or type(receipt) is not _Receipt
            or not ticket.read_entered
            or ticket.receipt_consumed
            or ticket.abandoned
        ):
            raise ValueError("identity evidence not admitted")
        # No replay even when the subsequent commit ACK is lost.
        ticket.receipt_consumed = True
        return receipt

    def dispatch(self, ticket):
        if (
            type(ticket) is not _Ticket
            or ticket is not self._ticket
            or not ticket.receipt_consumed
            or ticket.record_dispatched
            or ticket.abandoned
        ):
            raise ValueError("identity recording not admitted")
        ticket.record_dispatched = True

    def abandon(self, snapshot, ticket):
        if (
            type(ticket) is not _Ticket
            or ticket is not self._ticket
            or snapshot is not ticket.snapshot
            or ticket.abandoned
            or ticket.record_dispatched
        ):
            raise ValueError("identity unknown close not admitted")
        ticket.abandoned = True


@contextmanager
def read_scope(ticket, gate, wall_clock, current):
    if (
        type(ticket) is not _Ticket
        or ticket.read_entered
        or ticket.abandoned
        or _context.get() is not None
    ):
        raise ValueError("identity reader not admitted")
    ticket.read_entered = True
    ticket.gate = gate
    ticket.wall_clock = wall_clock
    ticket.current = current
    token = _context.set(ticket)
    try:
        yield
    finally:
        _context.reset(token)


def enter_inner(gate, request):
    ticket = _context.get()
    if ticket is None:
        return
    if (
        ticket.gate is not gate
        or ticket.inner_entered
        or request.method != "POST"
        or str(request.url) != "https://api.vk.com/method/wall.getById"
        or ticket.current() is not True
        or not ticket.read_start_at <= utc(ticket.wall_clock()) < ticket.deadline
        or not asyncio.get_running_loop().time() < ticket.close_until
    ):
        raise ValueError("identity inner transport not admitted")
    ticket.inner_entered = True


def complete(ticket, *, started, finished, elapsed, refs=None, provider_date=None):
    if (
        type(ticket) is not _Ticket
        or not ticket.read_entered
        or ticket.receipt is not None
        or ticket.abandoned
        or type(started) is not datetime
        or type(finished) is not datetime
        or not math.isfinite(elapsed)
    ):
        raise ValueError("identity receipt not admitted")
    started, finished = utc(started), utc(finished)
    # Negative observations never carry inferred attachment IDs.
    timing = (
        0 <= elapsed <= 15
        and ticket.read_start_at <= started <= finished < ticket.deadline
        and abs((finished - started).total_seconds() - elapsed) <= 1
    )
    if not timing:
        return None
    if refs is not None:
        digest_refs(refs)
        if not (
            ticket.inner_entered
            and ticket.response_complete
            and ticket.transport_closed
            and ticket.role_current
            and type(provider_date) in (int,)
            and 0 < provider_date < 2**63
            and math.floor(ticket.reserved_at.timestamp())
            <= provider_date
            <= math.ceil(ticket.wall_finished_at.timestamp())
        ):
            refs, provider_date = None, None
    else:
        provider_date = None
    bits = (
        int(ticket.inner_entered)
        | (int(ticket.response_complete) << 1)
        | (int(ticket.transport_closed) << 2)
        | (int(ticket.role_current) << 3)
    )
    ticket.receipt = _Receipt(
        started, finished, round(elapsed * 1000), provider_date, refs, bits
    )
    return ticket.receipt
