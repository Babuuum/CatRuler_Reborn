"""Private, versioned framing for one administrator-approved preparation.

A ticket conveys acknowledgement; it is never sufficient absent a fresh
authoritative PostgreSQL match. This framing is independent of ordinary
PrepTicket, whose serialization and plan digest remain unchanged.
"""

import json
import re
import socket
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import UUID

_MAX = 1280
_VERSION = "admin_prep_v1"


@dataclass(frozen=True, repr=False)
class AdminPrepTicket:
    approval: UUID
    occurrence: UUID
    owner: UUID
    target: str
    epoch: int
    group: int
    account: str
    model: str
    source: str
    image: str
    plan: str
    settings: str
    utc_day: date
    prepare: datetime
    due: datetime
    deadline: datetime
    expires: datetime
    lease: datetime

    def valid(self):
        return (
            all(
                type(value) is UUID and bool(value.int)
                for value in (self.approval, self.occurrence, self.owner)
            )
            and all(
                type(value) in (int,) and 0 < value < 2**31
                for value in (self.epoch, self.group)
            )
            and all(
                type(value) in (str,) and re.fullmatch(pattern, value)
                for value, pattern in (
                    (self.target, r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}"),
                    (self.account, r"[a-f0-9]{32}"),
                    (self.model, r"cf_flux_klein"),
                    (self.source, r"[a-f0-9]{40}"),
                    (self.image, r"sha256:[a-f0-9]{64}"),
                    (self.plan, r"[a-f0-9]{64}"),
                    (self.settings, r"[a-f0-9]{64}"),
                )
            )
            and type(self.utc_day) is date
            and all(
                type(value) is datetime and value.tzinfo is UTC
                for value in (
                    self.prepare,
                    self.due,
                    self.deadline,
                    self.expires,
                    self.lease,
                )
            )
            and self.prepare == self.due - timedelta(minutes=10)
            and timedelta(0) < self.deadline - self.due <= timedelta(minutes=5)
            and self.prepare < self.lease <= min(self.due, self.expires)
            and self.due < self.expires <= self.deadline
            and self.prepare.date() == self.utc_day
            and self.due.date() == self.utc_day
            and self.expires
            <= datetime.combine(
                self.utc_day + timedelta(days=1), datetime.min.time(), UTC
            )
        )

    def encode(self):
        if not self.valid():
            raise ValueError("invalid admin prep receipt")
        return json.dumps(
            [
                _VERSION,
                str(self.approval),
                str(self.occurrence),
                str(self.owner),
                self.target,
                self.epoch,
                self.group,
                self.account,
                self.model,
                self.source,
                self.image,
                self.plan,
                self.settings,
                self.utc_day.isoformat(),
                self.prepare.isoformat(),
                self.due.isoformat(),
                self.deadline.isoformat(),
                self.expires.isoformat(),
                self.lease.isoformat(),
            ],
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("ascii")

    @classmethod
    def decode(cls, raw):
        if type(raw) not in (bytes,) or not 0 < len(raw) <= _MAX:
            raise ValueError("invalid admin prep receipt")
        try:
            values = json.loads(raw.decode("ascii"))
            if (
                type(values) not in (list,)
                or len(values) != 19
                or values[0] != _VERSION
            ):
                raise ValueError
            values = values[1:]
            for index in (0, 1, 2):
                values[index] = UUID(values[index])
            values[12] = date.fromisoformat(values[12])
            for index in range(13, 18):
                values[index] = datetime.fromisoformat(values[index])
            ticket = cls(*values)
            if ticket.encode() != raw:
                raise ValueError
        except (ValueError, TypeError, AttributeError, OverflowError, RecursionError):
            raise ValueError("invalid admin prep receipt") from None
        return ticket

    def matches_spec(self, spec):
        return self.valid() and (
            self.occurrence,
            self.target,
            self.epoch,
            self.group,
            self.account,
            self.source,
            self.image,
            self.plan,
            self.prepare,
            self.due,
            self.deadline,
        ) == (
            spec.occurrence,
            spec.target,
            spec.epoch,
            spec.group,
            spec.generation_account,
            spec.source,
            spec.image,
            spec.plan_hash(),
            spec.prepare_at,
            spec.due,
            spec.deadline,
        )


def _packet(sock):
    if (
        sock.family != socket.AF_UNIX
        or sock.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_SEQPACKET
    ):
        raise ValueError("invalid admin prep descriptor")
    sock.settimeout(0.5)


def send_admin_prep_ticket(sock, ticket):
    _packet(sock)
    if type(ticket) is not AdminPrepTicket:
        raise ValueError("invalid admin prep receipt")
    raw = ticket.encode()
    if sock.send(raw) != len(raw):
        raise ValueError("invalid admin prep framing")
    sock.shutdown(socket.SHUT_WR)


def read_admin_prep_ticket(sock):
    _packet(sock)
    raw, _, flags, _ = sock.recvmsg(_MAX + 1)
    if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or sock.recv(1):
        raise ValueError("invalid admin prep framing")
    return AdminPrepTicket.decode(raw)
