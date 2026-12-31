"""Versioned private receipt for a single marked stock claim."""

import json
from dataclasses import dataclass
from datetime import date, datetime
from uuid import UUID

from .child_protocol import read_prep_ticket
from .stock_timing import cutoff

MARKER = "stock-image-attempt-v1"


@dataclass(frozen=True)
class StockTicket:
    plan: str
    occurrence: UUID
    day: date
    owner: UUID
    lease: datetime

    def matches(self, spec):
        return (
            spec.marked_stock()
            and self.plan == spec.plan_hash()
            and self.occurrence == spec.occurrence
            and bool(self.owner.int)
            and self.day == spec.prepare_at.date()
            and self.lease == cutoff(spec, "lease")
        )

    def encode(self):
        return json.dumps(
            [
                MARKER,
                self.plan,
                str(self.occurrence),
                self.day.isoformat(),
                str(self.owner),
                self.lease.isoformat(),
            ],
            separators=(",", ":"),
        ).encode("ascii")

    @classmethod
    def decode(cls, raw):
        marker, plan, occurrence, day, owner, lease = json.loads(raw.decode("ascii"))
        ticket = cls(
            plan,
            UUID(occurrence),
            date.fromisoformat(day),
            UUID(owner),
            datetime.fromisoformat(lease),
        )
        if marker != MARKER or ticket.encode() != raw:
            raise ValueError("invalid stock ticket")
        return ticket


def read_stock_ticket(sock):
    return read_prep_ticket(sock, codec=StockTicket)
