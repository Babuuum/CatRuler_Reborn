"""One strict status/exit-code contract shared by child and supervisor."""

import json
import re
import socket
from dataclasses import dataclass
from datetime import UTC, date, datetime
from uuid import UUID

_MAX_TOKEN_BYTES = 48
_TOKEN = re.compile(rb"[a-z][a-z_/]{0,46}\n")
_RUN_OK = frozenset(
    {
        "confirmed",
        "closed",
        "no_catchup",
        "rejected",
        "prep_failed",
        "stale",
        "blocked",
        "standby",
        "ready",
        "idle",
        "prepared",
        "busy",
        "predecessor_unverified",
    }
)
_RUN_NEG = frozenset(
    {
        "not_admitted",
        "unknown",
        "upload_unknown",
        "save_intent_unresolved",
        "temp_observed/save_unconfirmed",
        "prep_unresolved",
        "free_cap_exhausted",
        "billing_blocked",
        "admin_bootstrap_denied",
        "admin_bootstrap_role_denied",
        "admin_prep_proof_denied",
        "admin_prep_preflight_failed",
        "admin_prep_fence_unconfirmed",
        "admin_prep_post_fence_denied",
        "admin_generation_unresolved",
        "accepted_unverified",
        "confirmed_unverified",
        "no_known_receipt",
    }
)
EXPIRY_OK = frozenset(
    {
        "missed_no_appointment",
        "missed",
        "prep_unknown",
        "upload_unknown",
        "unknown",
        "expiry_untouched",
    }
)
AUTH_FAILURES = frozenset({"not_admitted", "auth_unresolved"}) | frozenset(
    f"auth_{role}_{reason}"
    for role in ("photo", "reader", "community")
    for reason in (
        "denied",
        "transport",
        "format",
        "config",
        "stale",
        "principal",
        "rights",
        "remote",
        "timeout",
    )
)

_TABLE = {
    "recovered-ready-proof": (
        frozenset({"recovered_ready", "recovery_absent"}),
        frozenset({"not_admitted"}),
    ),
    "auth-preflight": (frozenset({"auth_ok"}), AUTH_FAILURES),
    None: (frozenset({"disabled"}), _RUN_NEG),
    "run-once": (_RUN_OK, _RUN_NEG),
    "tick": (_RUN_OK, _RUN_NEG),
    "preflight": (frozenset({"preflight_ok"}), frozenset({"not_admitted"})),
    "prepare-preflight": (
        frozenset({"preflight_ok", "standby"}),
        frozenset({"not_admitted"}),
    ),
    "prepare-ready-proof": (frozenset({"ready_proven"}), frozenset({"not_admitted"})),
    "prepare-claim": (
        frozenset({"prep_claimed", "standby"}),
        frozenset(
            {
                "prep_budget_exhausted",
                "admin_prep_blocked",
                "prep_busy",
                "prep_unresolved",
                "not_admitted",
            }
        ),
    ),
    "prepare-verify": (
        frozenset({"prep_claim_current"}),
        frozenset({"prep_unresolved", "not_admitted"}),
    ),
    "prepare-run": (_RUN_OK, _RUN_NEG),
    "publication-proof": (
        frozenset({"confirmed"}),
        frozenset({"not_admitted", "confirmed_unverified", "accepted_unverified"}),
    ),
    "expiry-reconcile": (
        EXPIRY_OK,
        frozenset(
            {
                "expiry_not_admitted",
                "expiry_deferred",
                "expiry_unresolved",
                "not_admitted",
            }
        ),
    ),
}


def exit_code(mode, value):
    yes, no = _TABLE.get(mode, ((), ()))
    return 0 if value in yes else 1 if value in no else None


def decode_status(mode, output, returncode):
    if len(output) > _MAX_TOKEN_BYTES or not _TOKEN.fullmatch(output):
        return "child_unresolved"
    status = output[:-1].decode("ascii")
    expected = exit_code(mode, status)
    return (
        status
        if expected is not None
        and type(returncode) in (int,)
        and returncode == expected
        else "child_unresolved"
    )


_MAX_PREP_RECEIPT = 384


@dataclass(frozen=True)
class PrepTicket:
    """Opaque only within the local FD exchange; database ownership is authority."""

    plan: str
    day: date
    owner: UUID | None = None
    lease: datetime | None = None

    def encode(self):
        if not re.fullmatch(r"[a-f0-9]{64}", self.plan) or type(self.day) not in (
            date,
        ):
            raise ValueError("invalid prep receipt")
        if (self.owner is None) != (self.lease is None):
            raise ValueError("invalid prep receipt")
        if self.owner is not None and (
            type(self.owner) is not UUID
            or not self.owner.int
            or type(self.lease) is not datetime
            or self.lease.tzinfo is not UTC
        ):
            raise ValueError("invalid prep receipt")
        return json.dumps(
            [
                self.plan,
                self.day.isoformat(),
                str(self.owner) if self.owner else None,
                self.lease.isoformat() if self.lease else None,
            ],
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("ascii")

    @classmethod
    def decode(cls, raw):
        if not 0 < len(raw) <= _MAX_PREP_RECEIPT:
            raise ValueError("invalid prep receipt")
        items = json.loads(raw.decode("ascii"))
        if type(items) not in (list,) or len(items) != 4:
            raise ValueError("invalid prep receipt")
        plan, day, owner, lease = items
        ticket = cls(
            plan,
            date.fromisoformat(day),
            UUID(owner) if owner is not None else None,
            datetime.fromisoformat(lease) if lease is not None else None,
        )
        if ticket.encode() != raw:
            raise ValueError("invalid prep receipt")
        return ticket


def send_prep_ticket(sock, ticket):
    sock.settimeout(0.5)
    raw = ticket.encode()
    if sock.send(raw) != len(raw):
        raise ValueError("incomplete prep receipt")
    sock.shutdown(socket.SHUT_WR)


def read_prep_ticket(sock, *, codec=PrepTicket):
    if (
        sock.family != socket.AF_UNIX
        or sock.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_SEQPACKET
    ):
        raise ValueError("invalid prep receipt descriptor")
    sock.settimeout(0.5)
    raw, _, flags, _ = sock.recvmsg(_MAX_PREP_RECEIPT + 1)
    if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or sock.recv(1):
        raise ValueError("invalid prep receipt framing")
    return codec.decode(raw)
