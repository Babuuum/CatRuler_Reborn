"""Offline publication contracts. No live adapter is imported or loaded."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from hashlib import sha256
from uuid import UUID
from zoneinfo import ZoneInfo

FRAME_LIMIT = 1024 * 1024
# Conservative album route limit: 293617 and 496855 bytes uploaded in the
# production profile; 940573 bytes returned a blank photos_list. Not a VK API limit.
ALBUM_FRAME_LIMIT = 384 * 1024


def digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def valid_post_id(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 < value < 2**63


def utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("aware timestamp required")
    return value.astimezone(UTC)


class Result(StrEnum):
    ACCEPTED = "accepted"
    REJECTED = "rejected"  # Adapter must only use for proven rejection.
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Evidence:
    target: str
    epoch: int
    account: str
    model: str
    expires: datetime
    free: bool
    scoped: bool
    group_id: int


@dataclass(frozen=True)
class Slot:
    target: str
    due: datetime
    prepare_at: datetime
    deadline: datetime
    predecessor: datetime | None = None

    def params(self) -> dict:
        due, prep, deadline = map(utc, (self.due, self.prepare_at, self.deadline))
        prev = utc(self.predecessor) if self.predecessor is not None else None
        if not prep <= due < deadline or (prev is not None and prev >= due):
            raise ValueError("invalid schedule window")
        return dict(
            target=self.target,
            due=due,
            prepare_at=prep,
            deadline=deadline,
            predecessor=prev,
        )


def recurring(
    target: str,
    day: date,
    days: int,
    times: tuple[time, ...],
    zone: ZoneInfo,
    *,
    lead: timedelta,
    window: timedelta,
    predecessor: datetime | None = None,
) -> tuple[Slot, ...]:
    """Materialize an explicitly bounded local-date horizon without changing its identity."""
    if (
        not 1 <= days <= 14
        or not 1 <= len(times) <= 24
        or len(set(times)) != len(times)
    ):
        raise ValueError("invalid recurrence")
    if any(t.tzinfo is not None for t in times):
        raise ValueError("recurrence clocks must be local and naive")
    out = []
    for n in range(days):
        for t in sorted(times):
            local = datetime.combine(day + timedelta(days=n), t)
            a, b = (local.replace(tzinfo=zone, fold=f).astimezone(UTC) for f in (0, 1))
            if a != b or a.astimezone(zone).replace(tzinfo=None) != local:
                raise ValueError("ambiguous or nonexistent local slot")
            slot = Slot(target, a, a - lead, a + window, predecessor)
            slot.params()
            out.append(slot)
            predecessor = a
    return tuple(out)


@dataclass(frozen=True)
class Material:
    frames: tuple[bytes, ...]
    caption: str

    def hashes(self) -> tuple[str, ...]:
        if not isinstance(self.caption, str) or not self.caption.strip():
            raise ValueError("invalid caption")
        if len(self.caption.encode()) > 4096 or len(self.frames) != 4:
            raise ValueError("invalid manifest")
        if any(
            not isinstance(frame, bytes) or not 0 < len(frame) <= FRAME_LIMIT
            for frame in self.frames
        ):
            raise ValueError("invalid frame")
        hashes = tuple(map(digest, self.frames))
        if len(set(hashes)) != 4:
            raise ValueError("duplicate frames")
        return hashes


@dataclass(frozen=True)
class Claim:
    target: str
    due: datetime
    owner: UUID
    epoch: int
    group_id: int
    material: Material | None = None


@dataclass(frozen=True)
class Receipt:
    result: Result
    post_id: int | None = None
    group_id: int | None = None


@dataclass(frozen=True)
class Proof:
    target: str
    due: datetime
    owner: UUID
    post_id: int
    group_id: int
    observed_at: datetime
    visible: bool
    caption_hash: str
    frame_hashes: tuple[str, ...]


_WALL_EVENTS = {
    "intent": ("intent", "reserved"),
    "transport_started": ("attempt", "fenced"),
    "accepted": ("response", "accepted"),
    "rejected": ("response", "rejected"),
    # Sweep can produce unknown without a provider response.
    "unknown": ("response", "unresolved"),
    "proof_mismatch": ("verification", "mismatch"),
    "confirmed": ("verification", "confirmed"),
}


@dataclass(frozen=True)
class WallEvent:
    seq: int
    target: str
    due: datetime
    at: datetime
    phase: str
    outcome: str

    @classmethod
    def from_event(cls, target, seq, due, at, kind):
        return cls(seq, target, due, at, *_WALL_EVENTS[kind])
