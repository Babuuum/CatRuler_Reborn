"""Offline publication values. No upload payloads or credentials cross this boundary."""

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Literal
from uuid import UUID

from app.core.services.posters.poster import valid_vk_image

from .domain import Material, valid_post_id


def positive(value: object) -> bool:
    return type(value) in (int,) and valid_post_id(value)


@dataclass(frozen=True, slots=True)
class Attempt:
    key: UUID
    group: int
    material: Material = field(repr=False)

    def __post_init__(self):
        if not (
            type(self.key) is UUID
            and self.key.int
            and positive(self.group)
            and type(self.material) is Material
            and type(self.material.caption) in (str,)
            and type(self.material.frames) is tuple
            and all(
                type(image) in (bytes,) and valid_vk_image(image)
                for image in self.material.frames
            )
        ):
            raise ValueError("invalid VK attempt")
        self.material.hashes()


@dataclass(frozen=True, slots=True)
class PhotoRef:
    owner: int
    photo: int

    def __post_init__(self):
        if not (
            type(self.owner) in (int,)
            and positive(abs(self.owner))
            and positive(self.photo)
        ):
            raise ValueError("invalid VK photo")


@dataclass(frozen=True, slots=True)
class Saved:
    attempt: Attempt
    ordinal: int
    ref: PhotoRef
    # Capability only. Even asdict() cannot recover a provider access key.
    handle: object | None = field(default=None, repr=False, compare=False)
    requires_access_key: bool | None = None


@dataclass(frozen=True, slots=True)
class KnownPost:
    attempt: Attempt
    post: int
    refs: tuple[PhotoRef, ...]

    def __post_init__(self):
        if not (
            type(self.attempt) is Attempt
            and positive(self.post)
            and type(self.refs) is tuple
            and len(self.refs) == 4
            and all(type(ref) is PhotoRef for ref in self.refs)
            and len(set(self.refs)) == 4
        ):
            raise ValueError("invalid known VK post")


@dataclass(frozen=True, slots=True)
class Observation:
    owner: int
    post: int
    observed: int
    visible: bool
    refs: tuple[PhotoRef, ...]
    caption: str = field(repr=False)
    invocation: object = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class Intent:
    """Frame ordinal plus immutable material binds the exact source bytes."""

    attempt: Attempt
    stage: Literal["temp", "save", "wall"]
    ordinal: int | None = None
    number: int = 1
    refs: tuple[PhotoRef, ...] = ()
    prior: tuple["StageResult", ...] = ()


@dataclass(frozen=True, slots=True)
class Committed:
    """Return the original request only after exclusive commit and transaction exit."""

    request: Intent


class Stage(StrEnum):
    GRANT = "grant"
    TEMP = "temporary_upload"
    SAVE = "save"
    WALL = "wall"


class Wire(StrEnum):
    NOT_STARTED = "not_started"
    STARTED = "started"


class Outcome(StrEnum):
    OK = "ok"
    REJECTED = "qualified_rejected"
    RETRYABLE_TEMP = "retryable_temp"
    UNKNOWN = "unknown"
    NOT_SENT = "not_sent"


class Reason(StrEnum):
    SUCCESS = "success"
    INVALID = "invalid"
    BLOCKED = "blocked"
    SETUP = "setup"
    UNCONFIRMED = "unconfirmed"
    AMBIGUOUS = "ambiguous"
    QUALIFIED = "qualified"
    TRANSIENT_HTTP = "transient_http"
    TEMP_BLANK = "temp_blank"


@dataclass(frozen=True, slots=True)
class StageResult:
    stage: Stage
    wire: Wire
    outcome: Outcome
    reason: Reason


@dataclass(frozen=True, slots=True)
class Result(StageResult):
    prior: tuple[StageResult, ...] = ()
    value: Saved | KnownPost | None = None
