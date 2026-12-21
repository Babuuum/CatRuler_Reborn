"""Experimental VK-shaped bridge. Constructor accepts only an explicit fixture capability."""

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from .domain import Claim, Material, Receipt, digest, valid_post_id


@dataclass(frozen=True)
class PhotoRef:
    """Signed VK owner ID and positive photo ID."""

    owner: int
    photo: int

    def wire(self) -> str:
        if (
            not isinstance(self.owner, int)
            or isinstance(self.owner, bool)
            or not valid_post_id(abs(self.owner))
            or not valid_post_id(self.photo)
        ):
            raise ValueError("invalid photo reference")
        return f"{self.owner}_{self.photo}"


@dataclass(frozen=True)
class Temporary:
    ordinal: int
    group: int
    opaque: str = field(repr=False)


def valid_receipt_id(value: object) -> bool:
    # Only canonical SHA-256 hex identifiers cross the fixture storage boundary.
    if type(value) is not str:  # noqa: E721 - reject subclasses
        return False
    return re.fullmatch(r"[0-9a-f]{64}", value) is not None


@dataclass(frozen=True)
class Uploaded:
    ordinal: int
    group: int
    source_hash: str
    opaque: str = field(repr=False)


@dataclass(frozen=True)
class Saved:
    ordinal: int
    source_hash: str
    ref: PhotoRef


@dataclass(frozen=True)
class WallRead:
    group: int
    post: int
    observed: datetime
    visible: bool
    refs: tuple[PhotoRef, ...]
    caption: str


class FixtureWrites(Protocol):
    async def text(self, claim: Claim, recipe: "Recipe") -> str: ...
    async def frame(self, claim: Claim, ordinal: int, recipe: "Recipe") -> bytes: ...
    async def temporary(self, claim: Claim, ordinal: int) -> Temporary: ...
    async def upload(
        self, claim: Claim, ordinal: int, temp: Temporary, frame: bytes
    ) -> Uploaded: ...
    async def save(self, claim: Claim, ordinal: int, uploaded: Uploaded) -> Saved: ...
    async def wall(
        self, claim: Claim, refs: tuple[PhotoRef, ...], caption: str
    ) -> Receipt: ...


class FixtureReader(Protocol):
    async def read(self, group: int, post: int) -> WallRead: ...


@dataclass(frozen=True)
class OfflineFixture:
    """Synthetic injection marker, deliberately not a mechanism to configure real HTTP."""

    writer: FixtureWrites
    reader: FixtureReader

    def __post_init__(self):
        if self.writer is self.reader:
            raise ValueError("fixture requires independent reader and writer")


def bind_saved(
    material: Material, group: int, saved: tuple[Saved, ...]
) -> tuple[PhotoRef, ...]:
    hashes = material.hashes()
    if len(saved) != 4:
        raise ValueError("incomplete saved manifest")
    refs = []
    for i, record in enumerate(saved):
        if (
            not isinstance(record.ordinal, int)
            or isinstance(record.ordinal, bool)
            or record.ordinal != i + 1
            or record.source_hash != hashes[i]
        ):
            raise ValueError("foreign saved artifact")
        if record.ref.owner != -group:
            raise ValueError("wrong photo scope")
        record.ref.wire()
        refs.append(record.ref)
    if len(set(refs)) != 4:
        raise ValueError("duplicate saved attachment")
    return tuple(refs)


def digest_caption(caption: str) -> str:
    return digest(caption.encode())


@dataclass(frozen=True)
class Recipe:
    """One immutable synthetic prompt passed identically to caption and all four frames."""

    prompt: str

    def __post_init__(self):
        if (
            not isinstance(self.prompt, str)
            or not self.prompt.strip()
            or len(self.prompt.encode()) > 4096
        ):
            raise ValueError("invalid fixture prompt")


class TemporaryRefusedError(Exception):
    """Fixture guarantees the temporary endpoint rejected bytes before ingestion."""
