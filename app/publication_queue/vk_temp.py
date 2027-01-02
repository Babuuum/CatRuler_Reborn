"""Private per-reservation temporary-upload proof and strict response contract.

No capability or provider value is serialized. Optional diagnostic marks alone
never authorize a fresh grant. This is a trusted in-process boundary, not crypto.
"""

import asyncio
import json
import re
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

from . import vk_diagnostics as diag
from .domain import ALBUM_FRAME_LIMIT, FRAME_LIMIT

_MAX_TEXT = 1024 * 1024
_POSITIVE_STRING = re.compile(r"[1-9][0-9]{0,18}", re.ASCII)
_REQUIRED = frozenset(("photo", "server", "hash"))
_ERRORS = frozenset(
    ("error", "error_code", "error_msg", "error_description", "response", "post_id")
)
_scope = ContextVar("vk_temp_private_scope", default=None)


class AliasError(RuntimeError):
    """A factory returned a transport owned by another lane."""


class _DuplicateError(ValueError):
    pass


class _ConstantError(ValueError):
    pass


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise _DuplicateError
    return result


def _constant(_value):
    raise _ConstantError


def _json(raw):
    return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)


def _positive(value):
    return type(value) in (int,) and 0 < value < 2**63


def _kind(value):
    return {dict: 1, list: 2, str: 3, int: 4, float: 4, bool: 5, type(None): 6}.get(
        type(value), 0
    )


def _text(value, *, photo):
    if type(value) not in (str,):
        return (
            {dict: 11, list: 12, int: 13, float: 13, bool: 14, type(None): 15}
            if photo
            else {dict: 6, list: 7, int: 8, float: 8, bool: 9, type(None): 10}
        ).get(type(value), 0)
    try:
        if len(value.encode("utf-8")) > _MAX_TEXT:
            return 10 if photo else 5
    except UnicodeEncodeError:
        return 9 if photo else 4
    stripped = value.strip()
    if not stripped:
        return 2
    if stripped == "null":
        return 4 if photo else 3
    if photo and stripped[0] in ("[", "{", '"'):
        try:
            nested = _json(stripped)
        except (ValueError, UnicodeError, RecursionError):
            return 5
        if type(nested) in (list,):
            if not nested:
                return 3
            if all(item is None for item in nested):
                return 7
        elif type(nested) in (dict,) and not nested:
            return 6
        elif type(nested) in (str,):
            z = nested.strip()
            if (
                not z
                or z == "null"
                or re.fullmatch(r"\[\s*\]", z)
                or re.fullmatch(r"\{\s*\}", z)
            ):
                return 8
    return 1


def _server(value):
    if type(value) in (int,):
        return 1 if _positive(value) else 3
    if type(value) in (str,):
        return 2 if _POSITIVE_STRING.fullmatch(value) and _positive(int(value)) else 4
    return {float: 5, bool: 6, type(None): 7, dict: 8, list: 9}.get(type(value), 0)


def parse_temp(raw, *, album=False):
    """Return closed structural fields, then a whitelist only on valid success."""
    if type(raw) not in (bytes,) or len(raw) > _MAX_TEXT:
        return (8, 0, 0, 0, 0), None, None
    try:
        value = _json(raw.decode("utf-8"))
    except _DuplicateError:
        return (7, 0, 0, 0, 0), None, None
    except _ConstantError:
        return (9, 0, 0, 0, 0), None, None
    except (ValueError, UnicodeError, RecursionError):
        return (8, 0, 0, 0, 0), None, None
    root = _kind(value)
    if type(value) not in (dict,):
        return (root, 0, 0, 0, 0), None, value
    media_key = "photos_list" if album else "photo"
    required = frozenset((media_key, "server", "hash"))
    present = sum(
        bit for key, bit in ((media_key, 1), ("server", 2), ("hash", 4)) if key in value
    )
    extra = len(value.keys() - required)
    bucket = 0 if not extra else 1 if extra == 1 else 2 if extra <= 4 else 3
    mask = present | (bucket << 3) | (32 if value.keys() & _ERRORS else 0)
    photo = _text(value[media_key], photo=True) if media_key in value else 0
    if album and photo == 1:
        try:
            entries = _json(value[media_key])
            if not (
                type(entries) in (list,)
                and len(entries) == 1
                and type(entries[0]) in (dict, str)
                and entries[0]
            ):
                photo = 5
        except (ValueError, UnicodeError, RecursionError):
            photo = 5
    server = _server(value["server"]) if "server" in value else 0
    hash_class = _text(value["hash"], photo=False) if "hash" in value else 0
    fields = (root, mask, photo, server, hash_class)
    valid = (
        present == 7
        and not mask & 32
        and photo == 1
        and server in (1, 2)
        and hash_class == 1
        and (not album or "photo" not in value)
    )
    normalized = (
        {"photo": value[media_key], "server": value["server"], "hash": value["hash"]}
        if valid
        else None
    )
    if normalized is not None:
        normalized["server"] = int(normalized["server"])
    return fields, normalized, value


def image_format(image):
    if type(image) not in (bytes,) or not 8 < len(image) <= FRAME_LIMIT:
        return 0
    if image.startswith(b"\x89PNG\r\n\x1a\n"):
        return 2
    return 1 if image.startswith(b"\xff\xd8\xff") else 0


async def bounded_close(close, until=None):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 3
    if until is not None:
        deadline = min(deadline, until)
    async with asyncio.timeout_at(deadline):
        await close()


def strict_files(image, *, album=False):
    kind = image_format(image)
    if not kind or (album and len(image) > ALBUM_FRAME_LIMIT):
        raise ValueError("invalid strict VK frame")
    if album:
        return {
            "file1": (
                ("image.png", image, "image/png")
                if kind == 2
                else ("image.jpg", image, "image/jpeg")
            )
        }
    if kind == 2:
        return {"photo": ("image.png", image, "image/png")}
    return {
        "photo": (
            "image.jpg",
            image,
            "application/octet-stream",
            {"Content-Transfer-Encoding": "binary"},
        )
    }


async def multipart_format(request, image, *, album=False):
    """Inspect precisely the prepared HTTPX body, never its logging representation."""
    kind = image_format(image)
    if (
        not kind
        or (album and len(image) > ALBUM_FRAME_LIMIT)
        or request.method != "POST"
        or "transfer-encoding" in request.headers
    ):
        return 0
    match = re.fullmatch(
        r"multipart/form-data; boundary=([a-f0-9]{32})",
        request.headers.get("content-type", ""),
    )
    length = request.headers.get("content-length", "")
    if not match or not re.fullmatch("[0-9]{1,9}", length):
        return 0
    boundary = match[1].encode("ascii")
    png = kind == 2
    head = (
        b'Content-Disposition: form-data; name="photo"; filename="image.png"\r\nContent-Type: image/png'
        if png
        else b'Content-Disposition: form-data; name="photo"; filename="image.jpg"\r\nContent-Transfer-Encoding: binary\r\nContent-Type: application/octet-stream'
    )
    if album:
        head = (
            b'Content-Disposition: form-data; name="file1"; filename="image.png"\r\nContent-Type: image/png'
            if png
            else b'Content-Disposition: form-data; name="file1"; filename="image.jpg"\r\nContent-Type: image/jpeg'
        )
    expected = (
        b"--"
        + boundary
        + b"\r\n"
        + head
        + b"\r\n\r\n"
        + image
        + b"\r\n--"
        + boundary
        + b"--\r\n"
    )
    if int(length) != len(expected) or await request.aread() != expected:
        return 0
    return 2 if png else 1


@dataclass(slots=True, eq=False)
class _Ticket:
    lease: object = field(repr=False)
    intent: object = field(repr=False)
    bound: object = field(default=None, repr=False)
    active: bool = False
    activated: bool = False
    phase: str = ""
    gate: object = field(default=None, repr=False)
    request: object = field(default=None, repr=False)
    grant_inner: bool = False
    grant_url: object = field(default=None, repr=False)
    grant_fresh: bool = False
    grant_clear: bool = False
    close_until: float | None = None
    format: int = 0
    bits: int = 0
    restrictions: int = 0
    header_ok: bool = False
    response: object = field(default=None, repr=False)
    status: int = 0
    blank: bool = False
    blank_decision: int = 0
    consumed: bool = False

    def blank_successor(self):
        prior = self.intent.prior
        return bool(prior and getattr(prior[-1].reason, "value", None) == "temp_blank")

    def begin(self, gate, request, phase):
        if not (
            phase == "grant"
            and self.phase == ""
            or phase == "upload"
            and self.phase == "grant_ready"
        ):
            raise ValueError("temporary operation sequence mismatch")
        self.gate, self.request, self.phase = gate, request, phase

    def shape(self, fields, decision):
        diag.temp_v5(self.format, self.bits, *fields, self.restrictions, decision)


class TempAuthority:
    def __init__(self):
        self._ticket = None

    def issue(self, lease, request):
        if (
            request.stage != "temp"
            or request.attempt is not lease.attempt
            or not 1 <= request.ordinal <= 4
            or not 1 <= request.number <= 3
        ):
            return False
        previous = self._ticket
        if previous is not None and (
            previous.active
            or previous.intent is request
            or previous.blank
            and not previous.consumed
        ):
            return False
        self._ticket = _Ticket(lease, request)
        return True

    @contextmanager
    def activate(self, lease, request, bound):
        ticket = self._ticket
        if (
            ticket is None
            or ticket.lease is not lease
            or ticket.intent is not request
            or ticket.active
            or ticket.activated
        ):
            yield None
            return
        ticket.bound, ticket.active, ticket.activated = bound, True, True
        ticket.close_until = bound._close_until
        token = _scope.set(ticket)
        try:
            yield ticket
        finally:
            ticket.active = False
            ticket.request = ticket.gate = ticket.grant_url = ticket.response = (
                ticket.bound
            ) = None
            _scope.reset(token)

    def take_blank(self, lease, intent, *, decision=4):
        ticket = self._ticket
        if (
            ticket is None
            or ticket.lease is not lease
            or ticket.intent is not intent
            or ticket.active
            or not ticket.blank
            or ticket.blank_decision != decision
            or ticket.consumed
        ):
            return False
        ticket.consumed = True
        return True


def current(bound=None):
    ticket = _scope.get()
    return (
        ticket
        if ticket is not None
        and ticket.active
        and (bound is None or ticket.bound is bound)
        else None
    )


def enter_inner(gate, request, inner):
    ticket = current()
    if ticket is None:
        return
    if (
        ticket.gate is not gate
        or ticket.request is not request
        or ticket.phase not in ("grant", "upload")
    ):
        raise ValueError("temporary gate scope mismatch")
    ticket.bound._temp_leaf(gate, inner, dedicated=ticket.phase == "upload")
    if ticket.blank_successor() and not ticket.bound.blank_retry_ready(ticket.lease):
        raise ValueError("temporary retry budget exhausted")
    if ticket.phase == "grant":
        ticket.grant_inner = True
    elif ticket.phase == "upload":
        ticket.bits |= 1


def _restricted_headers(response):
    return (
        int(
            "www-authenticate" in response.headers
            or "proxy-authenticate" in response.headers
        )
        | (2 if "retry-after" in response.headers else 0)
        | (4 if "location" in response.headers or "refresh" in response.headers else 0)
    )


def grant_headers_clear(response):
    return (
        not _restricted_headers(response)
        and diag._allow(response.headers.raw)
        in (diag.AllowClass.ABSENT, diag.AllowClass.POST_LISTED)
        and diag._media(response.headers.raw) is diag.MediaClass.JSON
    )


def observe_headers(ticket, response):
    ticket.status = response.status_code
    ticket.restrictions = _restricted_headers(response)
    ticket.header_ok = grant_headers_clear(response)


class BlankRetry:
    """A local signal; VKQueue must independently consume the actual ticket."""


def parse_upload(response, *, album=False):
    fields, normalized, original = parse_temp(response.content, album=album)
    ticket = current()
    if ticket is not None and album != (
        getattr(ticket.bound, "album_id", None) is not None
    ):
        raise ValueError("temporary upload route mismatch")
    if fields[0] in (7, 8, 9):
        decision = 2
    elif normalized is not None:
        decision = 1
    elif (
        ticket is not None
        and (
            not album
            and fields == (1, 7, 2, 1, 1)
            or album
            and fields == (1, 23, 2, 1, 1)
            and ticket.bound.album_blank_identity(original)
        )
        and ticket.response is response
        and ticket.phase == "upload_complete"
        and ticket.bits == 31
        and ticket.format in (1, 2)
        and ticket.status == 200
        and ticket.header_ok
        and ticket.grant_inner
        and ticket.grant_fresh
        and ticket.grant_clear
        and (ticket.intent.number == 3 or ticket.bound.blank_retry_ready(ticket.lease))
        and not ticket.blank
    ):
        ticket.blank = True
        decision = 5 if album else 4
        ticket.blank_decision = decision
    else:
        decision = 2
    if ticket is not None:
        ticket.shape(fields, decision)
    else:
        diag.temp_v5(0, 0, *fields, 0, decision)
    return fields, normalized, original, decision
