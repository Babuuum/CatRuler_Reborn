"""Bounded, DB-only retention worker; default disabled, no provider clients."""

import argparse
import asyncio
import grp
import json
import os
import pwd
import re
import stat
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from uuid import UUID

from app.publication_queue.retention_catalog import (
    STOCK_RETENTION_CATALOG_SQL,
    RECOVERY_CATALOG_SQL,
    recovery_catalog_admitted,
)

ROLE = "catruler_photo_retention_runner"
TARGET = "catruler-pilot-live"
CATALOG_SHA_V1 = "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
ADMIN_CATALOG_SHA_V1 = (
    "756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49"
)
ADMIN_FENCE_BODY_SHA_V1 = (
    "9774322b1023d2f98eb271e771ef81d6320a697b6c2d218e0fa1ee8014fbcd2c"
)
CATALOG_FUNCTION_BODY_SHA_V1 = (
    "5837ce2f4012c478eff7fca666a58719c1805150a12a2e440fa1c1a53daac5a3"
)
CATALOG_FUNCTION_SQL_V1 = """SELECT count(*)=1 AND bool_and(
 f.proowner=c.relowner AND f.proowner=n.nspowner
 AND f.prokind='f' AND f.pronargs=0 AND f.prorettype='pg_catalog.text'::pg_catalog.regtype
 AND NOT f.prosecdef AND f.provolatile='s' AND f.proparallel='u'
 AND NOT f.proisstrict AND NOT f.proleakproof AND l.lanname='sql'
 AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
 AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(f.prosrc,'UTF8')),'hex')=$1::text
 AND (SELECT count(*)=2 AND count(*) FILTER(WHERE a.grantee=f.proowner)=1
             AND count(*) FILTER(WHERE a.grantee=pg_catalog.to_regrole($2::text))=1
             AND bool_and(a.privilege_type='EXECUTE' AND a.grantor=f.proowner
                      AND (a.grantee=f.proowner OR NOT a.is_grantable))
      FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) a) IS TRUE
) IS TRUE
FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace n ON n.oid=f.pronamespace
JOIN pg_catalog.pg_language l ON l.oid=f.prolang
JOIN pg_catalog.pg_class c ON c.oid=pg_catalog.to_regclass('publication_f6.appointment')
WHERE n.nspname='publication_f6' AND f.proname='photo_retention_catalog_sha_v1'
"""
ADMIN_METADATA_SQL_V1 = """SELECT CASE
 WHEN pg_catalog.to_regnamespace('catruler_admin_prep') IS NULL THEN 'bare'
 WHEN (SELECT count(*)=1
       FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
       WHERE fn.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1')
   AND (SELECT count(*)=4 AND bool_and(
        t.relkind='r' AND t.relpersistence='p' AND t.relowner=n.nspowner AND t.relowner=c.relowner
        AND NOT t.relrowsecurity AND NOT t.relforcerowsecurity AND NOT t.relispartition AND t.reloptions IS NULL
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhrelid=t.oid OR i.inhparent=t.oid)
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attacl IS NOT NULL)
        AND (SELECT count(*)=7 AND count(DISTINCT x.privilege_type)=7 AND bool_and(
             x.grantee=t.relowner AND x.grantor=t.relowner AND NOT x.is_grantable
             AND x.privilege_type IN ('SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER'))
             FROM pg_catalog.aclexplode(coalesce(t.relacl,pg_catalog.acldefault('r',t.relowner))) x) IS TRUE
        AND (SELECT count(*)=1 AND bool_and(f.proowner=t.relowner AND f.proowner=fn.nspowner
             AND fn.nspname='catruler_admin_prep' AND f.proname='append_only_v1'
             AND (SELECT count(*)=1 AND bool_and(x.grantee=f.proowner AND x.grantor=f.proowner
                      AND x.privilege_type='EXECUTE' AND NOT x.is_grantable)
                  FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) x) IS TRUE)
             FROM pg_catalog.pg_trigger a JOIN pg_catalog.pg_proc f ON f.oid=a.tgfoid
             JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
             WHERE a.tgrelid=t.oid AND NOT a.tgisinternal) IS TRUE)
        FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pg_class c ON c.oid=pg_catalog.to_regclass('publication_f6.appointment')
        WHERE n.nspname='catruler_admin_prep' AND t.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')) IS TRUE
   AND (WITH rel AS (
 SELECT c.oid,c.relname
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='catruler_admin_prep' AND c.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')
), rows AS (
 SELECT r.relname,'column' kind,a.attname key,pg_catalog.jsonb_build_array(a.attnum,a.atttypid::pg_catalog.regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_catalog.pg_get_expr(d.adbin,d.adrelid)) item
 FROM rel r JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,pg_catalog.jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_catalog.pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_catalog.pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'index',i.relname,pg_catalog.jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_catalog.pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_catalog.pg_index x ON x.indrelid=r.oid JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'trigger',t.tgname,pg_catalog.jsonb_build_array(t.tgenabled,t.tgtype,pg_catalog.pg_get_triggerdef(t.oid,false),f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,l.lanname,pg_catalog.pg_get_function_result(f.oid)) FROM rel r JOIN pg_catalog.pg_trigger t ON t.tgrelid=r.oid JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid JOIN pg_catalog.pg_language l ON l.oid=f.prolang WHERE NOT t.tgisinternal
) SELECT pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows)='a3d6164a7ec04d0ccadd0692912671fb85db48966bed9e735709af7d841f58ab'
   AND (SELECT count(*)=1 AND bool_and(
        f.proowner=c.relowner AND f.proowner=n.nspowner
        AND f.prokind='f' AND f.pronargs=0 AND f.prorettype='pg_catalog.trigger'::pg_catalog.regtype
        AND f.prosecdef AND f.provolatile='v' AND f.proparallel='u' AND NOT f.proisstrict AND NOT f.proleakproof
        AND l.lanname='plpgsql' AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
        AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(f.prosrc,'UTF8')),'hex')=$1::text
        AND t.tgtype=19 AND t.tgenabled='O' AND NOT t.tgisinternal AND t.tgconstraint=0
        AND NOT t.tgdeferrable AND NOT t.tginitdeferred AND t.tgnargs=0
        AND t.tgargs=''::bytea AND t.tgattr=''::pg_catalog.int2vector AND t.tgqual IS NULL
        AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL
        AND (SELECT count(*)=1 AND bool_and(a.grantee=f.proowner AND a.grantor=f.proowner
                     AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
             FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) a) IS TRUE)
       FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
       JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid
       JOIN pg_catalog.pg_namespace n ON n.oid=f.pronamespace
       JOIN pg_catalog.pg_language l ON l.oid=f.prolang
       WHERE c.oid=pg_catalog.to_regclass('publication_f6.appointment')
         AND t.tgname='admin_prep_appointment_fence_v1'
         AND n.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1') IS TRUE
 THEN 'admin'
 ELSE 'hold' END
"""
MAX_EXAMINED = 24
MAX_PURGED = 6
MAX_SLOT_BYTES = 8 * 1024 * 1024
MAX_RUN_BYTES = 48 * 1024 * 1024
MAX_CALL_SECONDS = 5
MAX_RUN_SECONDS = 60
MAX_SKEW = 5
CREDENTIAL = "photo-retention-db"
OS_IDENTITY = "catruler-photo-retention"
CREDENTIAL_DIRECTORY = "/run/credentials/catruler-photo-retention.service"
OUTCOMES = frozenset({"purged", "already_purged", "held", "busy", "ineligible"})


class HoldError(Exception):
    """Fixed safe diagnostic; never serialize exception details."""


@dataclass(frozen=True)
class Candidate:
    due: datetime
    occurrence: UUID | None


@dataclass
class Result:
    status: str = "not_admitted"
    examined: int = 0
    successful: int = 0
    logical_bytes: int = 0
    advanced: int = 0
    cycle_complete: bool = False
    receipt: str = "not_checked"
    backlog_present: bool | None = None
    more_pages: bool | None = None

    def __post_init__(self):
        self.outcomes = Counter()

    def summary(self):
        return {
            "status": self.status,
            "examined": self.examined,
            "successful": self.successful,
            "logical_bytes": self.logical_bytes,
            "advanced": self.advanced,
            "cycle_complete": self.cycle_complete,
            "outcomes": dict(sorted(self.outcomes.items())),
            "receipt": self.receipt,
            "backlog_present": self.backlog_present,
            "more_pages": self.more_pages,
        }


def _timestamp(value):
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise HoldError("invalid_timestamp")
    return value


def _page(rows, limit, cursor):
    if not 1 <= limit <= MAX_EXAMINED or not 0 <= len(rows) <= limit:
        raise HoldError("invalid_page")
    if cursor is not None:
        _timestamp(cursor)
    candidates = []
    prev = cursor
    for row in rows:
        if row["cursor_due"] != cursor:
            raise HoldError("invalid_page")
        due, occurrence = _timestamp(row["due"]), row["occurrence"]
        if prev is not None and due <= prev:
            raise HoldError("invalid_page")
        if occurrence is not None and (
            not isinstance(occurrence, UUID) or occurrence.int == 0
        ):
            raise HoldError("invalid_page")
        candidates.append(Candidate(due, occurrence))
        prev = due
    return candidates


class HostClock:
    def __init__(self, wall=None, ticks=None):
        self.wall = wall or (lambda: datetime.now(UTC))
        self.ticks = ticks or monotonic
        self.start_wall = self.last_wall = _timestamp(self.wall())
        self.start_mono = self.last_mono = self.ticks()

    def now(self):
        wall, tick = _timestamp(self.wall()), self.ticks()
        elapsed = tick - self.start_mono
        if (
            wall < self.last_wall
            or tick < self.last_mono
            or abs((wall - self.start_wall).total_seconds() - elapsed) > MAX_SKEW
        ):
            raise HoldError("host_clock_changed")
        self.last_wall, self.last_mono = wall, tick
        return wall

    def remaining(self):
        return MAX_RUN_SECONDS - (self.ticks() - self.start_mono)


async def _call(clock, call, *args, cleanup=False):
    budget = min(MAX_CALL_SECONDS, clock.remaining() - (0 if cleanup else 5))
    if budget <= 0:
        raise HoldError("time_budget")
    return await asyncio.wait_for(call(*args), timeout=budget)


async def _clock_authority(session, clock):
    clock.now()
    db = _timestamp(await _call(clock, session.clock))
    host = clock.now()
    if abs((db - host).total_seconds()) > MAX_SKEW:
        raise HoldError("db_clock_skew")
    return host


async def _close(session, clock):
    try:
        await _call(clock, session.close, cleanup=True)
        return True
    except (Exception, asyncio.CancelledError):
        try:
            session.terminate()
        except Exception:
            pass
        return False


async def run(connect, *, synchronized, clock=None):
    """Connect factory is dedicated and unpooled; fake sessions supported in QA."""
    result = Result()
    clock = clock or HostClock()
    session = None
    locked = uncertain = False
    candidate = None
    unresolved_seen = scan_from_beginning = False
    try:
        if not await _call(clock, synchronized):
            raise HoldError("clock_unsynchronized")
        clock.now()
        session = await _call(clock, connect)
        locked_value = await _call(clock, session.lock)
        if locked_value is False:
            result.status = "lock_not_acquired"
            return result
        if locked_value is not True:
            raise HoldError("invalid_lock_ack")
        locked = True
        await _clock_authority(session, clock)
        limit = MAX_EXAMINED
        cursor = await _call(clock, session.cursor)
        scan_from_beginning = cursor is None
        candidates = _page(await _call(clock, session.page, limit), limit, cursor)
        result.more_pages = bool(candidates)
        while True:
            if not candidates:
                if clock.remaining() < 10:
                    result.status = "time_budget"
                    break
                await _clock_authority(session, clock)
                uncertain = True
                if await _call(clock, session.reset, cursor) is not True:
                    raise HoldError("cursor_unknown")
                uncertain = False
                result.cycle_complete = True
                result.status = "cycle_complete"
                break
            for index, candidate in enumerate(candidates):
                if (
                    result.examined >= MAX_EXAMINED
                    or result.successful >= MAX_PURGED
                    or result.logical_bytes >= MAX_RUN_BYTES
                ):
                    result.status = "cap_reached"
                    return result
                if clock.remaining() < 10:
                    result.status = "time_budget"
                    return result
                result.examined += 1
                host = await _clock_authority(session, clock)
                if candidate.occurrence is not None:
                    # Exactly one SQL statement/transaction. An exception or
                    # malformed acknowledgement cannot prove no effect.
                    uncertain = True
                    row = await _call(clock, session.expire, candidate, host)
                    outcome, logical_bytes = row["outcome"], row["logical_bytes"]
                    if (
                        outcome not in OUTCOMES
                        or not isinstance(logical_bytes, int)
                        or isinstance(logical_bytes, bool)
                        or not 0 <= logical_bytes <= MAX_SLOT_BYTES
                        or (outcome == "purged" and logical_bytes == 0)
                        or (outcome != "purged" and logical_bytes != 0)
                    ):
                        raise HoldError("invalid_expire_ack")
                    uncertain = False
                    result.outcomes[outcome] += 1
                    unresolved_seen |= outcome in ("held", "busy", "ineligible")
                    if outcome in ("purged", "already_purged"):
                        result.successful += 1
                    result.logical_bytes += logical_bytes
                else:
                    result.outcomes["legacy_skipped"] += 1
                    unresolved_seen = True
                await _clock_authority(session, clock)
                uncertain = True
                if (
                    await _call(clock, session.advance, cursor, candidate.due)
                    is not True
                ):
                    raise HoldError("cursor_unknown")
                uncertain = False
                cursor = candidate.due
                result.advanced += 1
                result.more_pages = True if index + 1 < len(candidates) else None
            candidate = None
            remaining = MAX_EXAMINED - result.examined
            if (
                remaining == 0
                or result.successful >= MAX_PURGED
                or result.logical_bytes >= MAX_RUN_BYTES
            ):
                result.status = "cap_reached"
                break
            if clock.remaining() < 10:
                result.status = "time_budget"
                break
            await _clock_authority(session, clock)
            if await _call(clock, session.cursor) != cursor:
                raise HoldError("cursor_changed")
            candidates = _page(
                await _call(clock, session.page, remaining), remaining, cursor
            )
            result.more_pages = bool(candidates)
    except HoldError as exc:
        result.status = "mutation_unknown" if uncertain else exc.args[0]
        if uncertain:
            result.more_pages = None
    except Exception:
        result.status = "mutation_unknown" if uncertain else "session_failed"
        if uncertain:
            result.more_pages = None
    finally:
        closed = False
        if session is not None:
            if locked and not uncertain:
                try:
                    if await _call(clock, session.unlock, cleanup=True) is not True:
                        result.status = "unlock_unknown"
                except (Exception, asyncio.CancelledError):
                    result.status = "unlock_unknown"
            closed = await _close(session, clock)
        if (
            uncertain
            and closed
            and candidate is not None
            and candidate.occurrence is not None
        ):
            # Never re-enter the expired transaction or advance after unknown.
            observer = None
            try:
                observer = await _call(clock, connect, cleanup=True)
                receipt = await _call(clock, observer.receipt, candidate, cleanup=True)
                result.receipt = "purged" if receipt == "purged" else "unknown"
            except Exception:
                result.receipt = "unknown"
            finally:
                if observer is not None:
                    await _close(observer, clock)
        elif uncertain:
            result.receipt = "unknown"
        if session is not None and not closed and not uncertain:
            result.status = "session_close_unknown"
        if unresolved_seen or result.more_pages is True:
            result.backlog_present = True
        elif result.cycle_complete and scan_from_beginning:
            result.backlog_present = False
    return result


class Session:
    """Only fixed parameterized ABI calls, no base table/application/provider access."""

    def __init__(self, conn):
        self.conn = conn

    async def lock(self):
        return await self.conn.fetchval(
            "SELECT publication_f6.photo_retention_run_lock_v1($1::text)", TARGET
        )

    async def unlock(self):
        return await self.conn.fetchval(
            "SELECT publication_f6.photo_retention_run_unlock_v1($1::text)", TARGET
        )

    async def clock(self):
        return await self.conn.fetchval(
            "SELECT publication_f6.photo_retention_clock_v1($1::text)", TARGET
        )

    async def cursor(self):
        return await self.conn.fetchval(
            "SELECT publication_f6.photo_retention_cursor_v1($1::text)", TARGET
        )

    async def page(self, limit):
        return await self.conn.fetch(
            "SELECT * FROM publication_f6.photo_retention_page_v1($1::text,$2::integer)",
            TARGET,
            limit,
        )

    async def expire(self, candidate, host):
        return await self.conn.fetchrow(
            "SELECT * FROM publication_f6.expire_photo_bytes_v1("
            "$1::text,$2::timestamptz,$3::uuid,$4::timestamptz)",
            TARGET,
            candidate.due,
            candidate.occurrence,
            host,
        )

    async def advance(self, cursor, due):
        return await self.conn.fetchval(
            "SELECT publication_f6.photo_retention_advance_v1("
            "$1::text,$2::timestamptz,$3::timestamptz)",
            TARGET,
            cursor,
            due,
        )

    async def reset(self, cursor):
        return await self.conn.fetchval(
            "SELECT publication_f6.photo_retention_reset_cursor_v1("
            "$1::text,$2::timestamptz)",
            TARGET,
            cursor,
        )

    async def receipt(self, candidate):
        async with self.conn.transaction(readonly=True):
            return await self.conn.fetchval(
                "SELECT publication_f6.photo_retention_receipt_v1("
                "$1::text,$2::timestamptz,$3::uuid)",
                TARGET,
                candidate.due,
                candidate.occurrence,
            )

    async def close(self):
        await self.conn.close(timeout=2)

    def terminate(self):
        self.conn.terminate()


def _dedicated_identity():
    user, group = pwd.getpwnam(OS_IDENTITY), grp.getgrnam(OS_IDENTITY)
    if (
        user.pw_uid == 0
        or group.gr_gid == 0
        or user.pw_gid != group.gr_gid
        or os.getuid() != user.pw_uid
        or os.geteuid() != user.pw_uid
        or os.getgid() != group.gr_gid
        or os.getegid() != group.gr_gid
        or not set(os.getgroups()) <= {group.gr_gid}
    ):
        raise HoldError("os_identity")
    return user.pw_uid, group.gr_gid


def _stamp(s, *, directory=False):
    fields = ("st_dev", "st_ino", "st_mode", "st_uid", "st_gid")
    if not directory:
        fields += ("st_nlink", "st_size", "st_ctime_ns", "st_mtime_ns")
    return tuple(getattr(s, key) for key in fields)


def _directory_ok(info, *, uid, gid=None):
    return (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid in uid
        and (gid is None or info.st_gid in gid)
        and not info.st_mode & 0o022
    )


def _credential_bytes(directory_fd, uid, gid):
    fd = os.open(
        CREDENTIAL,
        os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
        dir_fd=directory_fd,
    )
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_uid not in (0, uid)
            or before.st_gid not in (0, gid)
            or stat.S_IMODE(before.st_mode) != 0o400
            or not 1 <= before.st_size <= 4096
        ):
            raise HoldError("credential_unavailable")
        raw = stream.read(4097)
        after = os.fstat(stream.fileno())
        named = os.stat(CREDENTIAL, dir_fd=directory_fd, follow_symlinks=False)
        if (
            len(raw) != before.st_size
            or _stamp(before) != _stamp(after)
            or _stamp(before) != _stamp(named)
        ):
            raise HoldError("credential_unavailable")
        return raw


def _parse_config(raw):
    def pairs(items):
        cfg = dict(items)
        if len(cfg) != len(items):
            raise HoldError("credential_unavailable")
        return cfg

    cfg = json.loads(raw, object_pairs_hook=pairs)
    if (
        not isinstance(cfg, dict)
        or set(cfg) != {"host", "port", "database", "marker", "password", "target"}
        or not isinstance(cfg["host"], str)
        or re.fullmatch(r"/(?:[A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+", cfg["host"]) is None
        or any(part in (".", "..") for part in Path(cfg["host"]).parts)
        or cfg["target"] != TARGET
        or not isinstance(cfg["port"], int)
        or isinstance(cfg["port"], bool)
        or not 1 <= cfg["port"] <= 65535
        or cfg["database"] != "catruler_queue"
        or not isinstance(cfg["marker"], str)
        or re.fullmatch(r"[A-Za-z0-9_-]{16,128}", cfg["marker"]) is None
        or not isinstance(cfg["password"], str)
        or not 1 <= len(cfg["password"]) <= 4096
        or not all(33 <= ord(c) < 127 for c in cfg["password"])
    ):
        raise HoldError("credential_unavailable")
    return cfg


def _read_config():
    uid, gid = _dedicated_identity()
    if os.environ.get("CREDENTIALS_DIRECTORY") != CREDENTIAL_DIRECTORY:
        raise HoldError("credential_unavailable")
    # Walk the *fixed* systemd path from root; no alternate ambient path and no
    # symlink following. Verify exact directory links again after reading.
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_DIRECTORY
    parts = Path(CREDENTIAL_DIRECTORY).parts[1:]
    fds = []
    try:
        fds.append(os.open("/", flags))
        if not _directory_ok(os.fstat(fds[0]), uid=(0,), gid=(0,)):
            raise HoldError("credential_unavailable")
        stamps = []
        for index, part in enumerate(parts):
            parent = fds[-1]
            child = os.open(part, flags, dir_fd=parent)
            fds.append(child)
            info = os.fstat(child)
            last = index == len(parts) - 1
            if not _directory_ok(
                info, uid=(0, uid) if last else (0,), gid=(0, gid) if last else (0,)
            ):
                raise HoldError("credential_unavailable")
            stamps.append(_stamp(info, directory=True))
        raw = _credential_bytes(fds[-1], uid, gid)
        for index, part in enumerate(parts):
            named = os.stat(part, dir_fd=fds[index], follow_symlinks=False)
            if (
                _stamp(named, directory=True) != stamps[index]
                or _stamp(os.fstat(fds[index + 1]), directory=True) != stamps[index]
            ):
                raise HoldError("credential_unavailable")
        return _parse_config(raw)
    finally:
        for fd in reversed(fds):
            os.close(fd)


async def connect_local(cfg):
    import asyncpg

    conn = await asyncpg.connect(
        host=cfg["host"],
        port=cfg["port"],
        database=cfg["database"],
        user=ROLE,
        password=cfg["password"],
        ssl=False,
        timeout=MAX_CALL_SECONDS,
        command_timeout=MAX_CALL_SECONDS,
        server_settings={
            "lock_timeout": "1000",
            "statement_timeout": "5000",
            "timezone": "UTC",
            "application_name": "catruler-photo-retention-v1",
        },
    )
    try:
        row = await conn.fetchrow(
            "SELECT session_user, current_user, current_database(), "
            "pg_catalog.shobj_description(oid, 'pg_database') AS marker, "
            "pg_catalog.inet_server_addr() IS NULL AND pg_catalog.inet_server_port() IS NULL AS unix_socket "
            "FROM pg_catalog.pg_database WHERE datname=current_database()"
        )
        if (
            row is None
            or tuple(row)[:4] != (ROLE, ROLE, cfg["database"], cfg["marker"])
            or len(row) != 5
            or row[4] is not True
        ):
            raise HoldError("database_identity")
        function_ok = await conn.fetchval(
            CATALOG_FUNCTION_SQL_V1, CATALOG_FUNCTION_BODY_SHA_V1, ROLE
        )
        if function_ok is not True:
            raise HoldError("catalog_function_identity")
        raw_catalog = await conn.fetchval(
            "SELECT publication_f6.photo_retention_catalog_sha_v1()"
        )
        if not isinstance(raw_catalog, str) or not re.fullmatch(
            r"[0-9a-f]{64}", raw_catalog
        ):
            raise HoldError("catalog_identity")
        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL search_path=pg_catalog")
            # Dropping the stock trigger can restore the raw legacy fingerprint.
            catalog = await conn.fetchval(STOCK_RETENTION_CATALOG_SQL)
            recovery = await conn.fetchval(RECOVERY_CATALOG_SQL)
            if recovery not in ("absent", "recovery") or (
                recovery == "absent"
                and catalog not in (CATALOG_SHA_V1, ADMIN_CATALOG_SHA_V1)
            ):
                raise HoldError("catalog_identity")
            mode = await conn.fetchval(ADMIN_METADATA_SQL_V1, ADMIN_FENCE_BODY_SHA_V1)
            if not recovery_catalog_admitted(
                recovery,
                catalog,
                mode,
                ((CATALOG_SHA_V1, "bare"), (ADMIN_CATALOG_SHA_V1, "admin")),
            ):
                raise HoldError("catalog_mode")
    except BaseException:
        conn.terminate()
        raise
    return Session(conn)


async def host_synchronized():
    # Fixed local D-Bus query; no NTP server/network interaction from runner.
    process = await asyncio.create_subprocess_exec(
        "/usr/bin/timedatectl",
        "show",
        "--property=NTPSynchronized",
        "--value",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        stdout, _ = await asyncio.wait_for(process.communicate(), timeout=3)
        return process.returncode == 0 and stdout == b"yes\n"
    except BaseException:
        if process.returncode is None:
            process.kill()
            await process.wait()
        raise


async def _main():
    cfg = _read_config()
    return await run(lambda: connect_local(cfg), synchronized=host_synchronized)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true", help="explicit one bounded cycle")
    args = parser.parse_args(argv)
    result = Result(status="disabled")
    if args.run:
        try:
            result = asyncio.run(asyncio.wait_for(_main(), timeout=MAX_RUN_SECONDS))
        except TimeoutError:
            result = Result(status="run_timeout_unknown")
        except Exception:
            result = Result(status="not_admitted")
    print(json.dumps(result.summary(), sort_keys=True, separators=(",", ":")))
    return (
        0
        if result.status
        in {
            "disabled",
            "lock_not_acquired",
            "cap_reached",
            "cycle_complete",
            "time_budget",
        }
        else 78
    )


if __name__ == "__main__":
    raise SystemExit(main())
