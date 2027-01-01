"""Owner-only continuation of an expired, positively unstarted auth probe.

This cannot authorize a provider or VK operation. The original intent and
inflight bytes are preserved; the root ledger is reused by the existing bounded
zero-spend continuation. The operator separately verifies and activates a
staged successor release.
"""

import ctypes
import fcntl
import json
import os
import pwd
import re
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from app.publication_queue.domain import digest
from app.publication_queue.runtime import require
from tools import catruler_queue_install as installer
from tools import catruler_queue_supervisor as sup


def _no_worker_processes():
    uid = pwd.getpwnam(sup.USER).pw_uid
    require(uid != 0)
    # This account is dedicated to the queue. Fail closed on unreadable live
    # status; disappearance during the census is normal. The exclusive effect
    # lock and stopped unit prevent the admitted launcher from spawning.
    for entry in Path("/proc").iterdir():
        if not entry.name.isascii() or not entry.name.isdecimal():
            continue
        try:
            status = (entry / "status").read_text()
        except (FileNotFoundError, ProcessLookupError):
            continue
        uids = [
            line.split()[1:] for line in status.splitlines() if line.startswith("Uid:")
        ]
        require(len(uids) == 1 and len(uids[0]) == 4)
        require(uid not in map(int, uids[0]))


def _archive_name(old):
    return f"auth-inflight-retired-{old.occurrence}.v1"


def _intent_bytes(old):
    return json.dumps(
        dict(version=1, plan=old.plan_hash(), occurrence=str(old.occurrence)),
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")


def _marker_bytes(fence, old, expected_sha, stack):
    raw = sup._inflight_record(old, "auth-preflight")
    require(re.fullmatch(r"[a-f0-9]{64}", expected_sha))
    require(digest(raw) == expected_sha)
    name = sup._INFLIGHT
    archived = _archive_name(old)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    try:
        fd = os.open(name, flags, dir_fd=fence.directory)
    except FileNotFoundError:
        name = archived
        fd = os.open(name, flags, dir_fd=fence.directory)
    stack.callback(os.close, fd)
    fence._leaf_identity(fd, name)
    require(os.pread(fd, len(raw) + 1, 0) == raw)
    if name != archived:
        try:
            os.stat(archived, dir_fd=fence.directory, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            require(False)
    else:
        fence.vacant()
    intent = f"auth-intent-{old.plan_hash()}.json"
    intent_fd = os.open(intent, flags, dir_fd=fence.directory)
    stack.callback(os.close, intent_fd)
    fence._leaf_identity(intent_fd, intent)
    expected = _intent_bytes(old)
    require(os.pread(intent_fd, len(expected) + 1, 0) == expected)
    fence._leaf_identity(intent_fd, intent)
    return name, fd, raw


def _archive_marker(fence, old, name, fd, raw):
    archived = _archive_name(old)
    if name == archived:
        fence._leaf_identity(fd, archived)
        require(os.pread(fd, len(raw) + 1, 0) == raw)
        fence.vacant()
        return
    require(name == sup._INFLIGHT)
    fence._record_matches(fd, raw)
    # Atomic rename without replacement, within the protected locked directory.
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    if rename(
        fence.directory, os.fsencode(name), fence.directory, os.fsencode(archived), 1
    ):
        raise OSError(ctypes.get_errno(), "auth marker archive failed")
    os.fsync(fence.directory)
    fence._leaf_identity(fd, archived)
    require(os.pread(fd, len(raw) + 1, 0) == raw)
    fence.vacant()


async def recover_auth_continuation(
    engine,
    admin,
    old,
    new,
    old_grant,
    evidence,
    operation,
    input_digest,
    *,
    oid,
    unit_sha,
    marker_sha,
):
    """Materialize one new occurrence, then archive the exact old auth marker.

    No standard effect fence is returned and no start or configuration exchange
    is performed. A failed or ambiguous transaction leaves the original marker.
    The existing continuation transaction validates the expired, completely
    unstarted old appointment, zero-debit root, and exact new grant. Replay of a
    successful archive is readback-only.
    """
    require(os.geteuid() == 0 and old.deadline < datetime.now(UTC))
    require(re.fullmatch(r"[a-f0-9]{64}", unit_sha))
    require(re.fullmatch(r"[a-f0-9]{64}", input_digest))
    require(type(oid) in (int,) and 0 < oid <= 0xFFFFFFFF)
    require(type(operation) is UUID and operation.int != 0)
    c, grant = installer.continuation(
        old, new, old_grant, evidence, operation, input_digest
    )
    with ExitStack() as stack:
        directory = os.open(
            sup.protected_path(sup.BILLING_STATE),
            os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
        )
        stack.callback(os.close, directory)
        lock = os.open(
            sup._EFFECT_LOCK,
            os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
            dir_fd=directory,
        )
        stack.callback(os.close, lock)
        fence = sup._EffectFence(directory, lock, shared=False)
        stack.callback(setattr, fence, "held", False)
        fence.valid()
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fence.valid()
        require(installer._stopped(sup) == unit_sha)
        _no_worker_processes()
        require(
            installer.load_plan(sup.open_fd(sup.CONFIG / "plan.json", stack))
            == installer.Plan(old, ()).validate()
        )
        require(sup.read_json(sup.CONFIG / "stock-refresh.json", stack) == old_grant)
        sup.check_local(
            old,
            sup.read_json(sup.CONFIG / "local.json", stack),
            sup.read_json(sup.CONFIG / "bundle.json", stack, maximum=4_000_000),
        )
        name, fd, raw = _marker_bytes(fence, old, marker_sha, stack)

        async def transaction(write, probe=False):
            return await installer._resume_transaction(
                engine,
                admin,
                old,
                new,
                old_grant,
                c,
                grant,
                write=write,
                oid=oid,
                probe=probe,
            )

        if name == sup._INFLIGHT:
            await installer._commit_or_reconcile(transaction, True)
        # Exact independent durable readback is mandatory before exposing a
        # vacant gate, even if the previous commit acknowledgement was lost.
        require(await transaction(write=False, probe=True))
        require(installer._stopped(sup) == unit_sha)
        _no_worker_processes()
        _archive_marker(fence, old, name, fd, raw)
        return c, grant
