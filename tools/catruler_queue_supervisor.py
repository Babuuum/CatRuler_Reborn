"""Fixed foreground CatRuler supervisor; the publication child is unprivileged."""

import asyncio
import fcntl
import itertools
import json
import os
import pwd
import re
import secrets
import selectors
import signal
import socket
import stat
import subprocess
import tempfile
import threading
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path, PurePosixPath
from time import monotonic, monotonic_ns
from uuid import UUID

from app.publication_queue.admin_prep import AdminEnvelope, role_configuration_digest
from app.publication_queue.admin_prep_ticket import (
    AdminPrepTicket,
    read_admin_prep_ticket,
    send_admin_prep_ticket,
)
from app.publication_queue.caption_fallback import caption_role
from app.publication_queue.child_protocol import (
    _MAX_TOKEN_BYTES,
    EXPIRY_OK,
    PrepTicket,
    decode_status,
    exit_code,
    read_prep_ticket,
    send_prep_ticket,
)
from app.publication_queue.deployment_resolver import (
    _datetime,
    _object,
    _pairs,
    _photo_directory,
    read_protected_fd,
)
from app.publication_queue.expiry import ROLE as EXPIRY_ROLE
from app.publication_queue.photo_broker import (
    _source_owner,
)
from app.publication_queue.photo_broker import (
    binding as photo_binding,
)
from app.publication_queue.photo_broker import (
    serve as serve_photo,
)
from app.publication_queue.runtime import RuntimeDeniedError, RuntimeSpec, require
from app.publication_queue.stock_ticket import StockTicket, read_stock_ticket
from app.publication_queue.stock_timing import AUTH_PROCESS_SECONDS, CLAIM_WINDOW
from app.publication_queue.stock_timing import remaining as stock_remaining
from app.publication_queue.vk_diagnostic_ipc import open_handoff
from app.services.cloudflare_billing_evidence import MODE
from tools.catruler_queue_install import load_plan

CONFIG = Path("/etc/catruler-queue")
BUNDLE = Path("/opt/catruler-queue/release")
STATE = Path("/run/catruler-queue")
BILLING_STATE = Path("/var/lib/catruler-queue")
PYTHON = BUNDLE / "venv/bin/python"
USER = "catruler-queue"
SYSTEMD_PROVIDER = Path("/run/credentials/catruler-queue.service/cloudflare-existing")
APPROVED_PROVIDER_ENV = Path(
    "/home/babuuum/.local/share/catruler-pilot-private-v1-generation/cloudflare.env"
)
SLEEP = 5
_STOP = threading.Event()
_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"}
_NEGATIVE_PUBLICATION = frozenset({"confirmed_unverified", "accepted_unverified"})
_TERMINAL = frozenset(
    {
        *_NEGATIVE_PUBLICATION,
        "confirmed",
        "child_unresolved",
        "prep_handoff_denied",
        "child_provision_failed",
        "photo_broker_failed",
        "child_launch_failed",
        "child_protocol_failed",
        "cleanup_unresolved",
        "interrupted",
        "closed",
        "no_catchup",
        "unknown",
        "upload_unknown",
        "save_intent_unresolved",
        "temp_observed/save_unconfirmed",
        "prep_unresolved",
        "admin_prep_blocked",
        "admin_control_halted",
        "admin_bootstrap_denied",
        "admin_bootstrap_role_denied",
        "admin_prep_proof_denied",
        "admin_prep_preflight_failed",
        "admin_prep_fence_unconfirmed",
        "admin_prep_post_fence_denied",
        "admin_generation_unresolved",
        "free_cap_exhausted",
        "billing_blocked",
        "no_known_receipt",
        "rejected",
        "prep_failed",
        "stale",
        "blocked",
    }
)
_SAFE = _TERMINAL | {
    "not_admitted",
    "standby",
    "ready",
    "idle",
    "prepared",
    "busy",
    "predecessor_unverified",
    "prep_marker_present",
}


def protected_path(path):
    for parent in path.parents:
        info = parent.lstat()
        require(
            stat.S_ISDIR(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022
        )
    return path


def open_fd(path, stack):
    fd = os.open(
        protected_path(path), os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK
    )
    stack.callback(os.close, fd)
    return fd


def read_json(path, stack, maximum=16384):
    return json.loads(
        read_protected_fd(open_fd(path, stack), maximum), object_pairs_hook=_pairs
    )


def bundle_identity(spec, seal, *, root=None):
    root = BUNDLE if root is None else root
    if spec.identity_policy_version is None:
        _object(seal, "source image files")
    else:
        _object(seal, "source image files source_tree")
        require(seal["source_tree"] == spec.identity_source_tree)
    require((spec.source, spec.image) == (seal["source"], seal["image"]))
    files = seal["files"]
    require(type(files) in (dict,) and 3 <= len(files) <= 20000)
    require(
        {
            "tools/catruler_queue_supervisor.py",
            "tools/catruler_queue_run.py",
            "app/publication_queue/deployment_resolver.py",
        }
        <= files.keys()
    )
    # Detect unlisted imports of project modules (venv supplied as an immutable
    # trusted package dependency, never local/user site packages).
    tracked = {
        p.relative_to(root).as_posix()
        for package in ("app", "tools")
        for p in (root / package).rglob("*.py")
    }
    require(tracked <= files.keys())
    for name, digest in files.items():
        relative = PurePosixPath(name)
        require(
            not relative.is_absolute()
            and ".." not in relative.parts
            and str(relative) == name
            and re.fullmatch(r"[a-f0-9]{64}", digest)
        )
        path = protected_path(root / relative)
        info = path.lstat()
        require(
            stat.S_ISREG(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022
        )
        with path.open("rb") as stream:
            from hashlib import file_digest

            require(file_digest(stream, sha256).hexdigest() == digest)


def check_output(argv):
    return subprocess.check_output(
        argv,
        env=_ENV,
        stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=3,
        text=True,
    )


def check_local(spec, policy, seal):
    _object(
        policy,
        "legacy_units legacy_containers legacy_user legacy_user_units "
        "restore_generation queue_marker",
    )
    require(socket.gethostname() == spec.host)
    require(
        type(policy["restore_generation"]) in (int,)
        and policy["restore_generation"] >= spec.restore_floor
    )
    bundle_identity(spec, seal)
    require(
        check_output(
            ["/usr/bin/timedatectl", "show", "-p", "NTPSynchronized", "--value"]
        ).strip()
        == "yes"
    )
    units, containers = policy["legacy_units"], policy["legacy_containers"]
    require(
        type(units) in (list,)
        and type(containers) in (list,)
        and 1 <= len(units) <= 24
        and 1 <= len(containers) <= 24
    )
    require(len(set(units)) == len(units) and len(set(containers)) == len(containers))
    user = policy["legacy_user"]
    user_units = policy["legacy_user_units"]
    require(
        type(user) in (str,)
        and re.fullmatch(r"[a-z_][a-z0-9_-]{0,31}", user)
        and user not in ("root", USER)
        and type(user_units) in (list,)
        and len(user_units) <= 24
        and len(set(user_units)) == len(user_units)
    )
    user_systemctl = ["/usr/bin/systemctl", "--user", f"--machine={user}@.host"]
    # systemd can return 1 for a healthy filtered list-unit-files with no
    # matches. A full, successful census distinguishes that from manager error.
    for listing in (["list-unit-files"], ["list-units", "--all", "--plain"]):
        census = check_output([*user_systemctl, *listing, "--no-legend", "--no-pager"])
        names = {line.split()[0] for line in census.splitlines() if line.strip()}
        require(
            {
                name
                for name in names
                if re.fullmatch(r"catruler[^\s]*\.(?:service|timer)", name)
            }
            <= set(user_units)
        )
    for systemctl, unit in [
        *((["/usr/bin/systemctl"], u) for u in units),
        *((user_systemctl, u) for u in user_units),
    ]:
        require(
            re.fullmatch(r"[A-Za-z0-9_.@-]+\.(?:service|timer)", unit)
            and unit != "catruler-queue.service"
        )
        result = check_output(
            [
                *systemctl,
                "show",
                "-p",
                "LoadState",
                "-p",
                "ActiveState",
                "-p",
                "UnitFileState",
                "--",
                unit,
            ]
        )
        require(
            dict(line.split("=", 1) for line in result.splitlines())
            == {
                "LoadState": "masked",
                "ActiveState": "inactive",
                "UnitFileState": "masked",
            }
        )
    for container in containers:
        require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]+", container))
        # Inspect only state/restart policy, never Env, arguments or full inspect.
        result = check_output(
            [
                "/usr/bin/docker",
                "inspect",
                "--type=container",
                "-f",
                "{{.State.Status}} {{.HostConfig.RestartPolicy.Name}}",
                "--",
                container,
            ]
        ).strip()
        require(result in ("exited no", "created no"))


def _role(ref, stack):
    if ref is None:
        return None
    require(
        type(ref) in (str,)
        and ref
        in {
            "queue-password",
            "expiry-password",
            "app-password",
            "provider",
            "community-key",
            "reader",
            "billing-read",
            "caption-gigachat",
            "caption-openrouter",
        }
    )
    fd = open_fd(CONFIG / "roles" / ref, stack)
    # The resolver checks permissions privately at the boundary before use.
    return fd


def _provision(
    spec,
    stack,
    now,
    *,
    preflight=False,
    role_record=None,
    billing_admitted=False,
    auth_preflight=False,
):
    require(
        not auth_preflight
        or (spec.marked_stock() and not preflight and not billing_admitted)
    )
    policy = read_json(CONFIG / "local.json", stack)
    seal = read_json(CONFIG / "bundle.json", stack, 4_000_000)
    check_local(spec, policy, seal)
    record = (
        read_json(CONFIG / "roles.json", stack)
        if role_record is None
        else deepcopy(role_record)
    )
    live_billing = isinstance(record, dict) and "billing_evidence" in record
    fallback = type(record) in (dict,) and "caption_fallback" in record
    fields = "queue_db app_db photo provider community_key_fd reader"
    _object(
        record,
        fields
        + (" billing_evidence" if live_billing else "")
        + (" caption_fallback" if fallback else ""),
    )
    if fallback:
        require(live_billing)
        alternatives = _object(record["caption_fallback"], "gigachat openrouter")
    if live_billing:
        settings = _object(
            record.pop("billing_evidence"), "mode account plan_change_controlled"
        )
        require(
            settings["mode"] == MODE
            and settings["account"] == spec.generation_account
            and settings["plan_change_controlled"] is True
        )
    require(record["queue_db"]["marker"] == policy["queue_marker"])
    require(record["community_key_fd"] == "community-key")
    source = record["provider"]
    if source != "provider":
        _object(source, "source dev ino")
        require(
            source["source"] == "existing-cloudflare-env"
            and all(type(source[x]) in (int,) and source[x] > 0 for x in ("dev", "ino"))
        )
    allowed_refs = (
        ("queue_db", "password_fd", "queue-password"),
        ("app_db", "password_fd", "app-password"),
        ("reader", "token_fd", "reader"),
    )
    fds = set()
    for block, field, expected in allowed_refs:
        ref = record[block][field]
        require(ref in (None, expected))
        fd = None if preflight and block != "queue_db" else _role(ref, stack)
        record[block][field] = fd
        if fd is not None:
            fds.add(fd)

    if preflight or auth_preflight:
        # Deliberately dormant provider shape, not an attestation of Free.
        until = now + timedelta(minutes=5)
        record["provider"] = dict(
            account=spec.generation_account,
            token_fd=None,
            direct_workers_ai=False,
            hard_free_cap=None,
            plan_change_controlled=False,
            allow_unknown_headroom=False,
            known_exhausted=None,
            verified_at=now.isoformat(),
            valid_until=until.isoformat(),
        )
        record["community_key_fd"] = (
            _role("community-key", stack) if auth_preflight else None
        )
        if auth_preflight:
            fds.add(record["community_key_fd"])
        if live_billing:
            record["provider"].update(billing_mode=MODE, billing_fd=None)
    else:
        if live_billing:
            until = now + timedelta(
                minutes=5
            )  # Host proof only, not a Free observation.
            billing_fd = _role("billing-read", stack) if billing_admitted else None
            if billing_fd is not None:
                fds.add(billing_fd)
            evidence = dict(
                billing_mode=MODE,
                billing_fd=billing_fd,
                account=spec.generation_account,
                direct_workers_ai=True,
                hard_free_cap=10000,
                plan_change_controlled=True,
                allow_unknown_headroom=True,
                known_exhausted=None,
                verified_at=None,
                valid_until=None,
            )
        else:
            evidence = read_json(CONFIG / "free.json", stack)
            _object(
                evidence,
                "account direct_workers_ai hard_free_cap plan_change_controlled "
                "allow_unknown_headroom known_exhausted verified_at valid_until",
            )
            observed, until = map(
                _datetime, (evidence["verified_at"], evidence["valid_until"])
            )
            require(
                observed <= now < until <= observed + timedelta(minutes=5)
                and evidence["account"] == spec.generation_account
                and evidence["direct_workers_ai"] is True
                and type(evidence["hard_free_cap"]) in (int,)
                and evidence["hard_free_cap"] == 10000
                and evidence["plan_change_controlled"] is True
                and evidence["allow_unknown_headroom"] is True
                and (
                    evidence["known_exhausted"] is None
                    or evidence["known_exhausted"] is False
                )
            )
        if source == "provider":
            provider_fd = _role("provider", stack)
            record["provider"] = dict(evidence, token_fd=provider_fd)
        else:
            try:
                # PID 1 projects only this already-approved file before sandboxing.
                provider_fd = open_fd(SYSTEMD_PROVIDER, stack)
            except FileNotFoundError:
                provider_fd = _known_provider_env(source, stack)
            record["provider"] = dict(
                evidence, token_fd=provider_fd, protected_dotenv=True
            )
        record["community_key_fd"] = _role("community-key", stack)
        fds.update((provider_fd, record["community_key_fd"]))
    if fallback and auth_preflight:
        record.pop("caption_fallback")
    if fallback and not auth_preflight:
        scoped = {"gigachat": None, "openrouter": None}
        if billing_admitted and not preflight:
            for rank, name in enumerate(scoped, 1):
                raw = alternatives[name]
                role = caption_role(raw, lambda: None)
                if role is not None and role.usable(rank, now):
                    try:
                        fd = _role("caption-" + name, stack)
                    except OSError:
                        continue
                    fds.add(fd)
                    scoped[name] = dict(raw, token_fd=fd)
        record["caption_fallback"] = scoped
    return (
        dict(
            record,
            plan_hash=spec.plan_hash(),
            source=spec.source,
            image=spec.image,
            host=spec.host,
            restore_generation=policy["restore_generation"],
            old_publisher_disabled=True,
            exclusive_authority=True,
            verified_at=now.isoformat(),
            valid_until=min(until, now + timedelta(minutes=5)).isoformat(),
            **(
                {"identity_source_tree": seal["source_tree"]}
                if spec.identity_policy_version is not None
                else {}
            ),
        ),
        fds,
    )


def _known_provider_env(source, stack):
    """Fixed authorized path; user-owned ancestors are not authority."""
    flags = os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
    path = APPROVED_PROVIDER_ENV
    directory = os.open("/", flags)
    stack.callback(os.close, directory)
    for part in path.parent.parts[1:]:
        directory = os.open(part, flags, dir_fd=directory)
        stack.callback(os.close, directory)
    info = os.fstat(directory)
    require(
        info.st_uid == 0
        and info.st_mode == (stat.S_IFDIR | 0o700)
        and all(type(source[x]) in (int,) and source[x] > 0 for x in ("dev", "ino"))
        and (info.st_dev, info.st_ino) == (source["dev"], source["ino"])
    )
    fd = os.open(
        path.name,
        os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK,
        dir_fd=directory,
    )
    stack.callback(os.close, fd)
    return fd


def _descriptor(data, stack):
    directory = stack.enter_context(tempfile.TemporaryDirectory(dir=STATE))
    path = Path(directory) / "record"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC
    with os.fdopen(os.open(path, flags, 0o600), "w", encoding="utf-8") as file:
        json.dump(data, file, default=str)
    return open_fd(path, stack)


_RUN = Path("/run")
_DIR_FLAGS = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_RECORDS = ("spec.json", "provision.json")


def _same_entry(parent, name, fd):
    return os.path.samestat(
        os.fstat(fd), os.stat(name, dir_fd=parent, follow_symlinks=False)
    )


def _run_anchor(stack):
    fd = os.open(protected_path(_RUN), _DIR_FLAGS)
    stack.callback(os.close, fd)
    info = os.fstat(fd)
    require(
        info.st_uid == 0
        and not info.st_mode & 0o022
        and os.path.samestat(info, _RUN.lstat())
    )
    return fd


class _PreflightFiles:
    def __init__(self, stack):
        self.parent = _run_anchor(stack)
        self.name = "catruler-preflight-" + secrets.token_hex(16)
        os.mkdir(self.name, 0o700, dir_fd=self.parent)
        self.fd = os.open(self.name, _DIR_FLAGS, dir_fd=self.parent)
        stack.callback(os.close, self.fd)
        self.check()
        os.setxattr(self.fd, "user.catruler-preflight", self.name.encode())
        self.records = {}
        self.reap_unconfirmed = False
        stack.callback(self.cleanup)

    def check(self):
        require(
            os.path.samestat(os.fstat(self.parent), _RUN.lstat())
            and _same_entry(self.parent, self.name, self.fd)
            and os.fstat(self.fd).st_mode == stat.S_IFDIR | 0o700
            and os.fstat(self.fd).st_uid == 0
        )

    def record(self, name, data):
        self.check()
        require(name in _RECORDS and name not in self.records)
        flags = os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
        with os.fdopen(
            os.open(name, flags | os.O_WRONLY, 0o600, dir_fd=self.fd), "w"
        ) as stream:
            info = os.fstat(stream.fileno())
            os.setxattr(
                self.fd,
                "user.catruler-" + name,
                f"{info.st_dev}:{info.st_ino}".encode(),
            )
            json.dump(data, stream, default=str)
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=self.fd)
        if not os.path.samestat(info, os.fstat(fd)):
            os.close(fd)
            raise RuntimeDeniedError("preflight record replaced")
        self.records[name] = fd
        self.check()
        fcntl.flock(fd, fcntl.LOCK_SH)
        read_protected_fd(fd, 65536)
        return fd

    def cleanup(self):
        try:
            if self.reap_unconfirmed:
                return
            self.check()
            for name, fd in self.records.items():
                require(_same_entry(self.fd, name, fd))
                os.unlink(name, dir_fd=self.fd)
            os.rmdir(self.name, dir_fd=self.parent)
        finally:
            for fd in self.records.values():
                os.close(fd)


def cleanup_stale_preflights(fence):
    _check_effect_fence(fence)
    with ExitStack() as stack:
        parent = _run_anchor(stack)
        with os.scandir(parent) as entries:
            for count, entry in enumerate(entries):
                require(count < 4096)
                if not re.fullmatch(r"catruler-preflight-[0-9a-f]{32}", entry.name):
                    continue
                with ExitStack() as files:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                    fd = os.open(entry.name, _DIR_FLAGS, dir_fd=parent)
                    files.callback(os.close, fd)
                    info = os.fstat(fd)
                    if (
                        info.st_uid
                        or info.st_mode != stat.S_IFDIR | 0o700
                        or "user.catruler-preflight" not in os.listxattr(fd)
                        or os.getxattr(fd, "user.catruler-preflight")
                        != entry.name.encode()
                    ):
                        continue
                    with os.scandir(fd) as children:
                        names = {child.name for child in itertools.islice(children, 3)}
                    if not names <= set(_RECORDS):
                        continue
                    owned = {}
                    for name in names:
                        st = os.stat(name, dir_fd=fd, follow_symlinks=False)
                        tag = "user.catruler-" + name
                        if (
                            st.st_uid
                            or st.st_mode != stat.S_IFREG | 0o600
                            or st.st_nlink != 1
                            or tag not in os.listxattr(fd)
                            or os.getxattr(fd, tag)
                            != f"{st.st_dev}:{st.st_ino}".encode()
                        ):
                            break
                        leaf = os.open(
                            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd
                        )
                        files.callback(os.close, leaf)
                        try:
                            fcntl.flock(leaf, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            break
                        owned[name] = leaf
                    if owned.keys() == names and _same_entry(parent, entry.name, fd):
                        for name, leaf in owned.items():
                            require(_same_entry(fd, name, leaf))
                            os.unlink(name, dir_fd=fd)
                        os.rmdir(entry.name, dir_fd=parent)


def _state_identity(fd):
    anchor = os.fstat(fd)
    current = BILLING_STATE.lstat()
    require(
        anchor.st_uid == current.st_uid == 0
        and anchor.st_mode == current.st_mode == (stat.S_IFDIR | 0o700)
        and (anchor.st_dev, anchor.st_ino) == (current.st_dev, current.st_ino)
    )


_EFFECT_MODES = frozenset(
    {"auth-preflight", "prepare-claim", "prepare-run", "run-once"}
)
_EFFECT_LOCK = "effect.lock"
_INFLIGHT = "child-inflight.v1"
_HALT = 78


_INFLIGHT_MAX = 768
_BYTES, _INTEGER, _STRING = bytes, int, str


def _inflight_record(spec, mode):
    require(type(spec) is RuntimeSpec and spec.valid() and mode in _EFFECT_MODES)
    plan = spec.plan_hash()
    require(re.fullmatch(r"[a-f0-9]{64}", plan))
    record = {
        "version": 1,
        "mode": mode,
        "occurrence": str(spec.occurrence),
        "plan_hash": plan,
        "due_utc": spec.due.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "release": spec.source,
        "oci": spec.image,
    }
    raw = (
        json.dumps(
            record, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode("ascii")
        + b"\n"
    )
    require(0 < len(raw) <= _INFLIGHT_MAX)
    return raw


def _parse_inflight(raw):
    require(type(raw) is _BYTES and 0 < len(raw) <= _INFLIGHT_MAX)
    record = _object(
        json.loads(raw.decode("ascii"), object_pairs_hook=_pairs),
        "version mode occurrence plan_hash due_utc release oci",
    )
    require(type(record["version"]) is _INTEGER and record["version"] == 1)
    require(
        all(type(value) is _STRING for key, value in record.items() if key != "version")
    )
    require(record["mode"] in _EFFECT_MODES)
    occurrence = UUID(record["occurrence"])
    require(occurrence.int and str(occurrence) == record["occurrence"])
    due = _datetime(record["due_utc"])
    require(
        due.isoformat(timespec="microseconds").replace("+00:00", "Z")
        == record["due_utc"]
    )
    for key, pattern in (
        ("plan_hash", r"[a-f0-9]{64}"),
        ("release", r"[a-f0-9]{40}"),
        ("oci", r"sha256:[a-f0-9]{64}"),
    ):
        require(re.fullmatch(pattern, record[key]))
    require(
        json.dumps(
            record, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode("ascii")
        + b"\n"
        == raw
    )
    return record


class _EffectFence:
    __slots__ = ("directory", "lock", "pid", "held", "shared")

    def __init__(self, directory, lock, *, shared):
        self.directory, self.lock = directory, lock
        self.pid, self.held, self.shared = os.getpid(), True, shared

    def valid(self):
        require(os.geteuid() == 0 and self.held and self.pid == os.getpid())
        _state_identity(self.directory)
        self._leaf_identity(self.lock, _EFFECT_LOCK)

    def _leaf_identity(self, fd, name):
        info = os.fstat(fd)
        named = os.stat(name, dir_fd=self.directory, follow_symlinks=False)
        require(
            info.st_uid == named.st_uid == 0
            and info.st_mode == named.st_mode == (stat.S_IFREG | 0o600)
            and info.st_nlink == named.st_nlink == 1
            and info.st_dev == os.fstat(self.directory).st_dev
            and (info.st_dev, info.st_ino) == (named.st_dev, named.st_ino)
        )

    def vacant(self):
        self.valid()
        try:
            os.stat(_INFLIGHT, dir_fd=self.directory, follow_symlinks=False)
        except FileNotFoundError:
            self.valid()
            return
        raise RuntimeError("child ownership unresolved")

    def _record_matches(self, fd, raw):
        self.valid()
        self._leaf_identity(fd, _INFLIGHT)
        prior = os.fstat(fd)
        require(prior.st_size == len(raw) and os.pread(fd, _INFLIGHT_MAX + 1, 0) == raw)
        self._leaf_identity(fd, _INFLIGHT)
        after = os.fstat(fd)
        require(
            (prior.st_size, prior.st_mtime_ns, prior.st_ctime_ns)
            == (after.st_size, after.st_mtime_ns, after.st_ctime_ns)
        )
        self.valid()

    def reserve(self, raw):
        require(self.shared is False)
        _parse_inflight(raw)
        self.vacant()
        fd = os.open(
            _INFLIGHT,
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600,
            dir_fd=self.directory,
        )
        try:
            self._leaf_identity(fd, _INFLIGHT)
            require(os.write(fd, raw) == len(raw))
            os.fsync(fd)
            os.fsync(self.directory)
            self._record_matches(fd, raw)
            return fd
        except BaseException:
            os.close(fd)
            raise

    def clear(self, fd, raw):
        require(self.shared is False)
        self._record_matches(fd, raw)
        os.unlink(_INFLIGHT, dir_fd=self.directory)
        try:
            os.fsync(self.directory)
        except OSError:
            # Same original identity only; durability may still be unproven.
            # Do not let this process continue admission.
            try:
                replacement = self.reserve(raw)
            except Exception:
                pass
            else:
                os.close(replacement)
            raise


@contextmanager
def _effect_fence(*, shared=False):
    require(os.geteuid() == 0)
    with ExitStack() as stack:
        directory = os.open(
            protected_path(BILLING_STATE), os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        )
        stack.callback(os.close, directory)
        _state_identity(directory)
        lock = os.open(
            _EFFECT_LOCK,
            (os.O_RDONLY if shared else os.O_RDWR)
            | os.O_NOFOLLOW
            | os.O_CLOEXEC
            | os.O_NONBLOCK,
            dir_fd=directory,
        )
        stack.callback(os.close, lock)
        fence = _EffectFence(directory, lock, shared=shared)
        fence.valid()
        fcntl.flock(lock, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        fence.vacant()
        try:
            yield fence
        finally:
            fence.held = False


def _check_effect_fence(fence):
    require(type(fence) is _EffectFence and fence.shared is False)
    fence.vacant()


def _control_receipt(spec, admin, fence, stage, *, create=False):
    """Immutable, exact admin-only admission receipt under the effect lock."""
    _check_effect_fence(fence)
    require(stage in ("intent", "prepared", "send") and admin.matches(spec))
    name = f"admin-control-{spec.plan_hash()}-{stage}.json"
    expected = json.dumps(
        dict(
            version=1,
            stage=stage,
            expires=admin.expires.isoformat(),
            plan=spec.plan_hash(),
            occurrence=str(spec.occurrence),
            approval=str(admin.approval),
            source=spec.source,
            image=spec.image,
            configuration=admin.configuration,
        ),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("ascii")
    flags = os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    try:
        fd = os.open(name, os.O_RDONLY | flags, dir_fd=fence.directory)
    except FileNotFoundError:
        if not create:
            return False
    else:
        try:
            fence._leaf_identity(fd, name)
            require(read_protected_fd(fd, 1024) == expected)
            fence._leaf_identity(fd, name)
            return not create
        finally:
            os.close(fd)
    fd = os.open(
        name,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | flags,
        0o600,
        dir_fd=fence.directory,
    )
    try:
        fence._leaf_identity(fd, name)
        require(os.write(fd, expected) == len(expected))
        os.fsync(fd)
        os.fsync(fence.directory)
        fence._leaf_identity(fd, name)
        _check_effect_fence(fence)
        return True
    finally:
        os.close(fd)


def _auth_intent(spec, fence):
    """Consume the probe opportunity; an existing or partial intent never resumes."""
    _check_effect_fence(fence)
    fence.vacant()
    name = f"auth-intent-{spec.plan_hash()}.json"
    raw = json.dumps(
        dict(version=1, plan=spec.plan_hash(), occurrence=str(spec.occurrence)),
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    fd = os.open(
        name,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
        0o600,
        dir_fd=fence.directory,
    )
    try:
        fence._leaf_identity(fd, name)
        require(os.write(fd, raw) == len(raw))
        os.fsync(fd)
        os.fsync(fence.directory)
        fence._leaf_identity(fd, name)
        _check_effect_fence(fence)
    finally:
        os.close(fd)


def _auth_versions(spec, roles):
    """Metadata only; bind admission to exact protected grants and token inode."""

    def stamp(info):
        return (
            info.st_dev,
            info.st_ino,
            info.st_uid,
            info.st_mode,
            info.st_size,
            info.st_mtime_ns,
            info.st_ctime_ns,
            info.st_nlink,
        )

    with ExitStack() as stack:
        current = read_json(CONFIG / "roles.json", stack)
        require(current == roles)
        grant = read_json(CONFIG / "stock-refresh.json", stack)
        versions = []
        for name in ("app-password", "queue-password", "community-key", "reader"):
            if name == "reader" and roles["reader"]["token_fd"] is None:
                continue
            fd = open_fd(CONFIG / "roles" / name, stack)
            versions.append(stamp(os.fstat(fd)))
        directory = _photo_directory(roles["photo"])
        with _source_owner(directory.uid):
            fd = directory.fresh_fd()
            stack.callback(os.close, fd)
            root = os.fstat(fd)
            require(
                (root.st_dev, root.st_ino, root.st_uid, root.st_mode)
                == (directory.dev, directory.ino, directory.uid, stat.S_IFDIR | 0o700)
            )
            entry = os.stat("token.txt", dir_fd=fd, follow_symlinks=False)
            require(
                entry.st_uid == directory.uid
                and entry.st_mode == stat.S_IFREG | 0o600
                and entry.st_nlink == 1
                and 1 <= entry.st_size <= 1026
            )
            token_fd = os.open(
                "token.txt", os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=fd
            )
            stack.callback(os.close, token_fd)
            require(stamp(os.fstat(token_fd)) == stamp(entry))
            require(
                stamp(os.stat("token.txt", dir_fd=fd, follow_symlinks=False))
                == stamp(entry)
            )
            require(stamp(os.fstat(fd)) == stamp(root))
            versions.extend((stamp(root), stamp(entry)))
        return spec.protected_fields(), current, grant, tuple(versions)


def _readonly_control_confirmation(spec, admin, role_record, fence):
    """Only DB proof of an already confirmed exact local receipt; no wire."""
    _check_effect_fence(fence)
    if not all(
        _control_receipt(spec, admin, fence, stage)
        for stage in (
            "intent",
            "prepared",
            "send",
        )
    ):
        return "admin_control_halted"
    with ExitStack() as stack:
        payload, fds = _provision(
            spec, stack, datetime.now(UTC), preflight=True, role_record=role_record
        )
        result = _run_child(spec, stack, payload, fds, "publication-proof")
    _check_effect_fence(fence)
    if result == "confirmed" or result in _NEGATIVE_PUBLICATION:
        return result
    return "admin_control_halted"


def _claim_billing(spec):
    """Durably spend the local once-per-occurrence Billing operation."""
    digest = spec.plan_hash()
    require(re.fullmatch(r"[a-f0-9]{64}", digest))
    name = f"billing-{digest}.json"
    expected = json.dumps(
        dict(mode=MODE, plan_hash=digest, occurrence=str(spec.occurrence)),
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    nofollow = os.O_NOFOLLOW | os.O_CLOEXEC
    with ExitStack() as stack:
        directory = os.open(protected_path(BILLING_STATE), os.O_DIRECTORY | nofollow)
        stack.callback(os.close, directory)
        _state_identity(directory)
        try:
            fd = os.open(
                name,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY | nofollow,
                0o600,
                dir_fd=directory,
            )
        except FileExistsError:
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | nofollow, dir_fd=directory)
            stack.callback(os.close, fd)
            require(read_protected_fd(fd, 512) == expected)
            _state_identity(directory)
            return False
        with os.fdopen(fd, "wb") as file:
            require(file.write(expected) == len(expected))
            file.flush()
            os.fsync(file.fileno())
        os.fsync(directory)
        _state_identity(directory)
    return True


def _billing_marker_absent(spec):
    name = f"billing-{spec.plan_hash()}.json"
    with ExitStack() as stack:
        directory = os.open(
            protected_path(BILLING_STATE), os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
        )
        stack.callback(os.close, directory)
        _state_identity(directory)
        try:
            os.stat(name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            _state_identity(directory)
            return True
        return False


def _admin_scope(spec, role_record, stack):
    path = CONFIG / "admin-prep.json"
    try:
        path.lstat()
    except FileNotFoundError:
        return None
    envelope = AdminEnvelope.parse(read_protected_fd(open_fd(path, stack), 1024))
    require(envelope.plan == spec.plan_hash())
    plan = load_plan(open_fd(CONFIG / "plan.json", stack))
    require(
        not plan.run
        and plan.control == spec
        and envelope.matches(spec)
        and envelope.configuration == role_configuration_digest(role_record)
    )
    return envelope


def run_tick(spec, *, preflight=False, fence=None, standalone=False):
    if not spec.stock():
        return "not_admitted"
    if preflight:
        try:
            with _effect_fence(shared=True) as owned:
                with ExitStack() as files:
                    try:
                        records = _PreflightFiles(files) if standalone else None
                    except Exception:
                        return "preflight_directory_denied"
                    result = _guarded_tick(
                        spec, preflight=True, fence=owned, records=records
                    )
                    if records is not None and result == "cleanup_unresolved":
                        records.reap_unconfirmed = True
                owned.vacant()
                return result
        except Exception:
            return "cleanup_unresolved"
    try:
        _check_effect_fence(fence)
    except Exception:
        return "cleanup_unresolved"
    return _guarded_tick(spec, preflight=False, fence=fence)


def _guarded_tick(spec, *, preflight, fence, records=None):
    if not spec.stock():
        return "not_admitted"
    if preflight:
        require(type(fence) is _EffectFence and fence.shared is True)
        fence.vacant()
    else:
        _check_effect_fence(fence)
    with ExitStack() as stack:
        try:
            role_record = read_json(CONFIG / "roles.json", stack)
            now = datetime.now(UTC)
            admin = (
                None
                if preflight or spec.marked_stock()
                else _admin_scope(spec, role_record, stack)
            )
        except Exception:
            return "child_provision_failed"

        def spawn(*args, **kwargs):
            if admin is not None and args[-1] in (
                "prepare-preflight",
                "prepare-ready-proof",
                "prepare-claim",
                "prepare-verify",
                "prepare-run",
                "run-once",
            ):
                kwargs["admin"] = admin
            if args[-1] in _EFFECT_MODES:
                kwargs["fence"] = fence
            if records is not None:
                kwargs["records"] = records
            return _run_child(*args, **kwargs)

        billing = not preflight and (
            isinstance(role_record, dict)
            and "billing_evidence" in role_record
            and spec.prepare_at <= now < spec.due
        )
        before_due = not preflight and spec.prepare_at <= now < spec.due
        ticket = None

        def ready_proof():
            with ExitStack() as queue_only:
                payload, fds = _provision(
                    spec,
                    queue_only,
                    datetime.now(UTC),
                    preflight=True,
                    role_record=role_record,
                )
                return spawn(spec, queue_only, payload, fds, "prepare-ready-proof")

        if admin is not None:
            try:
                intent = _control_receipt(spec, admin, fence, "intent")
                prepared = _control_receipt(spec, admin, fence, "prepared")
                sent = _control_receipt(spec, admin, fence, "send")
                require(not prepared or intent)
                require(not sent or prepared)
                if sent:
                    return _readonly_control_confirmation(
                        spec, admin, role_record, fence
                    )
                if intent and not prepared:
                    return "admin_control_halted"
                if before_due and prepared:
                    return "standby"
                if not before_due:
                    if not (intent and prepared and ready_proof() == "ready_proven"):
                        return "admin_control_halted"
                    if not _control_receipt(spec, admin, fence, "send", create=True):
                        return "admin_control_halted"
            except Exception:
                return "admin_control_halted"
        if before_due and spec.marked_stock():
            if admin is not None or not isinstance(role_record, dict):
                return "not_admitted"
            if now >= spec.prepare_at + timedelta(seconds=CLAIM_WINDOW):
                return "standby"
            try:
                with ExitStack() as queue_only:
                    payload, fds = _provision(
                        spec, queue_only, now, preflight=True, role_record=role_record
                    )
                    recovered = spawn(
                        spec, queue_only, payload, fds, "recovered-ready-proof"
                    )
                if recovered == "recovered_ready":
                    return "standby"
                if recovered != "recovery_absent":
                    return "not_admitted"
            except Exception:
                return "not_admitted"
            try:
                # The protected refresh grant is re-read in the actual child-bound exchange.
                read_json(CONFIG / "stock-refresh.json", stack)
                require(role_record.get("provider") == "provider")
                require("billing_evidence" in role_record)
                marked_roles = dict(role_record)
                marked_roles.pop("caption_fallback", None)
                versions = _auth_versions(spec, role_record)
                _auth_intent(spec, fence)
                with ExitStack() as auth_only:
                    payload, fds = _provision(
                        spec,
                        auth_only,
                        now,
                        auth_preflight=True,
                        role_record=marked_roles,
                    )
                    result = spawn(spec, auth_only, payload, fds, "auth-preflight")
                if result != "auth_ok":
                    return result if type(result) is str else "auth_unresolved"
                require(
                    datetime.now(UTC)
                    < min(spec.due, spec.prepare_at + timedelta(seconds=CLAIM_WINDOW))
                )
                require(versions == _auth_versions(spec, role_record))
                with ExitStack() as queue_only:
                    payload, fds = _provision(
                        spec,
                        queue_only,
                        datetime.now(UTC),
                        preflight=True,
                        role_record=marked_roles,
                    )
                    ticket = spawn(spec, queue_only, payload, fds, "prepare-claim")
                    if type(ticket) is not StockTicket:
                        return ticket if type(ticket) in (str,) else "prep_unresolved"
                payload, fds = _provision(
                    spec, stack, datetime.now(UTC), role_record=marked_roles
                )
                return spawn(spec, stack, payload, fds, "prepare-run", ticket=ticket)
            except Exception:
                return "child_provision_failed"
        if before_due:
            # Even an ambiguous pre-existing Billing receipt blocks reconsideration.
            try:
                marker_absent = _billing_marker_absent(spec)
            except Exception:
                return "prep_unresolved"
            with ExitStack() as queue_only:
                try:
                    payload, fds = _provision(
                        spec, queue_only, now, preflight=True, role_record=role_record
                    )
                except Exception:
                    return "child_provision_failed"
                if not marker_absent:
                    if admin is not None:
                        return "admin_control_halted"
                    # An existing marker never authorizes another claim, but a
                    # READY occurrence must still take its independent due path.
                    status = spawn(spec, queue_only, payload, fds, "prepare-preflight")
                    if status in ("standby", "cleanup_unresolved"):
                        return status
                    return "prep_marker_present"
                if admin is not None:
                    if not _control_receipt(spec, admin, fence, "intent", create=True):
                        return "admin_control_halted"
                status = spawn(spec, queue_only, payload, fds, "prepare-claim")
                expected_ticket = PrepTicket if admin is None else AdminPrepTicket
                if type(status) is not expected_ticket:
                    return status if type(status) in (str,) else "prep_unresolved"
                if admin is not None and (
                    not status.matches_spec(spec)
                    or (status.approval, status.settings, status.expires)
                    != (admin.approval, admin.configuration, admin.expires)
                ):
                    return "prep_unresolved"
                ticket = status
                if (
                    ticket.owner is None
                ):  # Claim child proved exhaustion on this PG UTC day.
                    return ticket
                checked = spawn(
                    spec, queue_only, payload, fds, "prepare-verify", ticket=ticket
                )
                if checked != "prep_claim_current":
                    return checked if checked in _PARENT_FAILURES else "prep_unresolved"
            now = datetime.now(UTC)
            if not spec.prepare_at <= now < min(spec.due, ticket.lease):
                return "prep_unresolved"
            if (
                admin is not None
                and _admin_scope(spec, read_json(CONFIG / "roles.json", stack), stack)
                != admin
            ):
                return "prep_unresolved"
            if billing and not _claim_billing(spec):
                return "prep_marker_present"
        try:
            payload, fds = _provision(
                spec,
                stack,
                now,
                preflight=preflight,
                role_record=role_record,
                billing_admitted=billing,
            )
        except Exception:
            return "child_provision_failed"
        if ticket is not None:
            status = spawn(spec, stack, payload, fds, "prepare-run", ticket=ticket)
            if admin is not None and status == "ready":
                if ready_proof() != "ready_proven":
                    return "admin_control_halted"
                if not _control_receipt(spec, admin, fence, "prepared", create=True):
                    return "admin_control_halted"
            return status
        status = spawn(
            spec, stack, payload, fds, "preflight" if preflight else "run-once"
        )
        if status != "confirmed" or preflight:
            return status
        with ExitStack() as queue_only:
            try:
                payload, fds = _provision(
                    spec,
                    queue_only,
                    datetime.now(UTC),
                    preflight=True,
                    role_record=role_record,
                )
            except Exception:
                return "child_provision_failed"
            proof = spawn(spec, queue_only, payload, fds, "publication-proof")
        if proof in _PARENT_FAILURES or proof in _NEGATIVE_PUBLICATION:
            return proof
        return "confirmed" if proof == "confirmed" else "child_unresolved"


def run_expired(spec):
    if not spec.stock():
        return "not_admitted"
    with ExitStack() as stack:
        # Only the current exact protected roster and DB-only login are used.
        current = load_plan(open_fd(CONFIG / "plan.json", stack))
        require(spec in (current.control, *current.run))
        policy = read_json(CONFIG / "local.json", stack)
        seal = read_json(CONFIG / "bundle.json", stack, 4_000_000)
        check_local(spec, policy, seal)
        config = _object(
            read_json(CONFIG / "expiry.json", stack),
            "host port database role password_fd marker",
        )
        require(
            config["database"] == spec.database
            and config["role"] == EXPIRY_ROLE
            and config["marker"] == policy["queue_marker"]
            and config["password_fd"] in (None, "expiry-password")
        )
        fd = _role(config["password_fd"], stack)
        config["password_fd"] = fd
        return _run_child(
            spec, stack, config, () if fd is None else (fd,), "expiry-reconcile"
        )


def _run_child(
    spec,
    stack,
    payload,
    fds,
    mode,
    *,
    ticket=None,
    admin=None,
    fence=None,
    records=None,
):
    if mode in _EFFECT_MODES:
        try:
            _check_effect_fence(fence)
        except Exception:
            return "cleanup_unresolved"
    try:
        if admin is not None:
            require(type(admin) is AdminEnvelope and admin.matches(spec))
        if mode in ("prepare-verify", "prepare-run"):
            _verify_handoff(spec, ticket, admin)
    except Exception:
        return "prep_handoff_denied"
    return _launch_child(
        spec,
        stack,
        payload,
        fds,
        mode,
        ticket,
        admin,
        fence,
        **({"records": records} if records else {}),
    )


def _verify_handoff(spec, prep_ticket, admin):
    if spec.marked_stock():
        require(
            admin is None
            and type(prep_ticket) is StockTicket
            and prep_ticket.matches(spec)
        )
        return
    expected = PrepTicket if admin is None else AdminPrepTicket
    require(type(prep_ticket) is expected and prep_ticket.owner is not None)
    if admin is None:
        prep_ticket.encode()
        require(
            prep_ticket.plan == spec.plan_hash()
            and spec.prepare_at.date() <= prep_ticket.day <= spec.due.date()
            and spec.prepare_at < prep_ticket.lease <= spec.due
        )
    else:
        require(
            prep_ticket.matches_spec(spec)
            and (prep_ticket.approval, prep_ticket.settings, prep_ticket.expires)
            == (admin.approval, admin.configuration, admin.expires)
        )


_PARENT_FAILURES = frozenset(
    {
        "cleanup_unresolved",
        "prep_handoff_denied",
        "child_provision_failed",
        "photo_broker_failed",
        "child_launch_failed",
        "child_protocol_failed",
    }
)


def _launch_child(
    spec, stack, payload, fds, mode, prep_ticket, admin, fence, records=None
):
    try:
        return _launch_prepared_child(
            spec,
            stack,
            payload,
            fds,
            mode,
            prep_ticket,
            admin,
            fence,
            **({"records": records} if records else {}),
        )
    except Exception:
        return "child_provision_failed"


def _launch_prepared_child(
    spec, stack, payload, fds, mode, prep_ticket, admin, fence, records=None
):
    require(records is None or mode == "preflight" and admin is None)
    if records:
        try:
            spec_fd = records.record("spec.json", spec.protected_fields())
        except Exception:
            return "preflight_spec_denied"
    else:
        spec_fd = _descriptor(spec.protected_fields(), stack)
    role = pwd.getpwnam(USER)
    require(role.pw_uid != 0 and role.pw_gid != 0)
    photo_parent = photo_child = photo_nonce = directory = None
    if mode == "auth-preflight":
        require(spec.marked_stock() and admin is None and prep_ticket is None)
        _check_effect_fence(fence)
        require(
            datetime.now(UTC)
            < min(spec.due, spec.prepare_at + timedelta(seconds=CLAIM_WINDOW))
        )
    if mode in ("run-once", "auth-preflight") or (
        mode == "prepare-run" and not spec.marked_stock()
    ):
        try:
            cfg = _object(payload["photo"], "path uid dev ino initial")
            require(cfg["initial"] is True)
            owner = pwd.getpwnam("babuuum")
            require(
                cfg["path"] == "/home/babuuum/.config/catruler-private"
                and cfg["uid"] == owner.pw_uid
                and owner.pw_uid not in (0, role.pw_uid)
            )
            directory = _photo_directory(cfg)
            # No directory or token is opened until the exact child asks after readiness.
            photo_nonce = secrets.token_hex(16)
            photo_parent, photo_child = socket.socketpair(
                socket.AF_UNIX, socket.SOCK_SEQPACKET
            )
            stack.callback(photo_parent.close)
            stack.callback(photo_child.close)
            photo_parent.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            photo_parent.settimeout(0.5)
            payload = dict(
                payload,
                photo=dict(
                    broker_fd=photo_child.fileno(), ticket=photo_nonce, initial=True
                ),
            )
            fds = (*fds, photo_child.fileno())
        except Exception:
            return "photo_broker_failed"
    if records:
        try:
            provision_fd = records.record("provision.json", payload)
            records.check()
        except Exception:
            return "preflight_provision_denied"
    else:
        provision_fd = _descriptor(payload, stack)
    argv = [
        str(PYTHON),
        "-s",
        "-B",
        "-m",
        "tools.catruler_queue_run",
        mode,
        "--spec-fd",
        str(spec_fd),
        "--provision-fd",
        str(provision_fd),
    ]
    if admin is not None:
        require(type(admin) is AdminEnvelope and admin.matches(spec))
        admin_fd = _descriptor(admin.payload(), stack)
        argv.extend(("--admin-fd", str(admin_fd)))
        fds = (*fds, admin_fd)
    receipt_parent = receipt_child = None
    if mode in ("prepare-claim", "prepare-verify", "prepare-run"):
        receipt_parent, receipt_child = socket.socketpair(
            socket.AF_UNIX, socket.SOCK_SEQPACKET
        )
        stack.callback(receipt_parent.close)
        stack.callback(receipt_child.close)
        if mode != "prepare-claim":
            try:
                (send_prep_ticket if admin is None else send_admin_prep_ticket)(
                    receipt_parent, prep_ticket
                )
            except Exception:
                return "prep_handoff_denied"
        argv.extend(("--claim-fd", str(receipt_child.fileno())))
        fds = (*fds, receipt_child.fileno())
    stock_channel = None
    if spec.marked_stock() and mode in ("prepare-claim", "prepare-run"):
        require(admin is None and payload["provider"]["billing_fd"] is None)
        parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        stack.callback(parent.close)
        stack.callback(child.close)
        parent.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        parent.settimeout(0.25)
        billing_fd = _role("billing-read", stack) if mode == "prepare-run" else None
        stock_channel = (parent, child, billing_fd, payload["queue_db"], prep_ticket)
        argv.extend(("--stock-authority-fd", str(child.fileno())))
        fds = (*fds, child.fileno())
    inflight = raw = None
    if mode in _EFFECT_MODES:
        try:
            raw = _inflight_record(spec, mode)
            inflight = fence.reserve(raw)
            fence._record_matches(inflight, raw)
        except Exception:
            if inflight is not None:
                os.close(inflight)
            return "cleanup_unresolved"
    diagnostics = None
    if mode == "run-once":
        try:
            diagnostics = open_handoff(stack)
            if diagnostics is not None:
                descriptor = diagnostics.sender.fileno()
                argv.extend(
                    (
                        "--vk-diagnostic-fd",
                        str(descriptor),
                        "--vk-diagnostic-invocation",
                        str(diagnostics.invocation),
                    )
                )
                fds = (*fds, descriptor)
        except Exception:
            diagnostics = None
    try:
        # After entering Popen even an exception is not evidence that no
        # child existed. Keep the durable fence closed in that case.
        return _launch_owned(
            spec,
            photo_parent,
            photo_child,
            photo_nonce,
            directory,
            receipt_parent,
            receipt_child,
            role,
            mode,
            admin,
            argv,
            (spec_fd, provision_fd, *fds),
            fence,
            inflight,
            raw,
            diagnostics=diagnostics,
            **({"stock_channel": stock_channel} if stock_channel is not None else {}),
        )
    except Exception:
        return "cleanup_unresolved" if inflight is not None else "child_protocol_failed"
    finally:
        if inflight is not None:
            os.close(inflight)


def _launch_owned(
    spec,
    photo_parent,
    photo_child,
    photo_nonce,
    directory,
    receipt_parent,
    receipt_child,
    role,
    mode,
    admin,
    argv,
    fds,
    fence,
    inflight,
    raw,
    *,
    diagnostics=None,
    stock_channel=None,
):
    proc = server = authority_thread = None
    authority_stop = threading.Event()
    status = "cleanup_unresolved" if inflight is not None else "child_launch_failed"
    clean = False
    stock_until = None
    if mode == "auth-preflight":
        stock_until = monotonic() + min(
            AUTH_PROCESS_SECONDS,
            max(
                0,
                (
                    min(spec.due, spec.prepare_at + timedelta(seconds=CLAIM_WINDOW))
                    - datetime.now(UTC)
                ).total_seconds(),
            ),
        )
    if stock_channel is not None:
        stock_until = monotonic() + stock_remaining(
            spec, "supervisor", datetime.now(UTC)
        )
    try:
        # Diagnostic-only conservative parent bound. It precedes the stock
        # reader's 135s budget; a failure must retain the original argv.
        try:
            if mode == "run-once" and argv[1:6] == [
                "-s",
                "-B",
                "-m",
                "tools.catruler_queue_run",
                mode,
            ]:
                argv = [
                    *argv,
                    "--vk-diagnostic-parent-deadline-ns",
                    str(monotonic_ns() + 135_000_000_000),
                ]
        except Exception:
            pass
        proc = subprocess.Popen(
            argv,
            cwd=BUNDLE,
            env=_ENV,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            user=role.pw_uid,
            group=role.pw_gid,
            extra_groups=[],
            pass_fds=fds,
            start_new_session=True,
            text=False,
        )
        status = "child_protocol_failed"
        if stock_channel is not None:
            parent, child, billing_fd, queue_db, stock_ticket = stock_channel
            child.close()
            authority_thread = threading.Thread(
                target=_serve_stock_child,
                args=(
                    parent,
                    proc,
                    role,
                    mode,
                    stock_ticket,
                    spec,
                    queue_db,
                    billing_fd,
                    fence,
                    inflight,
                    raw,
                    authority_stop,
                ),
                daemon=True,
            )
            authority_thread.start()
        if diagnostics is not None:
            try:
                diagnostics.sender.close()
            except OSError:
                pass
        if receipt_child is not None:
            receipt_child.close()
        if photo_parent is not None:
            status = "photo_broker_failed"
            photo_child.close()
            server = threading.Thread(
                target=serve_photo,
                args=(
                    photo_parent,
                    (proc.pid, role.pw_uid, role.pw_gid),
                    photo_binding(spec, photo_nonce),
                    (
                        min(
                            spec.deadline,
                            spec.prepare_at + timedelta(seconds=CLAIM_WINDOW),
                        ).timestamp()
                        if mode == "auth-preflight"
                        else spec.deadline.timestamp()
                    ),
                    directory,
                ),
                kwargs={"auth_only": True} if mode == "auth-preflight" else {},
                daemon=True,
            )
            server.start()
        status = "child_protocol_failed"
        status = _read_child_status(
            proc,
            mode=mode,
            **({"absolute_deadline": stock_until} if stock_until is not None else {}),
        )
        if mode == "prepare-claim" and status in (
            "prep_claimed",
            "prep_budget_exhausted",
        ):
            try:
                if stock_channel is not None:
                    received = read_stock_ticket(receipt_parent)
                    require(status == "prep_claimed" and received.matches(spec))
                elif admin is not None:
                    received = read_admin_prep_ticket(receipt_parent)
                    require(status == "prep_claimed" and received.matches_spec(spec))
                else:
                    received = read_prep_ticket(receipt_parent)
                    require(
                        received.plan == spec.plan_hash()
                        and spec.prepare_at.date() <= received.day <= spec.due.date()
                        and (
                            (received.owner is None)
                            == (status == "prep_budget_exhausted")
                        )
                        and (
                            received.lease is None
                            or spec.prepare_at < received.lease <= spec.due
                        )
                    )
                status = received
            except Exception:
                status = "prep_unresolved"
    except Exception:
        pass
    finally:
        if stock_channel is not None:
            authority_stop.set()
            try:
                stock_channel[0].shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if proc is not None:
            clean = _owned_cleanup(proc, photo_parent, server)
        if authority_thread is not None and authority_thread.ident is not None:
            authority_thread.join(timeout=2)
            clean = clean and not authority_thread.is_alive()
    if proc is None:
        return status
    if not clean:
        return "cleanup_unresolved"
    if inflight is not None:
        try:
            fence.clear(inflight, raw)
        except Exception:
            return "cleanup_unresolved"
    if diagnostics is not None and exit_code(mode, status) is not None:
        try:
            diagnostics.forward(spec, (proc.pid, role.pw_uid, role.pw_gid))
        except Exception:
            pass
    return status


def _serve_stock_child(
    sock, proc, role, mode, ticket, spec, raw_db, billing_fd, fence, inflight, raw, stop
):
    from app.publication_queue.deployment_resolver import (
        _check_db,
        _db,
        _engine,
        _secret,
    )
    from app.publication_queue.stock_authority import (
        StockAuthority,
        serve_stock_authority,
    )
    from app.publication_queue.stock_repository import StockRepository

    def stopped():
        return stop.is_set() or _STOP.is_set() or proc.poll() is not None

    def check_host():
        require(
            type(fence) is _EffectFence
            and fence.shared is False
            and raw == _inflight_record(spec, mode)
            and not stopped()
            and stock_remaining(spec, "supervisor", datetime.now(UTC)) > 0
        )
        fence._record_matches(inflight, raw)
        with ExitStack() as fresh:
            policy = read_json(CONFIG / "local.json", fresh)
            require(policy["queue_marker"] == raw_db["marker"])
            check_local(
                spec, policy, read_json(CONFIG / "bundle.json", fresh, 4_000_000)
            )
            plan = load_plan(open_fd(CONFIG / "plan.json", fresh))
            require(spec in (plan.control, *plan.run))
            grant = read_json(CONFIG / "stock-refresh.json", fresh)
            roles = read_json(CONFIG / "roles.json", fresh)
            require(
                roles.get("provider") == "provider"
                and roles.get("billing_evidence")
                == {
                    "mode": MODE,
                    "account": spec.generation_account,
                    "plan_change_controlled": True,
                }
            )
        require(not stopped())
        fence._record_matches(inflight, raw)
        return grant

    async def serve():
        config = _db(raw_db)
        engine = _engine(config)
        try:
            async with engine.connect() as conn:
                await _check_db(conn, config)
                require(
                    (config["database"], config["role"])
                    == (spec.database, spec.db_role)
                )
            authority = StockAuthority(
                StockRepository(engine, spec),
                mode=mode,
                ticket=ticket,
                check_host=check_host,
                read_secret=lambda: _secret(billing_fd),
            )
            await serve_stock_authority(
                sock, (proc.pid, role.pw_uid, role.pw_gid), authority, stopped
            )
        finally:
            await engine.dispose()

    try:
        asyncio.run(serve())
    except Exception:
        pass
    finally:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def _stop_child(proc):
    try:
        if proc.poll() is not None:
            return True
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
        return True
    except Exception:
        try:
            return proc.poll() is not None
        except Exception:
            return False


def _owned_cleanup(proc, photo, server):
    broker_stopped = process_reaped = pipe_closed = False
    try:
        if photo is not None:
            try:
                photo.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        try:
            if server is not None and server.ident is not None:
                server.join(timeout=2)
                broker_stopped = not server.is_alive()
            else:
                broker_stopped = True
        except Exception:
            pass
    finally:
        try:
            process_reaped = _stop_child(proc)
        finally:
            try:
                proc.stdout.close()
                pipe_closed = True
            except Exception:
                pass
    return broker_stopped and process_reaped and pipe_closed


def child_status(proc, *, mode="run-once", stop=_STOP, budget=135):
    """Standalone probe owns its process; supervisor uses the read-only parser."""
    try:
        return _read_child_status(proc, mode=mode, stop=stop, budget=budget)
    finally:
        _stop_child(proc)


def _read_child_status(
    proc, *, mode="run-once", stop=_STOP, budget=135, absolute_deadline=None
):
    deadline = monotonic() + budget if absolute_deadline is None else absolute_deadline
    output = bytearray()
    fd = proc.stdout.fileno()
    os.set_blocking(fd, False)
    with selectors.DefaultSelector() as selector:
        selector.register(fd, selectors.EVENT_READ)
        while not stop.is_set() and monotonic() < deadline:
            if not selector.select(max(0, min(0.25, deadline - monotonic()))):
                continue
            try:
                chunk = os.read(fd, _MAX_TOKEN_BYTES + 1 - len(output))
            except BlockingIOError:
                continue
            if chunk:
                output.extend(chunk)
                if len(output) > _MAX_TOKEN_BYTES:
                    return "child_unresolved"
                continue
            # EOF is not proof of normal exit. Require exact exit status
            # after the single complete record and within total budget.
            while not stop.is_set() and monotonic() < deadline:
                code = proc.poll()
                if code is not None:
                    return decode_status(mode, output, code)
                stop.wait(max(0, min(0.05, deadline - monotonic())))
            break
    return "interrupted"


def active(plan, now):
    for spec in plan.run or (plan.control,):
        if spec.prepare_at <= now < spec.deadline:
            return spec
    return None


def serve(clock=lambda: datetime.now(UTC), *, preflight=False):
    if preflight:
        # The standalone advisory check must not create even a runtime lock.
        with ExitStack() as plan_stack:
            plan = load_plan(open_fd(CONFIG / "plan.json", plan_stack))
            spec = (plan.run or (plan.control,))[0]
            status = run_tick(spec, preflight=True, standalone=True)
            print(status, flush=True)
            return int(status != "preflight_ok")
    # Held for process lifetime, not reacquired for a child or from an assertion.
    with ExitStack() as stack:
        lock = os.open(
            protected_path(STATE / "supervisor.lock"),
            os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW,
            0o600,
        )
        stack.callback(os.close, lock)
        info = os.fstat(lock)
        require(
            info.st_mode == (stat.S_IFREG | 0o600)
            and info.st_uid == 0
            and info.st_nlink == 1
        )
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan = load_plan(open_fd(CONFIG / "plan.json", stack))
        admin_control = False
        if not plan.control.marked_stock():
            try:
                (CONFIG / "admin-prep.json").lstat()
            except FileNotFoundError:
                pass
            else:
                require(not plan.run)
                admin_control = (
                    _admin_scope(
                        plan.control, read_json(CONFIG / "roles.json", stack), stack
                    )
                    is not None
                )
        done = set()
        last = None
        settled, cursor = set(), None
        exhausted_days = set()
        try:
            with _effect_fence():
                pass
        except Exception:
            print("cleanup_unresolved", flush=True)
            return _HALT
        while not _STOP.is_set():
            at = clock()
            spec = active(plan, at)
            if spec is not None and spec.occurrence not in done:
                try:
                    with _effect_fence() as fence:
                        try:
                            status = run_tick(spec, fence=fence)
                        except Exception:
                            status = "not_admitted"
                except Exception:
                    status = "cleanup_unresolved"
                if status == "cleanup_unresolved":
                    print("cleanup_unresolved", flush=True)
                    return _HALT
                if type(status) is PrepTicket and status.owner is None:
                    budget_key = (spec.occurrence, status.day)
                    if budget_key not in exhausted_days:
                        print(
                            f"{spec.due.isoformat()} prep_budget_exhausted", flush=True
                        )
                        exhausted_days.add(budget_key)
                    status = None
                if status is None:
                    _STOP.wait(SLEEP)
                    continue
                if status in _TERMINAL:
                    done.add(spec.occurrence)
                if status in _NEGATIVE_PUBLICATION:
                    settled.add(spec.occurrence)
                if admin_control and status == "confirmed":
                    print(f"{spec.due.isoformat()} confirmed", flush=True)
                    return 0
                if admin_control and status not in ("ready", "standby"):
                    done.add(spec.occurrence)
                observation = (spec.occurrence, status)
                if observation != last:
                    print(f"{spec.due.isoformat()} {status}", flush=True)
                    last = observation
                if admin_control and status in _NEGATIVE_PUBLICATION:
                    return _HALT
            elif spec is None:
                expired = [
                    row
                    for row in (plan.control, *plan.run)
                    if row.deadline <= at and row.occurrence not in settled
                ]
                if expired:
                    keys = [(row.due, row.occurrence) for row in expired]
                    follow = next(
                        (
                            i
                            for i, key in enumerate(keys)
                            if cursor is None or key > cursor
                        ),
                        0,
                    )
                    chosen = expired[follow]
                    cursor = keys[follow]
                    try:
                        if admin_control:
                            with _effect_fence() as fence:
                                fence.vacant()
                                with ExitStack() as proof_stack:
                                    current_roles = read_json(
                                        CONFIG / "roles.json", proof_stack
                                    )
                                    current_admin = _admin_scope(
                                        chosen, current_roles, proof_stack
                                    )
                                    require(current_admin is not None)
                                    proof = _readonly_control_confirmation(
                                        chosen, current_admin, current_roles, fence
                                    )
                                    if proof == "confirmed":
                                        print(
                                            f"{chosen.due.isoformat()} confirmed",
                                            flush=True,
                                        )
                                        return 0
                                status = (
                                    proof
                                    if proof in _NEGATIVE_PUBLICATION
                                    else run_expired(chosen)
                                )
                                fence.vacant()
                        else:
                            status = run_expired(chosen)
                    except Exception:
                        status = (
                            "cleanup_unresolved"
                            if admin_control
                            else "expiry_unresolved"
                        )
                    if status == "cleanup_unresolved":
                        print("cleanup_unresolved", flush=True)
                        return _HALT
                    if status in EXPIRY_OK:
                        settled.add(chosen.occurrence)
                    if admin_control:
                        if status not in EXPIRY_OK and status not in (
                            *_NEGATIVE_PUBLICATION,
                            "expiry_not_admitted",
                            "expiry_deferred",
                            "expiry_unresolved",
                            "not_admitted",
                            "child_unresolved",
                        ):
                            status = "expiry_unresolved"
                        print(f"{chosen.due.isoformat()} {status}", flush=True)
                        # One exact DB-only terminal attempt. Unknown expiry is
                        # not authority to loop, start another control or resend.
                        return _HALT
                    observation = (chosen.occurrence, status)
                    if observation != last:
                        print(f"{chosen.due.isoformat()} {status}", flush=True)
                        last = observation
            _STOP.wait(SLEEP)


def main():
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preflight", action="store_true")
    args = parser.parse_args()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: _STOP.set())
    try:
        require(os.geteuid() == 0)
        return serve(preflight=args.preflight) or 0
    except Exception:
        print("supervisor_not_admitted", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
