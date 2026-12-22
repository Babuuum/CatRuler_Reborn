"""Fixed foreground CatRuler supervisor; the publication child is unprivileged."""

import fcntl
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
from contextlib import ExitStack
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path, PurePosixPath
from time import monotonic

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
    binding as photo_binding,
)
from app.publication_queue.photo_broker import (
    serve as serve_photo,
)
from app.publication_queue.runtime import require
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
_TERMINAL = frozenset(
    {
        "confirmed",
        "child_unresolved",
        "interrupted",
        "closed",
        "no_catchup",
        "unknown",
        "upload_unknown",
        "save_intent_unresolved",
        "temp_observed/save_unconfirmed",
        "prep_unresolved",
        "admin_prep_blocked",
        "free_cap_exhausted",
        "accepted_unverified",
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


def bundle_identity(spec, seal):
    _object(seal, "source image files")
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
        p.relative_to(BUNDLE).as_posix()
        for root in ("app", "tools")
        for p in (BUNDLE / root).rglob("*.py")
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
        path = protected_path(BUNDLE / relative)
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
    spec, stack, now, *, preflight=False, role_record=None, billing_admitted=False
):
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

    if preflight:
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
        record["community_key_fd"] = None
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
    if fallback:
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


def _state_identity(fd):
    anchor = os.fstat(fd)
    current = BILLING_STATE.lstat()
    require(
        anchor.st_uid == current.st_uid == 0
        and anchor.st_mode == current.st_mode == (stat.S_IFDIR | 0o700)
        and (anchor.st_dev, anchor.st_ino) == (current.st_dev, current.st_ino)
    )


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
    if envelope.plan != spec.plan_hash():
        return None
    plan = load_plan(open_fd(CONFIG / "plan.json", stack))
    require(
        not plan.run
        and plan.control == spec
        and envelope.matches(spec)
        and envelope.configuration == role_configuration_digest(role_record)
    )
    return envelope


def run_tick(spec, *, preflight=False):
    with ExitStack() as stack:
        role_record = read_json(CONFIG / "roles.json", stack)
        now = datetime.now(UTC)
        admin = None if preflight else _admin_scope(spec, role_record, stack)

        def spawn(*args, **kwargs):
            if admin is not None and args[-1] in (
                "prepare-preflight",
                "prepare-claim",
                "prepare-verify",
                "prepare-run",
                "run-once",
            ):
                kwargs["admin"] = admin
            return _run_child(*args, **kwargs)

        billing = not preflight and (
            isinstance(role_record, dict)
            and "billing_evidence" in role_record
            and spec.prepare_at <= now < spec.due
        )
        before_due = not preflight and spec.prepare_at <= now < spec.due
        ticket = None
        if before_due:
            # Even an ambiguous pre-existing Billing receipt blocks reconsideration.
            try:
                marker_absent = _billing_marker_absent(spec)
            except Exception:
                return "prep_unresolved"
            with ExitStack() as queue_only:
                payload, fds = _provision(
                    spec, queue_only, now, preflight=True, role_record=role_record
                )
                if not marker_absent:
                    # An existing marker never authorizes another claim, but a
                    # READY occurrence must still take its independent due path.
                    status = spawn(spec, queue_only, payload, fds, "prepare-preflight")
                    return "standby" if status == "standby" else "billing_blocked"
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
                if (
                    spawn(
                        spec, queue_only, payload, fds, "prepare-verify", ticket=ticket
                    )
                    != "prep_claim_current"
                ):
                    return "prep_unresolved"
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
                return "billing_blocked"
        payload, fds = _provision(
            spec,
            stack,
            now,
            preflight=preflight,
            role_record=role_record,
            billing_admitted=billing,
        )
        if ticket is not None:
            return spawn(spec, stack, payload, fds, "prepare-run", ticket=ticket)
        status = spawn(
            spec, stack, payload, fds, "preflight" if preflight else "run-once"
        )
        if status != "confirmed" or preflight:
            return status
        with ExitStack() as queue_only:
            payload, fds = _provision(
                spec,
                queue_only,
                datetime.now(UTC),
                preflight=True,
                role_record=role_record,
            )
            proof = spawn(spec, queue_only, payload, fds, "publication-proof")
        return "confirmed" if proof == "confirmed" else "child_unresolved"


def run_expired(spec):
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


def _run_child(spec, stack, payload, fds, mode, *, ticket=None, admin=None):
    spec_fd = _descriptor(vars(spec), stack)
    role = pwd.getpwnam(USER)
    require(role.pw_uid != 0 and role.pw_gid != 0)
    photo_parent = photo_child = None
    if mode in ("run-once", "prepare-run"):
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
        ticket = secrets.token_hex(16)
        photo_parent, photo_child = socket.socketpair(
            socket.AF_UNIX, socket.SOCK_SEQPACKET
        )
        stack.callback(photo_parent.close)
        stack.callback(photo_child.close)
        photo_parent.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        photo_parent.settimeout(0.5)
        payload = dict(
            payload,
            photo=dict(broker_fd=photo_child.fileno(), ticket=ticket, initial=True),
        )
        fds = (*fds, photo_child.fileno())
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
            expected = PrepTicket if admin is None else AdminPrepTicket
            require(type(ticket) is expected and ticket.owner is not None)
            (send_prep_ticket if admin is None else send_admin_prep_ticket)(
                receipt_parent, ticket
            )
        argv.extend(("--claim-fd", str(receipt_child.fileno())))
        fds = (*fds, receipt_child.fileno())
    with subprocess.Popen(
        argv,
        cwd=BUNDLE,
        env=_ENV,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        user=role.pw_uid,
        group=role.pw_gid,
        extra_groups=[],
        pass_fds=(spec_fd, provision_fd, *fds),
        start_new_session=True,
        text=False,
    ) as proc:
        if receipt_child is not None:
            receipt_child.close()
        if photo_parent is None:
            status = child_status(proc, mode=mode)
            if mode != "prepare-claim" or status not in (
                "prep_claimed",
                "prep_budget_exhausted",
            ):
                return status
            try:
                if admin is not None:
                    received = read_admin_prep_ticket(receipt_parent)
                    require(status == "prep_claimed" and received.matches_spec(spec))
                    return received
                received = read_prep_ticket(receipt_parent)
                require(
                    received.plan == spec.plan_hash()
                    and spec.prepare_at.date() <= received.day <= spec.due.date()
                    and (
                        (received.owner is None) == (status == "prep_budget_exhausted")
                    )
                    and (
                        received.lease is None
                        or spec.prepare_at < received.lease <= spec.due
                    )
                )
            except Exception:
                return "prep_unresolved"
            return received
        photo_child.close()
        server = threading.Thread(
            target=serve_photo,
            args=(
                photo_parent,
                (proc.pid, role.pw_uid, role.pw_gid),
                photo_binding(spec, ticket),
                spec.deadline.timestamp(),
                directory,
            ),
            daemon=True,
        )
        server.start()
        try:
            return child_status(proc, mode=mode)
        finally:
            try:
                photo_parent.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            server.join(timeout=2)


def _stop_child(proc):
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3)


def child_status(proc, *, mode="run-once", stop=_STOP, budget=135):
    deadline = monotonic() + budget
    output = bytearray()
    fd = proc.stdout.fileno()
    os.set_blocking(fd, False)
    try:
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
    finally:
        _stop_child(proc)


def active(plan, now):
    for spec in plan.run or (plan.control,):
        if spec.prepare_at <= now < spec.deadline:
            return spec
    return None


def serve(clock=lambda: datetime.now(UTC), *, preflight=False):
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
        done = set()
        last = None
        settled, cursor = set(), None
        exhausted_days = set()
        if preflight:
            spec = (plan.run or (plan.control,))[0]
            status = run_tick(spec, preflight=True)
            print(status, flush=True)
            return int(status != "preflight_ok")
        while not _STOP.is_set():
            at = clock()
            spec = active(plan, at)
            if spec is not None and spec.occurrence not in done:
                try:
                    status = run_tick(spec)
                except Exception:
                    status = "not_admitted"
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
                observation = (spec.occurrence, status)
                if observation != last:
                    print(f"{spec.due.isoformat()} {status}", flush=True)
                    last = observation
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
                        status = run_expired(chosen)
                    except Exception:
                        status = "expiry_unresolved"
                    if status in EXPIRY_OK:
                        settled.add(chosen.occurrence)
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
