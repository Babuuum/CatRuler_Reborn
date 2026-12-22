"""One exact protected DBA admission over the existing local PostgreSQL socket."""

import argparse
import hashlib
import json
import os
import re
import selectors
import stat
import subprocess
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from app.publication_queue.deployment_resolver import _pairs, read_protected_fd
from app.publication_queue.runtime import require
from tools.catruler_queue_install import load_plan
from tools.catruler_queue_retire_admin_unstarted import attest

CONTAINER_NAME = "catruler-pilot-private-v1-db"
DOCKER = "/usr/bin/docker"
DOCKER_SOCKET = Path("/var/run/docker.sock")
DOCKER_HOST = "unix:///var/run/docker.sock"
PSQL = "/usr/local/bin/psql"
PROCESS_GRACE = 0.35
SOCKET_DIR = "/var/run/postgresql"
DB = "catruler_queue"
SAFE_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C"}
CMD_IN = (
    'test -n "$POSTGRES_USER" && test ! -L /var/run/postgresql/.s.PGSQL.5432 '
    "&& test -S /var/run/postgresql/.s.PGSQL.5432 && "
    f"test ! -L {PSQL} && test -f {PSQL} && test -x {PSQL} && "
    "exec /usr/bin/env -i PATH=/usr/bin:/bin LANG=C "
    f"{PSQL} -X -w -q -At -v ON_ERROR_STOP=1 "
    '-h /var/run/postgresql -p 5432 --dbname=catruler_queue -U "$POSTGRES_USER"'
)
FMT = "{{.Id}} {{.Image}} {{.Name}} {{.State.Running}}"
HEX = re.compile(r"[0-9a-f]{64}")
ROLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
MAX_HEX = 8192
MAX_RESULT = 256
SQL_DIR = Path(__file__).resolve().parents[1] / "deploy/catruler-queue/admin-prep"
SQL_DIGESTS = {
    "stage": "9b3474256581a4558a717fe33ea8b5d1cde81b34d0f64da9522e316200896553",
    "read": "89442f8fe3d5ae5dd00963ee4959044904d6d814488b8579502a7571c9e37edd",
}
FLOW = {
    "stage": (b"admission_staged\n", b"admission_not_staged\n"),
    "read": (b"admission_present\n", b"admission_not_found\n"),
}


def protected(fds):
    require(os.geteuid() == 0 and len(set(fds)) == len(fds))
    stats = tuple(os.fstat(fd) for fd in fds)
    require(len({(v.st_dev, v.st_ino) for v in stats}) == len(fds))
    require(all(v.st_mode == (stat.S_IFREG | 0o600) and v.st_uid == 0 for v in stats))
    for fd in fds:
        os.set_inheritable(fd, False)
    return stats


def _snapshot(v):
    return (
        v.st_dev,
        v.st_ino,
        v.st_uid,
        v.st_mode,
        v.st_nlink,
        v.st_size,
        v.st_ctime_ns,
        v.st_mtime_ns,
    )


def descriptor(raw):
    d = json.loads(raw, object_pairs_hook=_pairs)
    require(
        type(d) in (dict,)
        and set(d)
        == {
            "version",
            "container_id",
            "image_id",
            "role",
            "owner_oid",
            "marker",
            "daemon_sha256",
        }
    )
    require(type(d["version"]) in (int,) and d["version"] == 1)
    require(
        type(d["container_id"]) in (str,)
        and HEX.fullmatch(d["container_id"]) is not None
    )
    require(
        type(d["daemon_sha256"]) in (str,)
        and HEX.fullmatch(d["daemon_sha256"]) is not None
    )
    require(
        type(d["image_id"]) in (str,)
        and d["image_id"].startswith("sha256:")
        and HEX.fullmatch(d["image_id"][7:]) is not None
    )
    require(
        type(d["role"]) in (str,)
        and ROLE.fullmatch(d["role"]) is not None
        and d["role"] != "catruler_queue_admin"
    )
    require(type(d["owner_oid"]) in (int,) and 1 <= d["owner_oid"] <= 4294967295)
    require(
        type(d["marker"]) in (str,)
        and re.fullmatch(r"[a-zA-Z0-9_.:-]{1,128}", d["marker"]) is not None
    )
    return d


CAPSULE_FIELDS = frozenset(
    {
        "target",
        "due",
        "plan",
        "occurrence",
        "approval",
        "owner",
        "claim",
        "lease",
        "audit",
        "config",
        "attestation",
        "dba_identity_sha",
        "quiescence",
        "authority_expires",
    }
)
TOPOLOGY_BINDINGS = ("role", "owner_oid", "marker")


def _capsule_data(capsule, topology):
    require(type(capsule) in (bytes,) and len(capsule) <= MAX_HEX + 14)
    match = re.fullmatch(rb"\\set capsule ((?:[0-9a-f]{2})+)\n", capsule)
    require(match is not None)
    raw = bytes.fromhex(match.group(1).decode("ascii"))
    data = json.loads(raw.decode("ascii"), object_pairs_hook=_pairs)
    require(
        type(data) in (dict,) and set(data) == CAPSULE_FIELDS | set(TOPOLOGY_BINDINGS)
    )
    require(
        all(
            type(data[k]) in (type(topology[k]),) and data[k] == topology[k]
            for k in TOPOLOGY_BINDINGS
        )
    )
    require(all(type(data[k]) in (str,) for k in CAPSULE_FIELDS))
    require(
        json.dumps(
            data, sort_keys=True, ensure_ascii=True, separators=(",", ":")
        ).encode("ascii")
        == raw
    )


def frame(params, topology):
    def canonical(v):
        if type(v) is UUID:
            return str(v)
        if type(v) is datetime and v.tzinfo is UTC:
            return v.isoformat(timespec="microseconds").replace("+00:00", "Z")
        if type(v) in (str, int):
            return v
        raise ValueError("invalid capsule type")

    require(type(params) in (dict,) and set(params) == CAPSULE_FIELDS)
    data = params | {k: topology[k] for k in TOPOLOGY_BINDINGS}
    decoded = json.dumps(
        {k: canonical(v) for k, v in data.items()},
        sort_keys=True,
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode("ascii")
    encoded = decoded.hex().encode("ascii")
    require(
        0 < len(encoded) <= MAX_HEX
        and len(encoded) % 2 == 0
        and re.fullmatch(rb"[0-9a-f]+", encoded) is not None
    )
    return b"\\set capsule " + encoded + b"\n"


def _sql(mode):
    p = SQL_DIR / f"retirement-local-{mode}.sql"
    filesz = p.stat().st_size
    require(0 < filesz <= 8192)
    raw = p.read_bytes()
    require(len(raw) == filesz and hashlib.sha256(raw).hexdigest() == SQL_DIGESTS[mode])
    return raw


class ProcessUncontainedError(RuntimeError):
    """The local executor did not provide bounded positive teardown."""


def _stop(proc):
    try:
        if proc.poll() is not None:
            return True
        proc.terminate()
        proc.wait(timeout=PROCESS_GRACE)
        return True
    except (subprocess.TimeoutExpired, OSError):
        pass
    try:
        proc.kill()
        proc.wait(timeout=PROCESS_GRACE)
        return True
    except (subprocess.TimeoutExpired, OSError):
        return False


def _bounded(argv, data=b"", *, seconds=10, cap=MAX_RESULT):
    """Explicit local-child ownership, with no implicit or unbounded wait."""
    selector = selectors.DefaultSelector()
    proc = None
    finished = False
    streams = []
    try:
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=SAFE_ENV,
            close_fds=True,
            start_new_session=True,
        )
        streams.extend((proc.stdout, proc.stdin))
        for stream, event in zip(
            streams, (selectors.EVENT_READ, selectors.EVENT_WRITE), strict=True
        ):
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, event)
        end = time.monotonic() + seconds
        result = bytearray()
        remaining = memoryview(data)
        while selector.get_map():
            require(time.monotonic() < end)
            for key, event in selector.select(max(0, end - time.monotonic())):
                if event == selectors.EVENT_WRITE:
                    if remaining:
                        try:
                            remaining = remaining[os.write(key.fd, remaining) :]
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            remaining = remaining[len(remaining) :]
                    if not remaining:
                        selector.unregister(key.fileobj)
                        key.fileobj.close()
                else:
                    try:
                        chunk = os.read(key.fd, cap + 1 - len(result))
                    except BlockingIOError:
                        continue
                    if chunk:
                        result.extend(chunk)
                        require(len(result) <= cap)
                    else:
                        selector.unregister(key.fileobj)
        rc = proc.wait(timeout=max(0, end - time.monotonic()))
        finished = True
        return rc, bytes(result)
    finally:
        clean = True
        try:
            selector.close()
        except BaseException:
            clean = False
        for stream in streams:
            try:
                if not stream.closed:
                    stream.close()
            except BaseException:
                clean = False
        if proc is not None and not finished:
            try:
                if not _stop(proc):
                    clean = False
            except BaseException:
                clean = False
        if not clean:
            raise ProcessUncontainedError("local_process_uncontained") from None


def _socket_stamp():
    require(DOCKER_SOCKET.resolve(strict=True) == Path("/run/docker.sock"))
    info = DOCKER_SOCKET.lstat()
    require(
        stat.S_ISSOCK(info.st_mode)
        and info.st_uid == 0
        and stat.S_IMODE(info.st_mode) == 0o660
    )
    binary = Path(DOCKER).lstat()
    require(
        stat.S_ISREG(binary.st_mode)
        and binary.st_uid == 0
        and binary.st_nlink == 1
        and stat.S_IMODE(binary.st_mode) == 0o755
    )
    return _snapshot(info), _snapshot(binary)


def _config_stamp(config):
    info = config.lstat()
    require(
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == 0
        and stat.S_IMODE(info.st_mode) == 0o700
    )
    require(not any(config.iterdir()))
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_uid, info.st_mode


def _remote(topology, runner, config, socket_guard, config_guard):
    socket = socket_guard()
    config_id = config_guard(config)
    prefix = (DOCKER, "--config", str(config), "--host", DOCKER_HOST)
    rc, ident = runner((*prefix, "info", "--format", "{{.ID}}"))
    require(
        rc == 0
        and re.fullmatch(rb"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\n", ident)
        is not None
    )
    require(hashlib.sha256(ident).hexdigest() == topology["daemon_sha256"])
    container = topology["container_id"]
    rc, actual = runner(
        (*prefix, "inspect", "--type", "container", "--format", FMT, container)
    )
    expected = f"{container} {topology['image_id']} /{CONTAINER_NAME} true\n".encode(
        "ascii"
    )
    require(rc == 0 and actual == expected)
    require(socket_guard() == socket and config_guard(config) == config_id)
    return (
        (*prefix, "exec", "-i", container, "/bin/sh", "-ec", CMD_IN),
        socket,
        config_id,
    )


def execute_once(
    topology,
    capsule,
    runner,
    *,
    config,
    socket_guard=_socket_stamp,
    config_guard=_config_stamp,
):
    stage, read = _sql("stage"), _sql("read")
    _capsule_data(capsule, topology)
    leader, socket, config_id = _remote(
        topology, runner, config, socket_guard, config_guard
    )
    try:
        require(socket_guard() == socket and config_guard(config) == config_id)
    except Exception:
        return "admission_unknown"
    try:
        rc, result = runner(leader, capsule + stage)
        if rc == 0 and result in FLOW["stage"]:
            return result.decode("ascii").strip()
    except ProcessUncontainedError:
        return "admission_unknown"
    except Exception:
        pass
    # Known local teardown is not a statement about daemon-side psql.
    # A missing readback cannot establish that an earlier dispatch did not happen.
    try:
        require(socket_guard() == socket and config_guard(config) == config_id)
        observer, second_socket, second_config = _remote(
            topology, runner, config, socket_guard, config_guard
        )
        require((observer, second_socket, second_config) == (leader, socket, config_id))
        require(socket_guard() == socket and config_guard(config) == config_id)
        rc, result = runner(observer, capsule + read)
        if rc == 0 and result == FLOW["read"][0]:
            return "admission_present"
    except Exception:
        pass
    return "admission_unknown"


def run(fds):
    original = protected(fds)
    plan_fd, attestation_fd, topology_fd = fds
    topology = descriptor(read_protected_fd(topology_fd, 2048))
    plan = load_plan(plan_fd)
    require(not plan.run)
    params = attest(
        read_protected_fd(attestation_fd, 8192), plan.control, datetime.now(UTC)
    )
    require(
        tuple(map(_snapshot, original)) == tuple(_snapshot(os.fstat(fd)) for fd in fds)
    )
    temp = Path(tempfile.mkdtemp(prefix="catruler-dba-docker-", dir="/run"))
    try:
        return execute_once(topology, frame(params, topology), _bounded, config=temp)
    finally:
        try:
            temp.rmdir()
        except OSError:
            # Never recursively remove an unexpected tree and never say that
            # no admission exists solely because postflight cleanup failed.
            raise ProcessUncontainedError("local_config_cleanup_unconfirmed") from None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("plan-fd", "attestation-fd", "topology-fd"):
        parser.add_argument(f"--{name}", type=int, required=True)
    spec = parser.parse_args()
    try:
        status = run((spec.plan_fd, spec.attestation_fd, spec.topology_fd))
    except ProcessUncontainedError:
        status = "admission_unknown"
    except Exception:
        status = "admission_not_admitted"
    print(status)
    return 0 if status in ("admission_staged", "admission_present") else 1


if __name__ == "__main__":
    raise SystemExit(main())
