"""One protected cbf Admin02 admission over the verified local DBA transport."""

import argparse
import hashlib
import json
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from app.publication_queue.deployment_resolver import _pairs, read_protected_fd
from app.publication_queue.runtime import require
from tools.catruler_queue_install import load_plan
from tools.catruler_queue_retire_admin02 import attest
from tools.catruler_queue_retirement_dba_local import (
    CMD_IN as CMD_IN,
)
from tools.catruler_queue_retirement_dba_local import (
    CONTAINER_NAME as CONTAINER_NAME,
)
from tools.catruler_queue_retirement_dba_local import (
    DOCKER as DOCKER,
)
from tools.catruler_queue_retirement_dba_local import (
    DOCKER_HOST as DOCKER_HOST,
)
from tools.catruler_queue_retirement_dba_local import (
    FLOW,
    MAX_HEX,
    ProcessUncontainedError,
    _bounded,
    _config_stamp,
    _remote,
    _snapshot,
    _socket_stamp,
    descriptor,
    protected,
)
from tools.catruler_queue_retirement_dba_local import (
    PSQL as PSQL,
)

SQL_DIR = Path(__file__).resolve().parents[1] / "deploy/catruler-queue/admin-prep"
SQL_DIGESTS = {
    "stage": "57d32304921a937528eb71194a20a8496f41112d6e090a7ce90d110b06c5c1cf",
    "read": "854b3f484bcfcd32af7b24eb96440e323d47daa99b32f57d6c65277fd1598193",
}

CAPSULE_FIELDS = frozenset(
    {
        "target",
        "due",
        "plan",
        "occurrence",
        "approval",
        "owner",
        "claim",
        "scheduled",
        "marker_sha",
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
    p = SQL_DIR / f"admin02-retirement-local-{mode}.sql"
    filesz = p.stat().st_size
    require(0 < filesz <= 8192)
    raw = p.read_bytes()
    require(len(raw) == filesz and hashlib.sha256(raw).hexdigest() == SQL_DIGESTS[mode])
    return raw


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


def topology_digest(topology):
    return hashlib.sha256(
        json.dumps(
            topology, sort_keys=True, ensure_ascii=True, separators=(",", ":")
        ).encode("ascii")
    ).hexdigest()


def run(fds):
    original = protected(fds)
    plan_fd, attestation_fd, topology_fd = fds
    topology = descriptor(read_protected_fd(topology_fd, 2048))
    plan = load_plan(plan_fd)
    require(not plan.run)
    params = attest(
        read_protected_fd(attestation_fd, 8192), plan.control, datetime.now(UTC)
    )
    require(params["dba_identity_sha"] == topology_digest(topology))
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
