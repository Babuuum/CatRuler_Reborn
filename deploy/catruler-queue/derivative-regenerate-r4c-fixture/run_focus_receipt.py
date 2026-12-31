"""Private foreground durable receipt, one synthetic positive case only."""

import hashlib
import importlib.util
import json
import os
import re
import stat
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

D = Path(__file__).resolve().parent
REPO = D.parents[2]
PARENT = REPO.parent
spec = importlib.util.spec_from_file_location("full_receipt", D / "run_receipt.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
RUNNER_SHA = "2af06126a26b85de3a211cf6009f8385c3b92b864bf9bd139f9e5c8b70b486ee"
FIXTURE_SHA = "fed64c9065c89661140ae809b7ab861a2f70dfcf9d4f70f5afc736996e91fde6"
BASE_SHA = "d36dec4cf33c2644f466cad83cdd9e9749f54a7dba1e07a0bebd13e7eaae2000"
FULL_SHA = "38c6a5a1836093fc85bca0116596aaa76fa19367f85a9176c03cad2575a5a5c6"
FOCUS_MARKERS = {
    "E01_ACTUAL_PRIOR_B2_MOCK_READY_BEFORE_R4C_DDL",
    "E01_PRIOR_B2_NAMESPACE_EXACT_RAW_COUNTER_RESTORED",
    "C01_GOLDEN_STOCK_OK",
    "R4C_FOCUS_EXACT_OWNER_MARKER_AND_ACL",
    "R4C_FOCUS_ONE_DEBIT_FIVE_MOCK_GENERATION_READY",
    "R4C_FOCUS_EXACT_POSITIVE_INDEPENDENT_WALL_READ_NO_REPLAY",
}
RESULTS = {
    "confirmed",
    "confirmed_unverified",
    "accepted_unverified",
    "not_admitted",
    "upload_unknown",
    "unknown",
    "idle",
    "save_intent_unresolved",
    "temp_observed/save_unconfirmed",
    "no_known_receipt",
    "other",
}
STATES = {
    "pending",
    "preparing",
    "ready",
    "uploading",
    "intent",
    "accepted",
    "confirmed",
    "upload_unknown",
    "unknown",
    "missed",
    "prep_unknown",
}
PHASES = {
    "acquire",
    "_before_role",
    "_current_evidence",
    "_bind_fields",
    "_bind",
    "reserve",
    "reconcile_save",
    "finish",
    "known",
    "identity_read_ticket",
    "record_identity",
    "finish_identity_unknown",
    "gate_wire",
    "mock_handler",
    "publish",
}
FILES = set(base.TRACE_PATHS.values()) | {
    "test_r4c_focus.py",
    "run_focus.py",
    "vk_worker.py",
    "poster.py",
}
FUNCTIONS = base.TRACE_FUNCTIONS | {
    "diagnostic_publish",
    "call",
    "first_publish",
    "__call__",
    "_publish_scoped",
    "send_once",
    "handle_async_request",
    "_temp_once",
    "role_secret",
    "publish_regeneration_r4c",
    "wrap",
}
EXCEPTIONS = base.TRACE_EXCEPTIONS | {
    "ReadTimeout",
    "ConnectTimeout",
    "AmbiguousColumnError",
    "other",
}
SQLSTATES = base.SQLSTATES | {"42702", "42703", "42883", "42P01", "42804"}
base.TRACE_PATHS |= {
    str(D / "test_r4c_focus.py"): "test_r4c_focus.py",
    str(D / "run_focus.py"): "run_focus.py",
}
base.TRACE_FUNCTIONS |= FUNCTIONS


def diagnosis(v):
    required = {
        "scope",
        "expected",
        "result",
        "state",
        "factory_count",
        "roles",
        "wire_counts",
        "census",
        "phases",
        "exceptions",
    }
    if (
        type(v) not in (dict,)
        or set(v) != required
        or v["scope"] != "exact"
        or v["expected"] != "confirmed"
    ):
        return None
    if (
        not base.enum(v["result"], RESULTS)
        or not base.enum(v["state"], STATES)
        or not base.integer(v["factory_count"], 0, 100)
    ):
        return None
    if (
        type(v["roles"]) not in (list,)
        or len(v["roles"]) > 8
        or not all(
            base.enum(x, {"reader", "community", "photo", "provider"})
            for x in v["roles"]
        )
    ):
        return None
    counts = v["wire_counts"]
    if (
        type(counts) not in (dict,)
        or set(counts) != {"grant", "upload", "save", "wall", "read"}
        or not all(base.integer(x, 0, 12) for x in counts.values())
    ):
        return None
    if (
        type(v["census"]) not in (list,)
        or len(v["census"]) != 9
        or not all(base.integer(x, 0, 30) for x in v["census"])
    ):
        return None
    if (
        type(v["phases"]) not in (list,)
        or len(v["phases"]) > 48
        or not all(base.enum(x, PHASES) for x in v["phases"])
    ):
        return None
    if type(v["exceptions"]) not in (list,) or len(v["exceptions"]) > 8:
        return None
    errors = []
    for x in v["exceptions"]:
        if type(x) not in (dict,) or set(x) != {
            "phase",
            "exception_type",
            "file",
            "function",
            "line",
            "sqlstate",
        }:
            return None
        if not base.enum(x["phase"], PHASES) or not base.enum(
            x["exception_type"], EXCEPTIONS
        ):
            return None
        # Drop unrecognized source functions rather than echo arbitrary text.
        e = {"phase": x["phase"], "exception_type": x["exception_type"]}
        if (
            base.enum(x["file"], FILES)
            and base.enum(x["function"], FUNCTIONS)
            and base.integer(x["line"], 1, 10000)
        ):
            e.update({k: x[k] for k in ("file", "function", "line")})
        else:
            e.update({"file": None, "function": None, "line": None})
        e["sqlstate"] = (
            x["sqlstate"] if base.enum(x["sqlstate"], SQLSTATES | {None}) else None
        )
        errors.append(e)
    return v | {"exceptions": errors}


def filter_line(raw):
    if len(raw) > base.MAX_LINE or not raw.endswith(b"\n"):
        return None
    try:
        s = raw[:-1].decode("ascii")
    except UnicodeDecodeError:
        return None
    if s in FOCUS_MARKERS:
        return {"marker": s}
    try:
        d = json.loads(s, object_pairs_hook=base.unique)
    except (ValueError, RecursionError):
        return None
    if type(d) not in (dict,):
        return None
    if set(d) == {"R4C_FOCUS_SEND_DIAGNOSTIC"}:
        value = diagnosis(d["R4C_FOCUS_SEND_DIAGNOSTIC"])
        return {"send_diagnostic": value} if value is not None else None
    if (
        d.get("R4C_FOCUS"),
        d.get("candidate_access"),
        d.get("production_access"),
        d.get("activation"),
        d.get("active_send"),
        d.get("cleanup"),
        d.get("r4c_raw_catalog_sha256"),
        d.get("r4c_worker_catalog_sha256"),
    ) == (
        "LOCAL_SYNTHETIC_MOCK_ONLY",
        "OWNED_LOCAL_SYNTHETIC_ONLY",
        "NONE",
        "NOT_RUN",
        "NOT_RUN",
        "PROVEN",
        base.RAW,
        base.OVERLAY,
    ):
        return {
            "focus_complete": "LOCAL_SYNTHETIC_MOCK_ONLY",
            "raw": base.RAW,
            "overlay": base.OVERLAY,
        }
    obj = base.filter_line(raw)
    if obj is not None and not set(obj) & {
        "marker",
        "scope_complete",
        "cohort_send",
        "cohort_prepared",
        "cohort_capacity_hold",
        "send_hold",
    }:
        return obj
    return None


def valid(obj):
    if type(obj) not in (dict,):
        return False
    if set(obj) == {"marker"}:
        return base.enum(obj["marker"], FOCUS_MARKERS)
    if set(obj) == {"send_diagnostic"}:
        return (
            diagnosis(obj["send_diagnostic"]) == obj["send_diagnostic"]
            and obj["send_diagnostic"] is not None
        )
    if obj == {
        "focus_complete": "LOCAL_SYNTHETIC_MOCK_ONLY",
        "raw": base.RAW,
        "overlay": base.OVERLAY,
    }:
        return True
    return base.valid_projection(obj) and not set(obj) & {
        "marker",
        "scope_complete",
        "cohort_send",
        "cohort_prepared",
        "cohort_capacity_hold",
        "send_hold",
    }


def pass_evidence(records, rc, truncated):
    if rc != 0 or truncated or any(not valid(x) for x in records):
        return False
    if sorted(x["marker"] for x in records if "marker" in x) != sorted(FOCUS_MARKERS):
        return False
    if {x["gates"] for x in records if "gates" in x} != {
        "synthetic_inspect_gates",
        "synthetic_resource_gates",
    }:
        return False
    if any("source_trace" in x or "preparation_hold" in x for x in records):
        return False
    if (
        sum(x.get("cleanup_observed") is True for x in records) != 1
        or sum(x.get("catalog_parity") == base.OVERLAY for x in records) != 1
        or sum(x.get("focus_complete") == "LOCAL_SYNTHETIC_MOCK_ONLY" for x in records)
        != 1
    ):
        return False
    p = [x["preparation"] for x in records if "preparation" in x]
    if (
        len(p) != 1
        or p[0]["scope"] != "exact"
        or p[0]["status"]
        != {
            "claim": "prep_claimed",
            "verify": "prep_claim_current",
            "prepare": "prepared",
        }
        or p[0]["mock_handler_count"] != 5
    ):
        return False
    result = [x["send_diagnostic"] for x in records if "send_diagnostic" in x]
    if len(result) != 1:
        return False
    x = result[0]
    return (
        x["result"] == "confirmed"
        and x["state"] == "confirmed"
        and x["wire_counts"]
        == {"grant": 4, "upload": 4, "save": 4, "wall": 1, "read": 1}
        and x["roles"] == ["reader", "community", "photo"]
        and x["factory_count"] > 0
        and not x["exceptions"]
        and x["census"] == [1, 1, 4, 9, 2, 1, 5, 1, 1]
    )


class FocusReceipt(base.Receipt):
    def __init__(self, fd):
        super().__init__(fd)
        self.records = []

    def record(self, obj):
        if len(self.records) >= base.MAX_PROGRESS:
            self.truncated = True
            return
        self.records.append(obj)
        self.write(obj)

    def finish(self, rc):
        result = {
            "terminal": True,
            "child_rc": rc,
            "cleanup": (
                "PROVEN"
                if sum(x.get("cleanup_observed") is True for x in self.records) == 1
                else "UNKNOWN"
            ),
            "functional": (
                "FOCUS_SYNTHETIC_PASS"
                if pass_evidence(self.records, rc, self.truncated)
                else "HOLD"
            ),
            "truncated": self.truncated,
            "production": "NOT_RUN",
            "full_suite": "NOT_RUN",
        }
        self.write(result, final=True)
        self.closed = True
        return result


def header(nonce):
    return {
        "receipt_id": nonce,
        "runner_sha": RUNNER_SHA,
        "fixture_sha": FIXTURE_SHA,
        "full_fixture_sha": FULL_SHA,
        "receipt_helper_sha": BASE_SHA,
        "started_utc": datetime.now(UTC).isoformat(),
    }


def summary(raw, nonce):
    unknown = {
        "receipt_id": nonce,
        "functional": "UNKNOWN",
        "cleanup": "UNKNOWN",
        "full_suite": "NOT_RUN",
    }
    if len(raw) > base.MAX_BYTES or not re.fullmatch("[0-9a-f]{32}", nonce):
        return unknown
    try:
        pieces = raw.splitlines(keepends=True)
        records = [
            json.loads(x.decode("ascii"), object_pairs_hook=base.unique)
            for x in pieces
            if x.endswith(b"\n")
        ]
    except (ValueError, UnicodeDecodeError, RecursionError):
        return unknown
    if (
        not records
        or len(records) > base.MAX_PROGRESS + 1
        or type(records[0]) not in (dict,)
    ):
        return unknown
    h = records[0]
    want = header(nonce)
    if (
        set(h) != set(want)
        or any(h[k] != want[k] for k in want if k != "started_utc")
        or not base.stamp(h["started_utc"])
    ):
        return unknown
    rows = []
    term = []
    for i, x in enumerate(records[1:], 1):
        if type(x) not in (dict,):
            return unknown
        if x.get("terminal") is True:
            term.append((i, x))
        elif valid(x):
            rows.append(x)
        else:
            return unknown
    out = unknown | {
        "markers": sorted(x["marker"] for x in rows if "marker" in x),
        "send_diagnostic": next(
            (x["send_diagnostic"] for x in rows if "send_diagnostic" in x), None
        ),
        "source_traces": [x["source_trace"] for x in rows if "source_trace" in x][-8:],
    }
    if len(term) != 1 or term[0][0] != len(records) - 1 or not raw.endswith(b"\n"):
        return out
    t = term[0][1]
    if (
        set(t)
        != {
            "terminal",
            "child_rc",
            "cleanup",
            "functional",
            "truncated",
            "production",
            "full_suite",
        }
        or not base.integer(t["child_rc"], -255, 255)
        or type(t["truncated"]) not in (bool,)
        or t["production"] != "NOT_RUN"
        or t["full_suite"] != "NOT_RUN"
    ):
        return out
    expected = (
        "FOCUS_SYNTHETIC_PASS"
        if pass_evidence(rows, t["child_rc"], t["truncated"])
        else "HOLD"
    )
    cleanup = (
        "PROVEN"
        if sum(x.get("cleanup_observed") is True for x in rows) == 1
        else "UNKNOWN"
    )
    if t["functional"] != expected or t["cleanup"] != cleanup:
        return out
    return out | {
        "child_rc": t["child_rc"],
        "functional": expected,
        "cleanup": cleanup,
        "truncated": t["truncated"],
    }


def drain(child, r):
    failed = False
    trace = base.TraceCursor()
    for line in base.lines(child.stdout):
        if failed:
            continue
        try:
            obj = filter_line(line)
            if obj is None:
                obj = trace.observe(line)
            if obj is not None:
                r.record(obj)
                base.emit(obj)
        except Exception:
            failed = True
    return child.wait(), failed


def secure_dir(fd):
    s = os.fstat(fd)
    if (
        not stat.S_ISDIR(s.st_mode)
        or s.st_uid != os.geteuid()
        or stat.S_IMODE(s.st_mode) != 0o700
    ):
        raise SystemExit("PRIVATE_DIRECTORY_REQUIRED")


def secure_file(fd):
    s = os.fstat(fd)
    if (
        not stat.S_ISREG(s.st_mode)
        or s.st_uid != os.geteuid()
        or stat.S_IMODE(s.st_mode) != 0o600
        or s.st_nlink != 1
    ):
        raise SystemExit("PRIVATE_FILE_REQUIRED")
    return s


def main():
    if (
        os.geteuid() == 0
        or PARENT != Path("/var/tmp/catruler-reuse-r1-local.fujm0lvm")
        or REPO.name != "source"
    ):
        raise SystemExit(2)
    pd = os.open(PARENT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        secure_dir(pd)
        if (
            len(sys.argv) == 3
            and sys.argv[1] == "status"
            and re.fullmatch("[0-9a-f]{32}", sys.argv[2])
        ):
            nonce = sys.argv[2]
            dd = os.open(
                "receipt-r4c-focus-" + nonce,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                dir_fd=pd,
            )
            try:
                secure_dir(dd)
                fd = os.open(
                    "receipt.jsonl",
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                    dir_fd=dd,
                )
                try:
                    s = secure_file(fd)
                    if s.st_size > base.MAX_BYTES:
                        raise SystemExit("RECEIPT_CAP")
                    raw = b""
                    while len(raw) <= base.MAX_BYTES:
                        chunk = os.read(fd, min(16384, base.MAX_BYTES + 1 - len(raw)))
                        if not chunk:
                            break
                        raw += chunk
                    base.emit(summary(raw, nonce))
                finally:
                    os.close(fd)
            finally:
                os.close(dd)
            return
        if sys.argv[1:] != ["focused"]:
            raise SystemExit(2)
        for name, want in (
            ("run_focus.py", RUNNER_SHA),
            ("test_r4c_focus.py", FIXTURE_SHA),
            ("run_receipt.py", BASE_SHA),
            ("test_r4c.py", FULL_SHA),
        ):
            p = D / name
            if p.is_symlink() or hashlib.sha256(p.read_bytes()).hexdigest() != want:
                raise SystemExit("EXACT_FOCUS_SOURCE_REQUIRED")
        nonce = uuid4().hex
        dirname = "receipt-r4c-focus-" + nonce
        os.mkdir(dirname, mode=0o700, dir_fd=pd)
        os.fsync(pd)
        dd = os.open(dirname, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=pd)
        try:
            secure_dir(dd)
            fd = os.open(
                "receipt.jsonl",
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_APPEND,
                0o600,
                dir_fd=dd,
            )
            try:
                secure_file(fd)
                os.fsync(dd)
                r = FocusReceipt(fd)
                h = header(nonce)
                r.write(h)
                base.emit({"receipt": dirname, "started": h})
                with subprocess.Popen(
                    [sys.executable, "-I", "-B", str(D / "run_focus.py"), "focused"],
                    cwd=REPO,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                ) as child:
                    rc, failed = drain(child, r)
                if failed:
                    base.emit(
                        {
                            "functional": "UNKNOWN",
                            "cleanup": "UNKNOWN",
                            "child_rc": rc,
                            "receipt_failed": True,
                        }
                    )
                    raise SystemExit(1)
                try:
                    result = r.finish(rc)
                except Exception:
                    base.emit(
                        {
                            "functional": "UNKNOWN",
                            "cleanup": "UNKNOWN",
                            "child_rc": rc,
                            "receipt_failed": True,
                        }
                    )
                    raise SystemExit(1) from None
                base.emit(result)
                raise SystemExit(
                    0 if result["functional"] == "FOCUS_SYNTHETIC_PASS" else 1
                )
            finally:
                os.close(fd)
        finally:
            os.close(dd)
    finally:
        os.close(pd)


if __name__ == "__main__":
    main()
