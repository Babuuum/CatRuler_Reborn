"""One fixed CatRuler diagnostic lane; not a release or generic traceback reporter."""

import builtins
import hashlib
import os
import re
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from types import CodeType

FIXTURE = "f6_tests/test_generation_quarantine.py"
FUNCTION = "test_durable_sanitized_generation_failure_receipt"
FOCAL = f"{FIXTURE}::{FUNCTION}[lost_reserve_ack]"
BLOB = "f045f2bf3e997d01178a6ba8eb5c507970836d71"
SOURCES = {
    "parent": (
        "16d9ffaf8cc95e8696faa9e2b9b0f33f38c64e9e",
        "2c04521ffbf3dbab9f7ea33547979de06e04d012",
    ),
    "B": (
        "b1ba03c86480e9d5347d830bc5b4df834acd2716",
        "a0a7b0ce9368e00914f37be18ca4b1d3e939fd90",
    ),
}
CHECKPOINTS = {
    **dict.fromkeys(range(374, 382), "reserve_stub_setup"),
    382: "worker_status",
    **dict.fromkeys(range(383, 391), "diagnostic_query_or_cardinality"),
    400: "diagnostic_tuple",
    401: "wire_count",
    **dict.fromkeys(range(402, 407), "reservation"),
    407: "second_tick",
    408: "wire_count",
    **dict.fromkeys(range(409, 412), "privacy"),
}
_PHASES = {"setup": "setup", "call": "call", "teardown": "teardown"}
_CATEGORIES = {
    "reserve_stub_setup",
    "worker_status",
    "diagnostic_query_or_cardinality",
    "diagnostic_tuple",
    "wire_count",
    "reservation",
    "second_tick",
    "privacy",
    "unknown",
}
_PREFIX = "F6_DIAG_V2"
_CAP = 16


def seal_output():
    # Keep pytest's own configured FD/capsys capture semantics; never restore
    # raw fds even during shutdown/atexit. The dedicated process exits next.
    with open(os.devnull, "wb") as sink:
        output = os.fdopen(os.dup(1), "w", encoding="ascii", buffering=1)
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
    return output


def emit(output, value):
    print(f"{_PREFIX} {value}", file=output, flush=True)


def _identity(st):
    return (
        st.st_dev,
        st.st_ino,
        st.st_mode,
        st.st_uid,
        st.st_nlink,
        st.st_size,
        st.st_mtime_ns,
        st.st_ctime_ns,
    )


def fixture_blob(root):
    path = root / FIXTURE
    if root.resolve(strict=True) != root or path.resolve(strict=True) != path:
        raise ValueError("fixture identity")
    named = path.lstat()
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as handle:
        fd = os.fstat(handle.fileno())
        if not (
            stat.S_ISREG(fd.st_mode)
            and fd.st_nlink == 1
            and 0 < fd.st_size <= 96_000
            and _identity(fd) == _identity(named)
        ):
            raise ValueError("fixture identity")
        raw = handle.read(96_001)
        if (
            len(raw) != fd.st_size
            or _identity(os.fstat(handle.fileno())) != _identity(fd)
            or _identity(path.lstat()) != _identity(fd)
        ):
            raise ValueError("fixture identity")
    return hashlib.sha1(f"blob {len(raw)}\0".encode() + raw).hexdigest()


def checkpoint(approved, tb, exception_type, sql_classes):
    """Match the actual loaded code object, never textual path/class strings."""
    if approved is None:
        return "unknown", "unknown"
    entries = [e for e in tb if e.frame.code.raw is approved]
    if len(entries) != 1:
        return "unknown", "unknown"
    where = CHECKPOINTS.get(entries[0].lineno + 1, "unknown")
    if where == "unknown":
        return where, "unknown"
    if where == "diagnostic_query_or_cardinality":
        reason = next(
            (name for cls, name in sql_classes if exception_type is cls), "unknown"
        )
    else:
        reason = "assertion" if exception_type is builtins.AssertionError else "unknown"
    return where, reason


def run(args, plugins, output, root):
    """Sealed process only. Caller enforces exact census and native result."""
    import pytest
    from sqlalchemy.exc import MultipleResultsFound, NoResultFound

    sql_classes = (
        (NoResultFound, "no_result"),
        (MultipleResultsFound, "multiple_results"),
    )

    class Reporter:
        approved = None
        problem = False
        count = 0

        def note(self, phase, outcome, point="unknown", reason="unknown"):
            self.count += 1
            if self.count <= _CAP:
                emit(
                    output,
                    f"event phase={phase} outcome={outcome} point={point} class={reason}",
                )
            elif self.count == _CAP + 1:
                emit(output, "truncated")
                self.problem = True

        def pytest_collection_finish(self, session):
            try:
                focal = [item for item in session.items if item.nodeid == FOCAL]
                if len(focal) != 1 or fixture_blob(root) != BLOB:
                    raise ValueError("fixture identity")
                item = focal[0]
                origin = str(root / FIXTURE)
                if (
                    item.module.__file__ != origin
                    or item.module.__spec__.origin != origin
                    or item.obj is not vars(item.module).get(FUNCTION)
                    or item.obj.__code__.co_filename != origin
                ):
                    raise ValueError("fixture identity")
                candidates = [
                    v
                    for v in item.obj.__code__.co_consts
                    if type(v) is CodeType
                    and v.co_name == "check"
                    and v.co_firstlineno == 338
                    and v.co_filename == origin
                ]
                if len(candidates) != 1:
                    raise ValueError("fixture identity")
                self.approved = candidates[0]
            except Exception:
                self.problem = True
                self.note("collection", "identity")
                pytest.exit("", returncode=4)

        def pytest_collectreport(self, report):
            if report.failed or report.skipped:
                self.note("collection", "failed" if report.failed else "skip")

        def pytest_internalerror(self, excrepr, excinfo):
            self.problem = True
            self.note("internal", "failed")

        @pytest.hookimpl(hookwrapper=True, tryfirst=True)
        def pytest_runtest_makereport(self, item, call):
            hook = yield
            report = hook.get_result()
            if report.passed and not hasattr(report, "wasxfail"):
                return
            phase = _PHASES.get(report.when, "unknown")
            if hasattr(report, "wasxfail"):
                outcome = "xpass" if report.passed else "xfail"
            elif report.failed:
                outcome = "failed"
            elif report.skipped:
                outcome = "skip"
            else:
                outcome = "unknown"
            info = call.excinfo
            point, reason = "unknown", "unknown"
            if item.nodeid == FOCAL and phase == "call" and info is not None:
                point, reason = checkpoint(
                    self.approved, info.traceback, info.type, sql_classes
                )
            self.note(phase, outcome, point, reason)

    reporter = Reporter()
    emit(output, "start")
    try:
        # Application assertions remain rewritten by pytest as in normal CI.
        # Only the terminal renderer is turned off.
        safe_args = [
            "-p",
            "no:terminal",
            *[a for a in args if a not in ("-q", "--tb=no")],
        ]
        status = pytest.main(safe_args, plugins=[*plugins, reporter])
    except BaseException:
        return 3, False
    if type(status) not in (int, pytest.ExitCode) or not 0 <= int(status) <= 5:
        return 3, False
    return int(status), bool(reporter.approved is not None and not reporter.problem)


def _git(root, *args):
    return (
        subprocess.check_output(
            ["git", "-C", str(root), *args], stderr=subprocess.DEVNULL, timeout=5
        )
        .decode("ascii")
        .strip()
    )


def source_identity(root, label):
    sha, tree = SOURCES[label]
    if (
        _git(root, "rev-parse", "HEAD") != sha
        or _git(root, "rev-parse", "HEAD^{tree}") != tree
        or _git(root, "status", "--porcelain", "--untracked-files=all")
        or _git(root, "rev-parse", f"HEAD:{FIXTURE}") != BLOB
        or fixture_blob(root) != BLOB
    ):
        raise ValueError("source mismatch")
    return sha, tree


def _safe_result(raw, native_rc, expected, image):
    if len(raw) > 8192 or not raw.endswith(b"\n") or b"\r" in raw:
        return None
    try:
        lines = raw.decode("ascii").splitlines()
    except UnicodeDecodeError:
        return None
    match = (
        re.fullmatch(
            rf"{_PREFIX} pg image=([a-f0-9]{{64}}) cid=([a-f0-9]{{64}})", lines[0]
        )
        if lines
        else None
    )
    if (
        not match
        or match[1] != image
        or len(lines) < 3
        or lines[1] != f"{_PREFIX} start"
    ):
        return None
    events = []
    for line in lines[2:-1]:
        event = re.fullmatch(
            rf"{_PREFIX} event phase=(setup|call|teardown|collection|internal|unknown) outcome=(failed|skip|xfail|xpass|unknown|identity) point=([a-z_]+) class=(assertion|no_result|multiple_results|unknown)",
            line,
        )
        if not event or event[3] not in _CATEGORIES or len(events) >= _CAP:
            return None
        events.append(line)
    tail = re.fullmatch(
        rf"{_PREFIX} final pytest_rc=([0-5]) shell_rc=([0-5]) census=(pass|fail) count=(0|1|284) identity=(ok|unknown)",
        lines[-1],
    )
    if not tail or tail[5] != "ok" or native_rc != int(tail[2]):
        return None
    raw_rc, count = int(tail[1]), int(tail[4])
    if int(tail[2]) != (raw_rc or int(tail[3] != "pass")):
        return None
    if (tail[3] == "pass") != (native_rc == 0 and count == expected and not events):
        return None
    return match[2], events, lines[-1]


def run_matched(runner, roots, image, digest):
    if not re.fullmatch(r"[a-f0-9]{64}", image) or not re.fullmatch(
        r"sha256:[a-f0-9]{64}", digest
    ):
        return 1
    try:
        if roots["parent"] == roots["B"] or sys.version_info[:2] != (3, 13):
            return 1
        emit(
            sys.stdout,
            f"environment python={sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro} args=runtime-durable seed=0",
        )
        for label, root in roots.items():
            sha, tree = source_identity(root, label)
            emit(
                sys.stdout, f"source label={label} sha={sha} tree={tree} fixture={BLOB}"
            )
        emit(sys.stdout, f"image id={image} digest={digest}")
        seen = set()
        parent_ok = False
        for label, scope in (("parent", "target"), ("B", "target"), ("B", "full")):
            root = roots[label]
            source_identity(root, label)
            with tempfile.TemporaryFile() as sealed_raw:
                p = subprocess.run(
                    [
                        "bash",
                        str(runner),
                        "--runtime-durable",
                        "--diagnostic",
                        label,
                        scope,
                    ],
                    env=os.environ
                    | {
                        "FR6_DIAG_SOURCE": str(root),
                        "FR6_DIAG_IMAGE": image,
                        "FR6_DIAG_DIGEST": digest,
                    },
                    stdout=sealed_raw,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
                sealed_raw.seek(0)
                data = sealed_raw.read(8193)
            source_identity(root, label)
            result = _safe_result(
                data, p.returncode, 1 if scope == "target" else 284, image
            )
            if result is None or result[0] in seen:
                emit(sys.stdout, f"lane label={label} scope={scope} outcome=unknown")
                if label == "parent":
                    # Preserve B targeted evidence even if the control receipt
                    # is invalid; the full B gate can then never run.
                    parent_ok = False
                    continue
                return (
                    128 - p.returncode
                    if -127 <= p.returncode < 0
                    else p.returncode if 0 < p.returncode <= 255 else 1
                )
            seen.add(result[0])
            emit(
                sys.stdout,
                f"lane label={label} scope={scope} cid={result[0]} rc={p.returncode}",
            )
            for event in result[1]:
                print(event, flush=True)
            print(result[2], flush=True)
            if label == "parent":
                parent_ok = True
            elif p.returncode or not parent_ok:
                return p.returncode or 1
        return 0
    except Exception:
        emit(sys.stdout, "lane outcome=unknown")
        return 1


if __name__ == "__main__":
    if len(sys.argv) != 6:
        raise SystemExit(1)
    runner, parent, candidate, image, digest = sys.argv[1:]
    raise SystemExit(
        run_matched(
            Path(runner), {"parent": Path(parent), "B": Path(candidate)}, image, digest
        )
    )
