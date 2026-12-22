"""One fixed CatRuler diagnostic lane; not a release or generic traceback reporter."""

import builtins
import hashlib
import json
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
_PREFIX = "F6_DIAG_V3"
_CAP = 16
_COUNT = {"parent": 258, "B": 284}
_ALIAS = re.compile(r"T[0-9]{3}")
_MAP = Path(__file__).with_name("f6_runtime_ci_maps.json")
_MAP_SHA256 = "5eaea31afc485452c5cb53b4104dd4ae8bebba70da08075887a99693887e5fee"


def _pairs(pairs):
    results = dict(pairs)
    if len(results) != len(pairs):
        raise ValueError("map identity")
    return results


def load_map(label):
    with _MAP.open("rb") as handle:
        raw = handle.read(160_001)
    if len(raw) > 160_000 or hashlib.sha256(raw).hexdigest() != _MAP_SHA256:
        raise ValueError("map identity")
    maps = json.loads(raw, object_pairs_hook=_pairs)
    if set(maps) != set(_COUNT):
        raise ValueError("map identity")
    known_aliases, known_identities = {}, {}
    for key, entry in maps.items():
        if set(entry) != {"files", "cases"}:
            raise ValueError("map identity")
        files, cases = entry["files"], entry["cases"]
        if len(cases) != _COUNT[key] or len(cases) != len(dict(cases)):
            raise ValueError("map identity")
        if not all(
            re.fullmatch(r"f6_tests/test_[a-z0-9_]+\.py", path)
            and re.fullmatch(r"[a-f0-9]{40}", blob)
            for path, blob in files.items()
        ) or set(files) != {node.partition("::")[0] for node, _ in cases}:
            raise ValueError("map identity")
        for node, alias in cases:
            if (
                not _ALIAS.fullmatch(alias)
                or alias == "T000"
                or not 0 < len(node) <= 256
            ):
                raise ValueError("map identity")
            identity = node, files[node.partition("::")[0]]
            if (
                known_aliases.setdefault(alias, identity) != identity
                or known_identities.setdefault(identity, alias) != alias
            ):
                raise ValueError("map identity")
    return maps[label]


def expected_count(label):
    return _COUNT[label]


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
    return tracked_blob(root, FIXTURE)


def tracked_blob(root, name):
    path = root / name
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


def run(args, plugins, output, root, label):
    """Sealed process only. Caller enforces exact census and native result."""
    import pytest
    from sqlalchemy.exc import MultipleResultsFound, NoResultFound

    sql_classes = (
        (NoResultFound, "no_result"),
        (MultipleResultsFound, "multiple_results"),
    )

    classes = (
        (builtins.AssertionError, "assertion"),
        (builtins.TimeoutError, "timeout"),
        *sql_classes,
    )
    approved_map = load_map(label)
    approved_nodes = [node for node, _ in approved_map["cases"]]
    aliases = dict(approved_map["cases"])

    class Reporter:
        approved = None
        problem = False
        count = 0

        audited = False

        def note(self, phase, outcome, point="unknown", reason="unknown", alias="T000"):
            self.count += 1
            if self.count <= _CAP:
                emit(
                    output,
                    f"event alias={alias} phase={phase} outcome={outcome} point={point} class={reason}",
                )
            elif self.count == _CAP + 1:
                emit(output, "truncated")
                self.problem = True

        def pytest_collection_finish(self, session):
            try:
                if [item.nodeid for item in session.items] != approved_nodes:
                    raise ValueError("collection identity")
                for item in session.items:
                    path = root / item.nodeid.partition("::")[0]
                    if item.path != path or item.module.__file__ != str(path):
                        raise ValueError("collection identity")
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
                self.audited = True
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
            alias = aliases.get(item.nodeid, "T000") if self.audited else "T000"
            if info is not None:
                reason = next(
                    (name for cls, name in classes if info.type is cls), "unknown"
                )
                if item.nodeid == FOCAL and phase == "call":
                    point, _ = checkpoint(
                        self.approved, info.traceback, info.type, sql_classes
                    )
            self.note(phase, outcome, point, reason, alias)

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
    for path, blob in load_map(label)["files"].items():
        if (
            _git(root, "rev-parse", f"HEAD:{path}") != blob
            or tracked_blob(root, path) != blob
        ):
            raise ValueError("map source mismatch")
    return sha, tree


def _safe_result(raw, native_rc, expected, image, aliases):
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
    seen_case_phase = set()
    for line in lines[2:-1]:
        event = re.fullmatch(
            rf"{_PREFIX} event alias=(T[0-9]{{3}}) phase=(setup|call|teardown|collection|internal|unknown) outcome=(failed|skip|xfail|xpass|unknown|identity) point=([a-z_]+) class=(assertion|timeout|no_result|multiple_results|unknown)",
            line,
        )
        if (
            not event
            or event[4] not in _CATEGORIES
            or len(events) >= _CAP
            or (event[2] in _PHASES and event[1] not in aliases)
            or (event[2] not in _PHASES and event[1] != "T000")
        ):
            return None
        pair = event[1], event[2]
        if pair in seen_case_phase:
            return None
        seen_case_phase.add(pair)
        events.append(line)
    tail = re.fullmatch(
        rf"{_PREFIX} final pytest_rc=([0-5]) shell_rc=([0-5]) census=(pass|fail) count=(0|258|284) identity=(ok|unknown)",
        lines[-1],
    )
    if not tail or tail[5] != "ok" or native_rc != int(tail[2]):
        return None
    raw_rc, count = int(tail[1]), int(tail[4])
    if count != expected:
        return None
    if int(tail[2]) != (raw_rc or int(tail[3] != "pass")):
        return None
    if (tail[3] == "pass") != (native_rc == 0 and count == expected and not events):
        return None
    if tail[3] == "fail" and not events:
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
        emit(sys.stdout, f"image id={image} digest={digest}")
        seen = set()
        failed = 0
        for label in ("parent", "B"):
            root = roots[label]
            try:
                sha, tree = source_identity(root, label)
                emit(
                    sys.stdout,
                    f"source label={label} sha={sha} tree={tree} fixture={BLOB}",
                )
                aliases = {alias for _, alias in load_map(label)["cases"]}
                with tempfile.TemporaryFile() as sealed_raw:
                    p = subprocess.run(
                        [
                            "bash",
                            str(runner),
                            "--runtime-durable",
                            "--diagnostic",
                            label,
                            "full",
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
                result = _safe_result(data, p.returncode, _COUNT[label], image, aliases)
                native_rc = (
                    128 - p.returncode if -127 <= p.returncode < 0 else p.returncode
                )
                if result is None or result[0] in seen:
                    bounded_rc = native_rc if 0 <= native_rc <= 255 else 1
                    emit(
                        sys.stdout,
                        f"lane label={label} scope=full outcome=unknown rc={bounded_rc}",
                    )
                    failed = failed or bounded_rc or 1
                    continue
                seen.add(result[0])
                emit(
                    sys.stdout,
                    f"lane label={label} scope=full cid={result[0]} rc={native_rc}",
                )
                for event in result[1]:
                    print(event, flush=True)
                print(result[2], flush=True)
                failed = failed or native_rc
            except Exception:
                emit(sys.stdout, f"lane label={label} scope=full outcome=unknown")
                failed = failed or 1
        return failed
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
