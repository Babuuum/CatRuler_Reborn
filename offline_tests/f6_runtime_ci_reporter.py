"""One fixed CatRuler stage and prior-exception diagnostic lane; not a release or generic traceback reporter."""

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
from types import CodeType, FunctionType, ModuleType

FIXTURE = "f6_tests/test_generation_quarantine.py"
FUNCTION = "test_durable_sanitized_generation_failure_receipt"
FOCAL = f"{FIXTURE}::{FUNCTION}[lost_reserve_ack]"
BLOB = "f045f2bf3e997d01178a6ba8eb5c507970836d71"
VK_HELPER = "f6_tests/test_vk_durable.py"
GEN_HELPER = "f6_tests/test_generation_pg.py"
STAGE_BLOBS = {
    FIXTURE: BLOB,
    VK_HELPER: "48e6bef803c685cd8da878527bc24765e7faed77",
    GEN_HELPER: "1e99523f57637d2c806fee3c80c1ab1475b5e17f",
}
PIN_DIGEST = "sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93"
PIN_PYTHON = (3, 13, 18)
_CHECK_CHAIN = (
    BaseException.__traceback__,
    BaseException.__cause__,
    BaseException.__context__,
    BaseException.__suppress_context__,
)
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
    361: "generation_setup",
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
_SCENARIO_SPANS = (
    (129, 179, "connect_identity"),
    (180, 186, "schema_setup"),
    (187, 188, "seed"),
    (189, 189, "scenario_invoke"),
    (190, 198, "postcondition"),
    (201, 204, "schema_cleanup"),
    (207, 208, "dispose"),
)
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
    "wrapper",
    "generation_setup",
    *[row[2] for row in _SCENARIO_SPANS],
}
_CLASSES = {
    "assertion",
    "timeout",
    "runtime",
    "os",
    "no_result",
    "multiple_results",
    "sqlalchemy_dbapi",
    "sqlalchemy_connection",
    "asyncpg_connection",
    "asyncpg_postgres",
    "unknown",
}
_PREFIX = "F6_DIAG_V4"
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


def _module_origin(module, path):
    return (
        type(module) is ModuleType
        and vars(module).get("__file__") == str(path)
        and vars(module).get("__spec__") is not None
        and vars(module)["__spec__"].origin == str(path)
    )


def _owner_function(value, module, name, first, path):
    if (
        type(value) is not FunctionType
        or value.__globals__ is not vars(module)
        or value.__name__ != name
        or value.__code__.co_firstlineno != first
        or value.__code__.co_filename != str(path)
    ):
        raise ValueError("fixture graph")
    return value.__code__


def _nested(code, name, first):
    members = [
        c
        for c in code.co_consts
        if type(c) is CodeType
        and c.co_name == name
        and c.co_firstlineno == first
        and c.co_filename == code.co_filename
    ]
    if len(members) != 1:
        raise ValueError("fixture graph")
    return members[0]


def verified_graph(root, item):
    """Learn only real imported code from independently blob-verified owners."""
    for name, blob in STAGE_BLOBS.items():
        if tracked_blob(root, name) != blob:
            raise ValueError("fixture blobs")
    q = item.module
    vk = sys.modules.get("f6_tests.test_vk_durable")
    gen = sys.modules.get("f6_tests.test_generation_pg")
    for module, name in ((q, FIXTURE), (vk, VK_HELPER), (gen, GEN_HELPER)):
        if not _module_origin(module, root / name):
            raise ValueError("fixture origin")
    q_scope, vk_scope, gen_scope = vars(q), vars(vk), vars(gen)
    if (
        item.obj is not q_scope.get(FUNCTION)
        or q_scope.get("scenario") is not vk_scope.get("scenario")
        or q_scope.get("setup") is not gen_scope.get("setup")
        or gen_scope.get("scenario") is not vk_scope.get("scenario")
    ):
        raise ValueError("fixture alias")
    outer = _owner_function(item.obj, q, FUNCTION, 323, root / FIXTURE)
    scenario = _owner_function(
        vk_scope.get("scenario"), vk, "scenario", 128, root / VK_HELPER
    )
    setup = _owner_function(gen_scope.get("setup"), gen, "setup", 26, root / GEN_HELPER)
    fixture = vk_scope.get("Fixture")
    if type(fixture) is not type or fixture.__module__ != vk.__name__:
        raise ValueError("fixture graph")
    seed = _owner_function(vars(fixture).get("seed"), vk, "seed", 234, root / VK_HELPER)
    return {
        "outer": outer,
        "check": _nested(outer, "check", 338),
        "scenario": scenario,
        "verify": _nested(scenario, "verify_connection", 150),
        "seed": seed,
        "setup": setup,
    }


def point(graph, frames):
    # Frames are native traceback identities, nearest verified owner wins.
    if not graph:
        return "unknown"
    scenario, check = graph.get("scenario"), graph.get("check")
    for index in range(len(frames) - 1, -1, -1):
        code, line = frames[index]
        prior = frames[:index]
        if code is check:
            return CHECKPOINTS.get(line, "unknown")
        if code is graph.get("outer"):
            return "wrapper" if line == 413 else "unknown"
        if code is graph.get("setup"):
            return (
                "generation_setup"
                if 27 <= line <= 63 and any(c is check and n == 361 for c, n in prior)
                else "unknown"
            )
        if code is graph.get("seed"):
            return (
                "seed"
                if 235 <= line <= 254
                and any(c is scenario and n == 188 for c, n in prior)
                else "unknown"
            )
        if code is graph.get("verify"):
            if 151 <= line <= 171:
                for parent, here in reversed(prior):
                    if parent is scenario:
                        return {178: "connect_identity", 203: "schema_cleanup"}.get(
                            here, "unknown"
                        )
            return "unknown"
        if code is scenario:
            return next(
                (name for lo, hi, name in _SCENARIO_SPANS if lo <= line <= hi),
                "unknown",
            )
    return "unknown"


def chain_receipt(exc, graph, classes):
    out, seen = [], set()
    traceback_slot, cause_slot, context_slot, suppress_slot = _CHECK_CHAIN
    for _ in range(3):
        if exc is None or id(exc) in seen:
            break
        seen.add(id(exc))
        frames = []
        tb = traceback_slot.__get__(exc, type(exc))
        while tb is not None and len(frames) < 128:
            frames.append((tb.tb_frame.f_code, tb.tb_lineno))
            tb = tb.tb_next
        stage = point(graph, frames) if tb is None else "unknown"
        category = next((name for cls, name in classes if type(exc) is cls), "unknown")
        out.append((stage, category))
        cause = cause_slot.__get__(exc, type(exc))
        if cause is not None:
            exc = cause
        elif suppress_slot.__get__(exc, type(exc)):
            break
        else:
            exc = context_slot.__get__(exc, type(exc))
    return tuple((out + [("none", "none")] * 3)[:3])


def run(args, plugins, output, root, label):
    """Sealed process only. Caller enforces exact census and native result."""
    import pytest
    from asyncpg import exceptions as pg
    from sqlalchemy import exc as sa

    classes = (
        (builtins.AssertionError, "assertion"),
        (builtins.TimeoutError, "timeout"),
        (builtins.RuntimeError, "runtime"),
        (builtins.OSError, "os"),
        (sa.NoResultFound, "no_result"),
        (sa.MultipleResultsFound, "multiple_results"),
        (sa.DBAPIError, "sqlalchemy_dbapi"),
        (sa.OperationalError, "sqlalchemy_connection"),
        (sa.InterfaceError, "sqlalchemy_connection"),
        (pg.PostgresError, "asyncpg_postgres"),
        (pg.PostgresConnectionError, "asyncpg_connection"),
        (pg.ConnectionDoesNotExistError, "asyncpg_connection"),
        (pg.CannotConnectNowError, "asyncpg_connection"),
    )
    approved_map = load_map(label)
    approved_nodes = [node for node, _ in approved_map["cases"]]
    aliases = dict(approved_map["cases"])

    class Reporter:
        graph = None
        problem = False
        count = 0

        audited = False

        def note(self, phase, outcome, chain=None, alias="T000"):
            self.count += 1
            if self.count <= _CAP:
                primary, prior1, prior2 = chain or (
                    ("unknown", "unknown"),
                    ("none", "none"),
                    ("none", "none"),
                )
                emit(
                    output,
                    f"event alias={alias} phase={phase} outcome={outcome} "
                    f"primary_point={primary[0]} primary_class={primary[1]} "
                    f"prior1_point={prior1[0]} prior1_class={prior1[1]} "
                    f"prior2_point={prior2[0]} prior2_class={prior2[1]}",
                )
            elif self.count == _CAP + 1:
                emit(output, "truncated")
                self.problem = True

        def pytest_itemcollected(self, item):
            if item.nodeid == FOCAL:
                try:
                    if self.graph is not None:
                        raise ValueError("duplicate focal")
                    self.graph = verified_graph(root, item)
                except Exception:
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
                current = verified_graph(root, focal[0])
                if (
                    self.problem
                    or self.graph is None
                    or current.keys() != self.graph.keys()
                    or any(current[k] is not self.graph[k] for k in current)
                ):
                    raise ValueError("fixture graph drift")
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
            alias = aliases.get(item.nodeid, "T000") if self.audited else "T000"
            chain = None
            if info is not None:
                graph = self.graph if item.nodeid == FOCAL and phase == "call" else None
                chain = chain_receipt(info.value, graph, classes)
            self.note(phase, outcome, chain, alias)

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
    return int(status), bool(reporter.audited and not reporter.problem)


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
    for path, blob in STAGE_BLOBS.items():
        if (
            _git(root, "rev-parse", f"HEAD:{path}") != blob
            or tracked_blob(root, path) != blob
        ):
            raise ValueError("stage source mismatch")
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
            rf"{_PREFIX} event alias=(T[0-9]{{3}}) phase=(setup|call|teardown|collection|internal|unknown) outcome=(failed|skip|xfail|xpass|unknown|identity) primary_point=([a-z_]+) primary_class=([a-z_]+) prior1_point=([a-z_]+) prior1_class=([a-z_]+) prior2_point=([a-z_]+) prior2_class=([a-z_]+)",
            line,
        )
        if (
            not event
            or event[4] not in _CATEGORIES
            or event[5] not in _CLASSES
            or len(events) >= _CAP
            or (event[2] in _PHASES and event[1] not in aliases)
            or (event[2] not in _PHASES and event[1] != "T000")
        ):
            return None
        prior1, prior2 = (event[6], event[7]), (event[8], event[9])
        if any(
            pair != ("none", "none")
            and (pair[0] not in _CATEGORIES or pair[1] not in _CLASSES)
            for pair in (prior1, prior2)
        ) or (prior1 == ("none", "none") and prior2 != ("none", "none")):
            return None
        pair = event[1], event[2]
        if pair in seen_case_phase:
            return None
        seen_case_phase.add(pair)
        events.append(line)
    tail = re.fullmatch(
        rf"{_PREFIX} final pytest_rc=([0-5]) shell_rc=([0-5]) census=(pass|fail) count=(0|284) identity=(ok|unknown)",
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


def run_stage(runner, root, image, digest):
    if (
        not re.fullmatch(r"[a-f0-9]{64}", image)
        or digest != PIN_DIGEST
        or sys.version_info[:3] != PIN_PYTHON
    ):
        emit(sys.stdout, "lane label=B scope=full outcome=unmatched")
        return 1
    try:
        label = "B"
        sha, tree = source_identity(root, label)
        emit(sys.stdout, "environment python=3.13.18 args=runtime-durable seed=0")
        emit(sys.stdout, f"image id={image} digest={digest}")
        emit(sys.stdout, f"source label=B sha={sha} tree={tree} fixture={BLOB}")
        aliases = {alias for _, alias in load_map(label)["cases"]}
        with tempfile.TemporaryFile() as sealed_raw:
            p = subprocess.run(
                ["bash", str(runner), "--runtime-durable", "--diagnostic", "B", "full"],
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
        native = 128 - p.returncode if -127 <= p.returncode < 0 else p.returncode
        rc = native if 0 <= native <= 255 else 1
        if result is None:
            emit(sys.stdout, f"lane label=B scope=full outcome=unknown rc={rc}")
            return rc or 1
        emit(sys.stdout, f"lane label=B scope=full cid={result[0]} rc={rc}")
        for event in result[1]:
            print(event, flush=True)
        print(result[2], flush=True)
        return rc
    except Exception:
        emit(sys.stdout, "lane label=B scope=full outcome=unknown")
        return 1


if __name__ == "__main__":
    if len(sys.argv) != 5:
        raise SystemExit(1)
    runner, candidate, image, digest = sys.argv[1:]
    raise SystemExit(run_stage(Path(runner), Path(candidate), image, digest))
