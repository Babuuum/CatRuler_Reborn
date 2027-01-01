"""Fixed diagnostics for ordinary CatRuler runtime-durable CI; no recovery authority."""

import dis
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path
from types import CodeType, FunctionType, ModuleType

PREFIX = "F6_RUNTIME_V1"
EXPECTED = 354
COHORTS = {"A": (0, 273), "B": (273, 314), "C": (314, 354)}
CAP = 16
# Manifest source: collected at c9a4d6c55f582f7be000994d6c2c606b8b2be3f9,
# preserving existing aliases and assigning new ones to added cases.
# Photo-proof fixture and exact cleanup capability updated together for async admission.
MAP_HASH = "57128c58b14ca18e5659f5707312e9692a4252d064d107f770091331409522bf"
M = "f6_tests/pg_fixture_admission.py"
V = "f6_tests/test_vk_durable.py"
G = "f6_tests/test_generation_pg.py"
Q = "f6_tests/test_generation_quarantine.py"
T = "f6_tests/test_pg_fixture_admission.py"
EXTRA = {
    M: "62c401b275aa4dfaf60d38ee307ee50ef0ed245b",
    V: "51228d7cfcad323249ac7ed756c3f7ad5ace592e",
    G: "1e99523f57637d2c806fee3c80c1ab1475b5e17f",
}
QN = "test_durable_sanitized_generation_failure_receipt"
TN = "test_genuine_disposable_pg_schema_and_body_once"
PHASES = ("setup", "call", "teardown")
_CHAIN = (
    BaseException.__traceback__,
    BaseException.__cause__,
    BaseException.__context__,
    BaseException.__suppress_context__,
)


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
            and 0 < fd.st_size <= 196_000
            and _identity(fd) == _identity(named)
        ):
            raise ValueError("fixture identity")
        raw = handle.read(196_001)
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


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("map identity")
    return result


def load_map():
    with Path(__file__).with_name("f6_ci_runtime_cases.json").open("rb") as handle:
        raw = handle.read(100_001)
    if len(raw) > 100_000 or hashlib.sha256(raw).hexdigest() != MAP_HASH:
        raise ValueError("map identity")
    data = json.loads(raw, object_pairs_hook=_pairs)
    files, cases = data["files"], data["cases"]
    aliases = dict(cases)
    if (
        len(cases) != EXPECTED
        or len(aliases) != EXPECTED
        or len(set(aliases.values())) != EXPECTED
        or set(files) != {node.partition("::")[0] for node in aliases}
        or not all(
            re.fullmatch("T[0-9]{3}", alias) and alias != "T000"
            for alias in aliases.values()
        )
        or not all(
            re.fullmatch(r"f6_tests/test_[a-z0-9_]+\.py", path)
            and re.fullmatch(r"[a-f0-9]{40}", blob)
            for path, blob in files.items()
        )
    ):
        raise ValueError("map identity")
    return files, aliases


def verify_checkout(root, event_revision, files):
    def git_raw(*args):
        return subprocess.check_output(
            ["git", "-C", str(root), *args],
            stderr=subprocess.DEVNULL,
            timeout=5,
            env={
                "PATH": "/usr/bin:/bin",
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": os.devnull,
                "GIT_OPTIONAL_LOCKS": "0",
                "GIT_NO_REPLACE_OBJECTS": "1",
            },
        )

    def git(*args):
        return git_raw(*args).decode("ascii").strip()

    if not re.fullmatch(r"[0-9a-f]{40}", event_revision):
        raise ValueError("event identity")
    # CI's checkout step binds the event SHA; the complete census and helper
    # list bind the loaded test sources, not a historically fixed parent.
    if (
        git("rev-parse", "HEAD") != event_revision
        or git("status", "--porcelain", "--untracked-files=all")
        or any(git("rev-parse", f"HEAD:{name}") != blob for name, blob in files.items())
    ):
        raise ValueError("source anchor")


def item_code(root, item):
    relative = item.nodeid.partition("::")[0]
    path = root / relative
    module = item.module
    obj = item.obj
    if (
        item.path != path
        or not _module_origin(module, path)
        or type(obj) is not FunctionType
        or obj.__globals__ is not vars(module)
        or obj.__code__.co_filename != str(path)
        or obj.__name__ != item.originalname
        or vars(module).get(item.originalname) is not obj
    ):
        raise ValueError("case identity")
    return obj.__code__


def graph(root, items):
    scopes = {
        M: sys.modules.get("f6_tests.pg_fixture_admission"),
        V: sys.modules.get("f6_tests.test_vk_durable"),
        G: sys.modules.get("f6_tests.test_generation_pg"),
        Q: next(i.module for i in items if i.nodeid.startswith(Q + "::" + QN + "[")),
        T: next(i.module for i in items if i.nodeid.startswith(T + "::" + TN + "[")),
    }
    for source, module in scopes.items():
        if not _module_origin(module, root / source):
            raise ValueError("owner identity")

    def get(source, name, first, owner=None):
        module = scopes[source]
        scope = vars(module if owner is None else vars(module)[owner])
        return _owner_function(scope.get(name), module, name, first, root / source)

    m, v, g, q, t = (vars(scopes[s]) for s in (M, V, G, Q, T))
    if (
        q.get("scenario") is not v.get("scenario")
        or q.get("setup") is not g.get("setup")
        or g.get("scenario") is not v.get("scenario")
        or t.get("fixture") is not scopes[V]
        or v.get("admit_pair") is not m.get("admit_pair")
        or t.get("RecoveryGate") is not m.get("RecoveryGate")
        or v.get("RECOVERY") is not m.get("RECOVERY")
    ):
        raise ValueError("owner alias")
    qo, to = get(Q, QN, 323), get(T, TN, 294)
    scenario = get(V, "scenario", 146)
    schema_helper = get(V, "legacy_vk_schema", 129)
    tc = _nested(to, "check", 298)
    return {
        "q_outer": qo,
        "q_check": _nested(qo, "check", 338),
        "t_outer": to,
        "t_check": tc,
        "t_body": _nested(tc, "body", 332),
        "t_seed": _nested(tc, "seed", 328),
        "t_prove": _nested(to, "prove", 365),
        "scenario": scenario,
        "pair_enter": get(M, "__aenter__", 198, "Pair"),
        "pair_exit": get(M, "__aexit__", 201, "Pair"),
        "schema_offsets": _schema_offsets(scenario),
        "schema_helper": schema_helper,
        "schema_helper_offsets": _schema_offsets(schema_helper, helper=True),
        "verify": _nested(scenario, "verify_connection", 170),
        "seed": get(V, "seed", 261, "Fixture"),
        "setup": get(G, "setup", 26),
        "admit": get(M, "admit_pair", 219),
        "open": get(M, "open", 183, "Pair"),
        "unwind": get(M, "unwind", 212, "Pair"),
        "dispose": get(M, "dispose", 204, "Pair"),
        "record": get(M, "_record_first", 138, "RecoveryGate"),
        "note": get(M, "note", 143, "RecoveryGate"),
        "take": get(M, "take", 148, "RecoveryGate"),
        "owned_proof": get(M, "__call__", 105, "OwnedProof"),
    }


def _span(line, spans):
    return next(
        (value for start, end, value in spans if start <= line <= end), "unknown"
    )


# These columns describe expressions in the anchored scenario source, not a
# range of offsets, and match only original CPython 3.13 instructions. A failed
# CALL or SEND identifies the attempted operation, not a server-side outcome.
_PAIR_POSITION = (203, 203, 19, 23)
_AWAIT_OPS = frozenset({"GET_AWAITABLE", "SEND", "CLEANUP_THROW", "END_SEND"})
_SCHEMA_EXPRS = {
    # position => (stage, exact operation allowlist)
    (205, 205, 24, 46): ("schema_raw_checkout", frozenset({"CALL"})),
    (205, 205, 18, 46): ("schema_raw_checkout", _AWAIT_OPS),
    (206, 206, 48, 66): ("schema_setup_unresolved", frozenset({"CALL"})),
    (206, 206, 18, 67): ("schema_ddl_execute", frozenset({"CALL"})),
    (206, 206, 12, 67): ("schema_ddl_execute", _AWAIT_OPS),
    (207, 207, 8, 20): ("schema_ready_flag", frozenset({"STORE_FAST"})),
}


_SCHEMA_HELPER_EXPRS = {
    # The read now lives in the exact anchored helper, not scenario itself.
    (138, 138, 6, 17): ("schema_file_read", frozenset({"CALL"})),
}


def _schema_offsets(scenario, *, helper=False):
    if (
        sys.implementation.name != "cpython"
        or sys.version_info[:2] != (3, 13)
        or type(scenario) is not CodeType
    ):
        return {}
    result = {}
    seen = set()
    for ins in dis.get_instructions(scenario, adaptive=False, show_caches=False):
        if ins.offset in seen:
            return {}  # No classification from an ambiguous decoder.
        seen.add(ins.offset)
        pos = ins.positions
        if pos is None:
            continue
        location = (pos.lineno, pos.end_lineno, pos.col_offset, pos.end_col_offset)
        if not helper and location == _PAIR_POSITION:
            # CPython reuses this expression position for enter, normal exit
            # and exceptional exit. Only a verified child Pair method resolves it.
            result[ins.offset] = (pos.lineno, "pair_context_unresolved")
            continue
        match = (_SCHEMA_HELPER_EXPRS if helper else _SCHEMA_EXPRS).get(location)
        if match is not None and ins.opname in match[1]:
            result[ins.offset] = (pos.lineno, match[0])
    return result


def _schema_stage(owners, line, offset):
    match = owners.get("schema_offsets", {}).get(offset)
    return (
        match[1]
        if match is not None and match[0] == line
        else "pair_context_unresolved" if line == 203 else "schema_setup_unresolved"
    )


def point(owners, frames):
    if not owners:
        return "unknown", "unknown"
    offsets = tuple(frame[2] if len(frame) == 3 else None for frame in frames)
    frames = [(frame[0], frame[1]) for frame in frames]
    scenario = owners["scenario"]
    admit = owners["admit"]
    q_check = owners["q_check"]
    synthetic = owners["t_check"]
    branch = "unknown"
    for index, (code, line) in enumerate(frames):
        if code is scenario and line == 201:
            branch = (
                "synthetic"
                if any(c is synthetic and n == 358 for c, n in frames[:index])
                else "scenario"
            )
    for index in range(len(frames) - 1, -1, -1):
        code, line = frames[index]
        prior = frames[:index]
        if code is owners["open"] and any(
            c is admit and n in (225, 262) for c, n in prior
        ):
            stage = _span(
                line,
                (
                    (184, 187, "writer_connect"),
                    (189, 191, "observer_connect"),
                    (193, 193, "writer_identity"),
                    (195, 196, "observer_identity"),
                ),
            )
            if any(c is admit and n == 262 for c, n in prior) and stage != "unknown":
                stage = "fresh_" + stage
            return stage, branch
        if code is owners["owned_proof"] and (admit, 258) in prior:
            return "proof_before", "owned_controller"
        if code is owners["owned_proof"] and (admit, 263) in prior:
            return "proof_after", "owned_controller"
        if code is owners["t_prove"] and any(
            c is admit and n in (258, 263) for c, n in prior
        ):
            return "synthetic_proof", "synthetic"
        if code is owners["unwind"] and any(
            c is admit and n in (233, 272) for c, n in prior
        ):
            return "unwind", branch
        if code is owners["dispose"] and any(c is owners["unwind"] for c, _ in prior):
            return "unwind_dispose", branch
        if code is owners["dispose"] and (scenario, 234) in prior:
            return "fixture_dispose", branch
        if (
            code is owners["record"]
            and any(c is owners["take"] or c is owners["note"] for c, _ in prior)
            and any(c is admit for c, _ in prior)
        ):
            return "recovery_record", branch
        if (code is owners["note"] or code is owners["take"]) and any(
            c is admit for c, _ in prior
        ):
            return "recovery_gate", branch
        if code is admit:
            # A bare re-raise cannot establish why a proof/gate rejected.
            return (
                _span(
                    line,
                    (
                        (221, 225, "pair_admit"),
                        (228, 230, "recovery_classify"),
                        (233, 235, "unwind"),
                        (239, 242, "recovery_gate"),
                        (255, 257, "recovery_deadline"),
                        (272, 274, "unwind"),
                    ),
                ),
                branch,
            )
        if code is owners.get("pair_enter") or code is owners.get("pair_exit"):
            match = next(
                (p for p in range(index - 1, -1, -1) if frames[p][0] is scenario),
                None,
            )
            if match is not None and owners.get("schema_offsets", {}).get(
                offsets[match]
            ) == (203, "pair_context_unresolved"):
                if code is owners.get("pair_enter") and line == 199:
                    return "pair_enter", branch
                if code is owners.get("pair_exit") and line == 202:
                    return "pair_exit", branch
        if code is owners["verify"] and (scenario, 229) in prior:
            return "schema_cleanup_identity", branch
        if code is owners.get("schema_helper"):
            parent = index - 1
            if (
                parent >= 0
                and frames[parent] == (scenario, 206)
                and owners.get("schema_offsets", {}).get(offsets[parent])
                == (206, "schema_setup_unresolved")
            ):
                match = owners.get("schema_helper_offsets", {}).get(offsets[index])
                if match == (line, "schema_file_read"):
                    return "schema_file_read", branch
                return "schema_setup_unresolved", branch
        if code is scenario:
            if 203 <= line <= 207:
                return _schema_stage(owners, line, offsets[index]), branch
            stage = _span(
                line,
                (
                    (201, 201, "pair_admit"),
                    (208, 209, "seed"),
                    (210, 210, "scenario_invoke"),
                    (211, 219, "postcondition"),
                    (222, 222, "schema_cleanup"),
                    # Role-resource cleanup has no schema-cleanup identity.
                    (228, 230, "schema_cleanup"),
                    (233, 234, "fixture_dispose"),
                ),
            )
            return stage, branch
        if code is owners["setup"] and (q_check, 361) in prior:
            return "generation_setup", branch
        if code is q_check:
            return (
                _span(
                    line,
                    (
                        (361, 361, "generation_setup"),
                        (374, 381, "reserve_stub_setup"),
                        (382, 382, "worker_status"),
                        (383, 390, "diagnostic_query_or_cardinality"),
                        (400, 400, "diagnostic_tuple"),
                        (401, 401, "wire_count"),
                        (402, 406, "reservation"),
                        (407, 407, "second_tick"),
                        (408, 408, "wire_count"),
                        (409, 411, "privacy"),
                    ),
                ),
                branch,
            )
        if code is owners["t_body"] and (scenario, 210) in prior:
            return (
                _span(
                    line,
                    (
                        (332, 348, "synthetic_body_identity"),
                        (349, 351, "synthetic_body_row"),
                    ),
                ),
                "synthetic",
            )
        if code is owners["t_seed"] and (scenario, 209) in prior:
            return "synthetic_seed", "synthetic"
        if code is synthetic:
            return (
                _span(
                    line,
                    (
                        (353, 357, "synthetic_gate_setup"),
                        (358, 358, "scenario_invoke"),
                        (359, 360, "synthetic_body_ledger"),
                        (361, 363, "synthetic_recovery_assertion"),
                    ),
                ),
                "synthetic",
            )
        if code is owners["q_outer"] or code is owners["t_outer"]:
            return "wrapper", branch
    return "unknown", branch


def chain(exc, owners, classes):
    observed, seen = [], set()
    traceback_slot, cause_slot, context_slot, suppress_slot = _CHAIN
    for _ in range(3):
        if exc is None or id(exc) in seen:
            break
        seen.add(id(exc))
        frames = []
        tb = traceback_slot.__get__(exc, type(exc))
        while tb is not None and len(frames) < 128:
            frames.append((tb.tb_frame.f_code, tb.tb_lineno, tb.tb_lasti))
            tb = tb.tb_next
        stage, source = point(owners, frames) if tb is None else ("unknown", "unknown")
        category = next((name for cls, name in classes if type(exc) is cls), "unknown")
        observed.append((stage, category, source))
        cause = cause_slot.__get__(exc, type(exc))
        if cause is not None:
            exc = cause
        elif suppress_slot.__get__(exc, type(exc)):
            break
        else:
            exc = context_slot.__get__(exc, type(exc))
    return (observed + [("none", "none", "none")] * 3)[:3]


def _trusted_classes():
    from asyncpg import exceptions as pg
    from sqlalchemy import exc as sa

    return (
        (AssertionError, "assertion"),
        (TimeoutError, "timeout"),
        (RuntimeError, "runtime"),
        (OSError, "os"),
        (FileNotFoundError, "file_missing"),
        (PermissionError, "permission"),
        (IsADirectoryError, "file_is_directory"),
        (NotADirectoryError, "file_not_directory"),
        (UnicodeDecodeError, "unicode_decode"),
        (ImportError, "import"),
        (AttributeError, "attribute"),
        (ConnectionResetError, "connection_reset"),
        (BrokenPipeError, "broken_pipe"),
        (sa.NoResultFound, "no_result"),
        (sa.MultipleResultsFound, "multiple_results"),
        (sa.DBAPIError, "sqlalchemy_dbapi"),
        (sa.OperationalError, "sqlalchemy_operational"),
        (sa.InterfaceError, "sqlalchemy_interface"),
        (sa.ProgrammingError, "sqlalchemy_programming"),
        (sa.InternalError, "sqlalchemy_internal"),
        (sa.DatabaseError, "sqlalchemy_database"),
        (sa.IntegrityError, "sqlalchemy_integrity"),
        (sa.DataError, "sqlalchemy_data"),
        (sa.DisconnectionError, "sqlalchemy_disconnection"),
        (sa.TimeoutError, "sqlalchemy_timeout"),
        (pg.ConnectionDoesNotExistError, "asyncpg_gone_08003"),
        (pg.CannotConnectNowError, "asyncpg_unavailable_57p03"),
        (pg.ConnectionFailureError, "asyncpg_connection_failure"),
        (pg.ConnectionRejectionError, "asyncpg_connection_rejected"),
        (pg.ProtocolViolationError, "asyncpg_protocol_violation"),
        (pg.QueryCanceledError, "asyncpg_query_cancelled"),
        (pg.AdminShutdownError, "asyncpg_admin_shutdown"),
        (pg.CrashShutdownError, "asyncpg_crash_shutdown"),
        (pg.TooManyConnectionsError, "asyncpg_too_many_connections"),
        (pg.InterfaceError, "asyncpg_interface"),
        (pg.InternalClientError, "asyncpg_internal_client"),
        (pg.InvalidSchemaNameError, "asyncpg_invalid_schema"),
        (pg.InsufficientPrivilegeError, "asyncpg_insufficient_privilege"),
        (pg.DuplicateSchemaError, "asyncpg_duplicate_schema"),
        (pg.DuplicateTableError, "asyncpg_duplicate_table"),
        (pg.DuplicateObjectError, "asyncpg_duplicate_object"),
        (pg.PostgresSyntaxError, "asyncpg_syntax"),
        (pg.UndefinedTableError, "asyncpg_undefined_table"),
        (pg.UndefinedObjectError, "asyncpg_undefined_object"),
        (pg.FeatureNotSupportedError, "asyncpg_unsupported"),
        (pg.ReadOnlySQLTransactionError, "asyncpg_read_only"),
        (pg.InvalidTransactionStateError, "asyncpg_transaction_state"),
        (pg.InFailedSQLTransactionError, "asyncpg_failed_transaction"),
        (pg.SerializationError, "asyncpg_serialization"),
        (pg.DeadlockDetectedError, "asyncpg_deadlock"),
        (pg.LockNotAvailableError, "asyncpg_lock_unavailable"),
        (pg.StatementCompletionUnknownError, "asyncpg_statement_unknown"),
        (pg.DiskFullError, "asyncpg_disk_full"),
        (pg.OutOfMemoryError, "asyncpg_out_of_memory"),
        (pg.InternalServerError, "asyncpg_internal_server"),
        (pg.PostgresError, "asyncpg_postgres"),
        (pg.PostgresConnectionError, "asyncpg_connection"),
    )


def cohort_plan(aliases, cohort):
    source = list(aliases)
    if cohort is None:
        return source
    if len(source) != EXPECTED or cohort not in COHORTS:
        raise ValueError("cohort identity")
    parts = [source[lo:hi] for lo, hi in COHORTS.values()]
    if sum(parts, []) != source or [len(part) for part in parts] != [273, 41, 40]:
        raise ValueError("cohort partition")
    lo, hi = COHORTS[cohort]
    return source[lo:hi]


def run(out, root, arguments, event_revision, *, collect_only=False, cohort=None):
    """Call only after FD 1/2 have been permanently redirected by the launcher."""
    import pytest

    classes = _trusted_classes()

    def emit(row):
        print(f"{PREFIX} {row}", file=out, flush=True)

    files, aliases = load_map()
    active = cohort_plan(aliases, cohort)
    active_set = frozenset(active)
    expected = len(active)
    source_blobs = {**files, **EXTRA}
    if not collect_only:
        verify_checkout(root, event_revision, source_blobs)
    if any(tracked_blob(root, path) != blob for path, blob in source_blobs.items()):
        raise ValueError("fixture blob")

    class Reporter:
        audited = False
        snapshots = None
        owners = None
        events = 0
        problem = False
        phases = None
        bad = None
        finished = 0

        def note(self, phase, outcome, alias="T000", observed=None):
            self.problem = True
            self.events += 1
            if self.events == CAP + 1:
                emit("events=truncated")
            if self.events > CAP:
                return
            rows = (
                observed
                or (("unknown", "unknown", "unknown"),)
                + (("none", "none", "none"),) * 2
            )
            encoded = " ".join(
                f"{label}_stage={row[0]} {label}_type={row[1]} {label}_scope={row[2]}"
                for label, row in zip(
                    ("primary", "prior1", "prior2"), rows, strict=True
                )
            )
            emit(f"event alias={alias} phase={phase} outcome={outcome} {encoded}")

        def pytest_itemcollected(self, item):
            if self.snapshots is None:
                self.snapshots = {}
            try:
                if item.nodeid not in aliases or item.nodeid in self.snapshots:
                    raise ValueError("case identity")
                self.snapshots[item.nodeid] = item_code(root, item)
            except Exception:
                self.problem = True

        @pytest.hookimpl(trylast=True)
        def pytest_collection_finish(self, session):
            try:
                if (
                    self.problem
                    or self.snapshots is None
                    or [item.nodeid for item in session.items] != list(aliases)
                    or list(self.snapshots) != list(aliases)
                    or any(
                        item_code(root, item) is not self.snapshots[item.nodeid]
                        for item in session.items
                    )
                ):
                    raise ValueError("ordered case identity")
                self.owners = graph(root, session.items)
                if cohort is not None:
                    # Audit authoritative 354 order/origins first, then select
                    # the declared contiguous roster, not filename globs.
                    session.items[:] = [
                        item for item in session.items if item.nodeid in active_set
                    ]
                    if [item.nodeid for item in session.items] != active:
                        raise ValueError("active identity")
                self.audited = True
            except Exception:
                self.note("collection", "identity")
                pytest.exit("", returncode=4)

        def pytest_deselected(self, items):
            if items:
                self.problem = True

        def pytest_collectreport(self, report):
            if report.failed or report.skipped:
                self.note("collection", "failed" if report.failed else "skip")

        def pytest_internalerror(self, excrepr, excinfo):
            self.note("internal", "failed")

        @pytest.hookimpl(tryfirst=True)
        def pytest_runtest_protocol(self, item, nextitem):
            if not self.audited or item.nodeid not in active_set:
                self.note("collection", "identity")
                pytest.exit("", returncode=4)
            if item_code(root, item) is not self.snapshots[item.nodeid]:
                self.note("collection", "identity")
                pytest.exit("", returncode=4)

        @pytest.hookimpl(hookwrapper=True, tryfirst=True)
        def pytest_runtest_makereport(self, item, call):
            hook = yield
            report = hook.get_result()
            phase = report.when if report.when in PHASES else "unknown"
            if report.passed and not hasattr(report, "wasxfail"):
                return
            if hasattr(report, "wasxfail"):
                outcome = "xpass" if report.passed else "xfail"
            elif report.failed:
                outcome = "failed"
            elif report.skipped:
                outcome = "skip"
            else:
                outcome = "unknown"
            observed = None
            if call.excinfo is not None:
                observed = chain(call.excinfo.value, self.owners, classes)
            self.note(phase, outcome, aliases.get(item.nodeid, "T000"), observed)

        def pytest_runtest_logreport(self, report):
            if self.phases is None:
                self.phases = {}
            self.phases.setdefault(report.nodeid, []).append(report.when)
            if not report.passed or hasattr(report, "wasxfail"):
                self.problem = True
                if self.bad is None:
                    self.bad = set()
                self.bad.add(report.nodeid)

        def pytest_sessionfinish(self, session, exitstatus):
            self.finished += 1

    reporter = Reporter()
    emit("start")
    trusted_args = [a for a in arguments if a not in ("-q", "--tb=no")]
    raw = pytest.main(["-p", "no:terminal", *trusted_args], plugins=[reporter])
    rc = int(raw)
    valid = (
        reporter.audited
        and reporter.finished == 1
        and (
            collect_only
            or (
                reporter.phases is not None
                and list(reporter.phases) == active
                and all(tuple(value) == PHASES for value in reporter.phases.values())
            )
        )
    )
    if reporter.audited and not collect_only:
        from f6_tests.pg_fixture_admission import RECOVERY

        # This is the existing controller's fixed summary, not a reconstruction
        # of per-case eligibility or proof rejection. Validate before emitting.
        recovery = RECOVERY.summary()
        if re.fullmatch(
            r"F6_PG_RECOVERY gate=(available|disabled) (?:used=0 outcome=clean|used=[01] first=08003 phase=(?:writer|observer)_(?:connect|identity) outcome=(?:denied|attempted|failed|recovered))",
            recovery,
        ):
            print(recovery, file=out, flush=True)
        else:
            valid = False
    ordinary = sum(
        tuple(phases) == PHASES and node not in (reporter.bad or ())
        for node, phases in (reporter.phases or {}).items()
    )
    if not valid or (not rc and not collect_only and ordinary != expected):
        emit(
            f"final outcome=integrity native_rc={rc} expected={expected} ordinary_passed={ordinary}"
        )
        return rc or 4
    if not rc and reporter.problem:
        emit(
            f"final outcome=integrity native_rc={rc} expected={expected} ordinary_passed={ordinary}"
        )
        return 4
    outcome = "failed" if rc else "collected" if collect_only else "pass"
    emit(
        f"final outcome={outcome} native_rc={rc} expected={expected} ordinary_passed={ordinary}"
    )
    return rc
