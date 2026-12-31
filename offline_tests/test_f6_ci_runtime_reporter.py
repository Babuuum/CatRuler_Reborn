"""Offline controls for the ordinary runtime reporter, no PG or test bodies."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from offline_tests import f6_ci_runtime_reporter as reporter


def test_ordered_map_retains_stable_failure_aliases():
    files, aliases = reporter.load_map()
    assert len(aliases) == 354
    for node, alias in (
        (reporter.Q + "::" + reporter.QN + "[storage]", "T246"),
        (reporter.Q + "::" + reporter.QN + "[lost_reserve_ack]", "T247"),
        (reporter.T + "::" + reporter.TN + "[none]", "T662"),
        (reporter.T + "::" + reporter.TN + "[exact_08003]", "T663"),
    ):
        assert aliases[node] == alias
    assert len(files) == 13
    root = Path(__file__).resolve().parents[1]
    expected = files | reporter.EXTRA
    assert {name: reporter.tracked_blob(root, name) for name in expected} == expected


def test_identity_rejects_bad_source_digest(tmp_path):
    p = tmp_path / "source.py"
    p.write_text("pass\n")
    expected = reporter.tracked_blob(tmp_path, "source.py")
    assert len(expected) == 40
    with patch.object(reporter, "__file__", str(tmp_path / "reporter.py")):
        (tmp_path / "f6_ci_runtime_cases.json").write_text("{}\n")
        with pytest.raises(ValueError):
            reporter.load_map()
    p.rename(tmp_path / "private.py")
    p.symlink_to(tmp_path / "private.py")
    with pytest.raises(ValueError):
        reporter.tracked_blob(tmp_path, "source.py")
    p.unlink()
    p.hardlink_to(tmp_path / "private.py")
    with pytest.raises(ValueError):
        reporter.tracked_blob(tmp_path, "source.py")


def _functions():
    names = (
        "q_outer",
        "q_check",
        "t_outer",
        "t_check",
        "t_body",
        "t_seed",
        "t_prove",
        "scenario",
        "verify",
        "seed",
        "setup",
        "admit",
        "open",
        "unwind",
        "dispose",
        "record",
        "note",
        "take",
        "owned_proof",
    )
    module = compile(
        "".join(f"def {name}(): pass\n" for name in names), "<control>", "exec"
    )
    return {code.co_name: code for code in module.co_consts if hasattr(code, "co_name")}


@pytest.mark.parametrize(
    ("frames", "output"),
    [
        (
            [("scenario", 201), ("admit", 225), ("open", 187)],
            ("writer_connect", "scenario"),
        ),
        (
            [("scenario", 201), ("admit", 225), ("open", 191)],
            ("observer_connect", "scenario"),
        ),
        (
            [("scenario", 201), ("admit", 225), ("open", 193)],
            ("writer_identity", "scenario"),
        ),
        (
            [("scenario", 201), ("admit", 225), ("open", 195)],
            ("observer_identity", "scenario"),
        ),
        (
            [("t_check", 358), ("scenario", 201), ("admit", 262), ("open", 187)],
            ("fresh_writer_connect", "synthetic"),
        ),
        (
            [("scenario", 201), ("admit", 233), ("unwind", 216), ("dispose", 207)],
            ("unwind_dispose", "scenario"),
        ),
        ([("scenario", 201), ("admit", 242)], ("recovery_gate", "scenario")),
        ([("scenario", 201), ("admit", 260)], ("unknown", "scenario")),
        (
            [("scenario", 201), ("admit", 258), ("owned_proof", 106)],
            ("proof_before", "owned_controller"),
        ),
        (
            [("scenario", 201), ("admit", 263), ("owned_proof", 106)],
            ("proof_after", "owned_controller"),
        ),
        (
            [("t_check", 358), ("scenario", 201), ("admit", 258), ("t_prove", 366)],
            ("synthetic_proof", "synthetic"),
        ),
        ([("t_check", 361)], ("synthetic_recovery_assertion", "synthetic")),
        ([("scenario", 206)], ("schema_setup_unresolved", "unknown")),
        ([("scenario", 229), ("verify", 154)], ("schema_cleanup_identity", "unknown")),
        ([("q_check", 382)], ("worker_status", "unknown")),
        ([("q_check", 390)], ("diagnostic_query_or_cardinality", "unknown")),
        ([("q_check", 400)], ("diagnostic_tuple", "unknown")),
        ([("q_check", 406)], ("reservation", "unknown")),
        ([("q_check", 412)], ("unknown", "unknown")),
    ],
)
def test_stage_exact_boundaries_and_scope(frames, output):
    codes = _functions()
    assert (
        reporter.point(codes, [(codes[name], line) for name, line in frames]) == output
    )


def test_spoof_cannot_match_bare_filename_or_line():
    codes = _functions()
    clone = codes["open"].replace()
    assert clone is not codes["open"]
    assert reporter.point(codes, [(clone, 187)]) == ("unknown", "unknown")
    assert reporter.point(codes, [(codes["owned_proof"], 106)]) == (
        "unknown",
        "unknown",
    )


def test_exact_class_chain_uses_builtin_slots():
    class Meta(type):
        def __eq__(cls, _other):
            raise AssertionError("hostile meta")

    class SpoofError(Exception, metaclass=Meta):
        @property
        def __cause__(self):
            raise AssertionError("hostile accessor")

    evil = SpoofError("PRIVATE-CANARY")
    root = AssertionError("PRIVATE-CANARY")
    BaseException.__cause__.__set__(evil, root)
    BaseException.__context__.__set__(root, evil)
    assert reporter.chain(evil, {}, ((AssertionError, "assertion"),)) == [
        ("unknown", "unknown", "unknown"),
        ("unknown", "assertion", "unknown"),
        ("none", "none", "none"),
    ]
    BaseException.__suppress_context__.__set__(root, True)
    assert reporter.chain(root, {}, ())[1] == ("none", "none", "none")


_CHILD = """
import os
import os, sys
from pathlib import Path
out=os.fdopen(os.dup(1), 'w', encoding='ascii', buffering=1)
with open(os.devnull,'wb') as sink:
    os.dup2(sink.fileno(),1)
    os.dup2(sink.fileno(),2)
from offline_tests import f6_ci_runtime_reporter as r
from f6_tests import pg_fixture_admission as a
p=Path.cwd()
r.EXPECTED=1
r.load_map=lambda: ({'sample.py':'blob'}, {'sample.py::test_case[PRIVATE-param]':'T999'})
r.EXTRA={}
r.verify_checkout=lambda *args:None
r.tracked_blob=lambda *args:'blob'
r.graph=lambda root,items:{}
rc=r.run(out,p,['-c','/dev/null','--rootdir=.','--noconftest','-p','no:cacheprovider','-o','xfail_strict=true','sample.py'],'fixed')
raise SystemExit(rc)
"""
_SAMPLE = r"""
import logging, os, sys, warnings
import pytest
def raw():
    os.write(1,b'PRIVATE-fd https://secret.invalid/action\x1b[31m\n'+b'a'*10000)
    os.write(2,b'PRIVATE-raw SQL INSERT\n')
    print('PRIVATE stdout')
    print('PRIVATE stderr', file=sys.stderr)
    logging.error('PRIVATE logging')
    warnings.warn('PRIVATE warning')
raw()
SCENARIO = os.environ.get('CASE')
@pytest.fixture
def fixture():
    raw()
    if SCENARIO == 'setup':
        raise RuntimeError('PRIVATE setup')
    yield
    raw()
    if SCENARIO in ('teardown','double'):
        raise OSError('PRIVATE teardown')
@pytest.mark.parametrize('param', ['PRIVATE-param'])
@pytest.mark.xfail(condition=SCENARIO in ('xfail','xpass'), reason='PRIVATE xfail')
def test_case(param, fixture):
    raw()
    if SCENARIO == 'killed':
        import signal
        os.kill(os.getpid(),signal.SIGKILL)
    if SCENARIO == 'skip':
        pytest.skip('PRIVATE skip')
    if SCENARIO in ('call','double','xfail'):
        assert param == 'PRIVATE failure'
"""


@pytest.mark.parametrize(
    ("case", "rc", "need"),
    (
        ("pass", 0, ("final outcome=pass native_rc=0",)),
        (
            "setup",
            1,
            (
                "alias=T999 phase=setup outcome=failed",
                "primary_type=runtime",
                "outcome=integrity",
            ),
        ),
        (
            "call",
            1,
            (
                "alias=T999 phase=call outcome=failed",
                "primary_type=assertion",
                "outcome=failed native_rc=1",
            ),
        ),
        (
            "teardown",
            1,
            ("alias=T999 phase=teardown outcome=failed", "primary_type=os"),
        ),
        ("double", 1, ("phase=call outcome=failed", "phase=teardown outcome=failed")),
        ("skip", 4, ("phase=call outcome=skip", "final outcome=integrity")),
        ("xfail", 4, ("phase=call outcome=xfail", "final outcome=integrity")),
        ("xpass", 1, ("final outcome=failed native_rc=1",)),
        ("killed", -9, ("F6_RUNTIME_V1 start",)),
        (
            "mismatch",
            4,
            ("phase=collection outcome=identity", "final outcome=integrity"),
        ),
    ),
)
def test_genuine_pytest_subprocess_redacts_metadata(tmp_path, case, rc, need):
    sample = (
        _SAMPLE.replace("PRIVATE-param", "PRIVATE-other")
        if case == "mismatch"
        else _SAMPLE
    )
    (tmp_path / "sample.py").write_text(sample)
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "-B", "-c", _CHILD],
        cwd=tmp_path,
        env={
            "PATH": "/usr/bin:/bin",
            "HOME": str(tmp_path),
            "LANG": "C.UTF-8",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
            "CASE": case,
            "PYTHONPATH": str(root) + ":" + ":".join(path for path in sys.path if path),
        },
        capture_output=True,
        check=False,
        timeout=15,
    )
    assert result.returncode == rc, (result.returncode, result.stdout, result.stderr)
    assert result.stderr == b""
    assert b"PRIVATE" not in result.stdout and b"\x1b" not in result.stdout
    output = result.stdout.decode("ascii")
    assert all(value in output for value in need)
    if case == "killed":
        assert "final" not in output


def test_checkout_binds_current_review_revision_not_historical_parent(tmp_path):
    sha = "a" * 40
    new = "c" * 40
    path = reporter.Q
    blob = "b" * 40
    answers = {
        ("rev-parse", "HEAD"): sha.encode(),
        ("status", "--porcelain", "--untracked-files=all"): b"",
        ("rev-parse", f"HEAD:{path}"): blob.encode(),
    }

    def git(argv, **kwargs):
        return answers[tuple(argv[3:])]

    with patch.object(reporter.subprocess, "check_output", git):
        reporter.verify_checkout(tmp_path, sha, {path: blob})
        with pytest.raises(ValueError):
            reporter.verify_checkout(tmp_path, new, {path: blob})
        answers[("rev-parse", "HEAD")] = new.encode()
        reporter.verify_checkout(tmp_path, new, {path: blob})
        answers[("status", "--porcelain", "--untracked-files=all")] = b" M mapped"
        with pytest.raises(ValueError):
            reporter.verify_checkout(tmp_path, new, {path: blob})
        answers[("status", "--porcelain", "--untracked-files=all")] = b""
        answers[("rev-parse", f"HEAD:{path}")] = b"wrong"
        with pytest.raises(ValueError):
            reporter.verify_checkout(tmp_path, new, {path: blob})


def test_owned_synthetic_leaf_and_cause_type_are_observed_with_native_pytest(tmp_path):
    raw = _SAMPLE.replace(
        "assert param == 'PRIVATE failure'",
        "from asyncpg.exceptions import ConnectionDoesNotExistError\n"
        "        raise RuntimeError('PRIVATE wrapper') from ConnectionDoesNotExistError('PRIVATE leaf')",
    )
    (tmp_path / "sample.py").write_text(raw)
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "-B", "-c", _CHILD],
        cwd=tmp_path,
        env={
            "PATH": "/usr/bin:/bin",
            "HOME": str(tmp_path),
            "LANG": "C.UTF-8",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
            "CASE": "call",
            "PYTHONPATH": str(root) + ":" + ":".join(path for path in sys.path if path),
        },
        capture_output=True,
        check=False,
        timeout=15,
    )
    assert result.returncode == 1
    assert b"primary_type=runtime" in result.stdout
    assert b"prior1_type=asyncpg_gone_08003" in result.stdout
    assert b"prior1_scope=unknown" in result.stdout
    assert b"PRIVATE" not in result.stdout + result.stderr


def _schema_owners():
    from types import SimpleNamespace

    from f6_tests import (
        test_generation_pg,
        test_generation_quarantine,
        test_pg_fixture_admission,
    )

    # Import verified helper graph just as collection does; never invoke its PG
    # fixtures. The offline test runner denies sockets in its namespace.
    assert test_generation_pg.scenario is test_generation_quarantine.scenario
    items = [
        SimpleNamespace(
            nodeid=f"{reporter.Q}::{reporter.QN}[synthetic]",
            module=test_generation_quarantine,
        ),
        SimpleNamespace(
            nodeid=f"{reporter.T}::{reporter.TN}[synthetic]",
            module=test_pg_fixture_admission,
        ),
    ]
    root = Path(__file__).resolve().parents[1]
    return reporter.graph(root, items)


@pytest.mark.parametrize(
    ("fault", "result", "prior"),
    (
        ("context", ("pair_context_unresolved", "unknown"), ("none", "none")),
        ("enter", ("pair_enter", "attribute"), ("none", "none")),
        (
            "raw",
            ("schema_raw_checkout", "asyncpg_connection_failure"),
            ("none", "none"),
        ),
        ("path", ("schema_setup_unresolved", "permission"), ("none", "none")),
        ("read", ("schema_file_read", "permission"), ("none", "none")),
        ("ddl", ("schema_ddl_execute", "asyncpg_duplicate_schema"), ("none", "none")),
        ("exit", ("pair_exit", "asyncpg_interface"), ("none", "none")),
        (
            "dual",
            ("pair_exit", "asyncpg_interface"),
            ("schema_ddl_execute", "asyncpg_duplicate_schema"),
        ),
    ),
)
def test_real_anchored_scenario_native_schema_failure_sites(
    fault, result, prior, monkeypatch
):
    import asyncio
    from types import SimpleNamespace

    from asyncpg import exceptions as pg

    from f6_tests import test_vk_durable as fixture
    from f6_tests.pg_fixture_admission import Pair

    owners = _schema_owners()
    canary = "PRIVATE-schema-canary"
    seen = []

    class StubStack:
        async def __aexit__(self, _kind, _value, _trace):
            if fault in ("exit", "dual"):
                raise pg.InterfaceError(canary)
            return False

    class Raw:
        async def execute(self, schema):
            assert "publication_f6" in schema
            seen.append("ddl")
            if fault in ("ddl", "dual"):
                raise pg.DuplicateSchemaError(canary)

    class Writer:
        async def get_raw_connection(self):
            seen.append("raw")
            if fault == "raw":
                raise pg.ConnectionFailureError(canary)
            return SimpleNamespace(driver_connection=Raw())

    class FailingPath:
        @property
        def parents(self):
            return [self, self]

        def __truediv__(self, name):
            assert name == "app/publication_queue/schema.sql"
            return self

        def read_text(self):
            seen.append("read")
            raise PermissionError(canary)

    def fake_path(_name):
        if fault == "path":
            raise PermissionError(canary)
        return FailingPath()

    pair = Pair()
    pair.stack = StubStack()
    pair.writer = Writer()
    if fault == "enter":
        del pair.writer

    async def preadmitted(*_args):
        return (
            SimpleNamespace(engine=None, observer=None, dispose=pair.dispose)
            if fault == "context"
            else pair
        )

    async def must_not_run(*_args):
        raise AssertionError("case body is beyond the held-out schema fault")

    monkeypatch.setattr(fixture, "admit_pair", preadmitted)
    if fault in ("path", "read"):
        monkeypatch.setattr(fixture, "Path", fake_path)
    try:
        asyncio.run(
            fixture.scenario((SimpleNamespace(port=5432), "fixture"), must_not_run)
        )
    except Exception as exc:
        receipt = reporter.chain(exc, owners, reporter._trusted_classes())
    else:
        pytest.fail("fixture must produce the exact held-out fault")
    assert receipt[0] == (*result, "unknown")
    assert receipt[1] == (*prior, "none" if prior[0] == "none" else "unknown")
    assert canary not in repr(receipt)
    assert (
        seen
        == {
            "context": [],
            "enter": [],
            "raw": ["raw"],
            "path": ["raw"],
            "read": ["raw", "read"],
            "ddl": ["raw", "ddl"],
            "exit": ["raw", "ddl"],
            "dual": ["raw", "ddl"],
        }[fault]
    )


def test_micro_mapping_requires_exact_code_position_and_helper():
    owners = _schema_owners()
    scenario = owners["scenario"]
    pairs = owners["schema_offsets"]
    groups = {name for _, name in pairs.values()}
    assert groups == {
        "pair_context_unresolved",
        "schema_raw_checkout",
        "schema_setup_unresolved",
        "schema_ddl_execute",
        "schema_ready_flag",
    }
    helper = owners["schema_helper"]
    [read_at] = [
        offset
        for offset, value in owners["schema_helper_offsets"].items()
        if value == (138, "schema_file_read")
    ]
    [helper_call_at] = [
        offset
        for offset, value in pairs.items()
        if value == (206, "schema_setup_unresolved")
    ]
    assert reporter.point(
        owners, [(scenario, 206, helper_call_at), (helper, 138, read_at)]
    ) == ("schema_file_read", "unknown")
    assert reporter.point(
        owners, [(scenario, 206, helper_call_at), (helper.replace(), 138, read_at)]
    ) == ("schema_setup_unresolved", "unknown")
    assert reporter.point(owners, [(helper, 138, read_at)]) == ("unknown", "unknown")
    for offset, (line, stage) in pairs.items():
        assert reporter.point(owners, [(scenario, line, offset)]) == (stage, "unknown")
        assert reporter.point(owners, [(scenario.replace(), line, offset)]) == (
            "unknown",
            "unknown",
        )
    context_at = next(
        offset
        for offset, value in pairs.items()
        if value == (203, "pair_context_unresolved")
    )
    assert reporter.point(
        owners, [(scenario, 203, context_at), (owners["pair_exit"].replace(), 202, 64)]
    ) == ("pair_context_unresolved", "unknown")
    ddl_at = next(
        offset for offset, value in pairs.items() if value[1] == "schema_ddl_execute"
    )
    assert reporter.point(owners, [(scenario, 205, ddl_at)]) == (
        "schema_setup_unresolved",
        "unknown",
    )
    assert reporter.point(owners, [(scenario, 205, 1_000_000)]) == (
        "schema_setup_unresolved",
        "unknown",
    )

    # The new role/engine cleanup has no prior schema cleanup identity.
    for line in range(223, 228):
        assert reporter.point(owners, [(scenario, line)]) == ("unknown", "unknown")


def test_traceback_depth_bound_never_uses_deeper_site():
    def recurse(depth):
        if depth:
            return recurse(depth - 1)
        raise TimeoutError("PRIVATE")

    try:
        recurse(150)
    except TimeoutError as exc:
        receipt = reporter.chain(exc, {}, reporter._trusted_classes())
    assert receipt[0] == ("unknown", "timeout", "unknown")
    assert "PRIVATE" not in repr(receipt)


def test_native_types_are_exact_not_name_or_mro():
    from asyncpg import exceptions as pg
    from sqlalchemy import exc as sa

    class DuplicateSchemaError(pg.DuplicateSchemaError):
        @property
        def orig(self):
            pytest.fail("no dynamic attribute reads")

    prior = pg.DuplicateSchemaError("PRIVATE")
    wrapper = sa.ProgrammingError("PRIVATE SQL", {}, RuntimeError("PRIVATE orig"))
    wrapper.__cause__ = prior
    assert reporter.chain(wrapper, {}, reporter._trusted_classes())[:2] == [
        ("unknown", "sqlalchemy_programming", "unknown"),
        ("unknown", "asyncpg_duplicate_schema", "unknown"),
    ]
    assert reporter.chain(
        DuplicateSchemaError("PRIVATE"), {}, reporter._trusted_classes()
    )[0] == ("unknown", "unknown", "unknown")
