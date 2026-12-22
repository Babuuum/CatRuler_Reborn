"""Offline controls for the ordinary runtime reporter, no PG or test bodies."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from offline_tests import f6_ci_runtime_reporter as reporter


def test_ordered_map_retains_stable_failure_aliases():
    files, aliases = reporter.load_map()
    assert len(aliases) == 324
    for node, alias in (
        (reporter.Q + "::" + reporter.QN + "[storage]", "T246"),
        (reporter.Q + "::" + reporter.QN + "[lost_reserve_ack]", "T247"),
        (reporter.T + "::" + reporter.TN + "[none]", "T662"),
        (reporter.T + "::" + reporter.TN + "[exact_08003]", "T663"),
    ):
        assert aliases[node] == alias
    assert len(files) == 13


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
            [("scenario", 183), ("admit", 225), ("open", 187)],
            ("writer_connect", "scenario"),
        ),
        (
            [("scenario", 183), ("admit", 225), ("open", 191)],
            ("observer_connect", "scenario"),
        ),
        (
            [("scenario", 183), ("admit", 225), ("open", 193)],
            ("writer_identity", "scenario"),
        ),
        (
            [("scenario", 183), ("admit", 225), ("open", 195)],
            ("observer_identity", "scenario"),
        ),
        (
            [("t_check", 358), ("scenario", 183), ("admit", 262), ("open", 187)],
            ("fresh_writer_connect", "synthetic"),
        ),
        (
            [("scenario", 183), ("admit", 233), ("unwind", 216), ("dispose", 207)],
            ("unwind_dispose", "scenario"),
        ),
        ([("scenario", 183), ("admit", 242)], ("recovery_gate", "scenario")),
        ([("scenario", 183), ("admit", 260)], ("unknown", "scenario")),
        (
            [("scenario", 183), ("admit", 258), ("owned_proof", 106)],
            ("proof_before", "owned_controller"),
        ),
        (
            [("scenario", 183), ("admit", 263), ("owned_proof", 106)],
            ("proof_after", "owned_controller"),
        ),
        (
            [("t_check", 358), ("scenario", 183), ("admit", 258), ("t_prove", 366)],
            ("synthetic_proof", "synthetic"),
        ),
        ([("t_check", 361)], ("synthetic_recovery_assertion", "synthetic")),
        ([("scenario", 188)], ("schema_setup", "unknown")),
        ([("scenario", 210), ("verify", 154)], ("schema_cleanup_identity", "unknown")),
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
