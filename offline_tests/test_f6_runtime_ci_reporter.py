"""Run actual pytest subprocesses; never exercise a live fixture or credential."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from offline_tests.f6_runtime_ci_reporter import _NODES

_ROOT = Path(__file__).resolve().parents[1]
_FILE = "f6_tests/test_generation_quarantine.py"
_MARKER = "F6_CI_PRIVATE_SENTINEL"
_ENTRY = """
import os, sys
import pytest
from offline_tests.f6_runtime_ci_reporter import run, seal_output
f = sys.argv[1]
style = sys.argv[2]
args = ['-q', '--tb=no', '-c', '/dev/null', '--rootdir=.', '--noconftest', '-p',
        'no:cacheprovider', '-o', 'xfail_strict=true', f]
if style == 'normal':
    raise SystemExit(pytest.main(args))
output = seal_output()
if style == 'incomplete':
    pytest.main = lambda *a, **k: None
if style == 'invalid':
    def invalidate(*a, **kw):
        raise RuntimeError(os.environ['FAKE_SECRET'])
    pytest.main = invalidate
raise SystemExit(run(args, [], output))
"""


def _run(tmp_path, source, style="safe"):
    path = tmp_path / _FILE
    path.parent.mkdir(exist_ok=True)
    path.write_text(source)
    env = {
        "PATH": os.defpath,
        "HOME": str(tmp_path),
        "PYTHONPATH": os.pathsep.join(
            (str(_ROOT), str(Path(pytest.__file__).resolve().parents[1]))
        ),
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        "FAKE_SECRET": _MARKER,
    }
    result = subprocess.run(
        [sys.executable, "-B", "-c", _ENTRY, _FILE, style],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    if style != "normal":
        assert _MARKER not in (result.stdout + result.stderr)
        assert not result.stderr
        assert all(
            line.startswith("F6_DIAG_V1 ") for line in result.stdout.splitlines()
        )
    return result


def test_exact_alias_census():
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-c",
            "/dev/null",
            "--rootdir=.",
            "--noconftest",
            "-p",
            "no:cacheprovider",
            "-p",
            "pytest_asyncio.plugin",
            _FILE,
        ],
        cwd=_ROOT,
        env={**os.environ, "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"},
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0
    assert {
        line for line in result.stdout.splitlines() if line.startswith(_FILE + "::")
    } == _NODES.keys()
    assert set(_NODES.values()) == {f"Q{i:02d}" for i in range(1, 31)}


def test_dual_error_output_and_class_lookalike(tmp_path):
    result = _run(
        tmp_path,
        """
import atexit, logging, os, sys, pytest
s = os.environ['FAKE_SECRET']
atexit.register(print, s)
@pytest.fixture
def ready():
    yield
    raise TimeoutError(s)
def test_additive_schema_parity(ready, capsys):
    print(s); print(s, file=sys.stderr)
    assert capsys.readouterr().out == s + '\\n'
    logging.error(s)
    os.write(2, s.encode())
    raise AssertionError(s)
def test_F6_CI_PRIVATE_SENTINEL():
    custom = type('AssertionError', (Exception,), {'__module__': 'builtins'})
    raise custom(s)
""",
    )
    assert result.returncode == 1
    assert result.stdout.splitlines() == [
        "F6_DIAG_V1 start",
        "F6_DIAG_V1 case=Q01 phase=call outcome=fail class=assertion",
        "F6_DIAG_V1 case=Q01 phase=teardown outcome=fail class=timeout",
        "F6_DIAG_V1 case=unmapped phase=call outcome=fail class=unknown",
        "F6_DIAG_V1 final pytest_rc=1",
    ]


def test_setup_skip_xfail_and_parameter_not_admitted(tmp_path):
    result = _run(
        tmp_path,
        """
import os, pytest
s = os.environ['FAKE_SECRET']
@pytest.fixture
def fails():
    raise RuntimeError(s)
@pytest.mark.parametrize('case',[1], ids=[s])
def test_quarantine_exact_expired_failure(case, fails):
    raise AssertionError(s)
@pytest.mark.skip(reason=s)
def test_skip():
    pass
@pytest.mark.xfail(reason=s)
def test_xfail():
    raise ValueError(s)
@pytest.mark.xfail(reason=s, strict=False)
def test_xpass():
    pass
""",
    )
    assert result.returncode == 1
    assert "case=unmapped phase=setup outcome=fail class=runtime" in result.stdout
    assert "case=unmapped phase=setup outcome=skip class=skip" in result.stdout
    assert "case=unmapped phase=call outcome=xfail class=value" in result.stdout
    assert "case=unmapped phase=call outcome=xpass class=unknown" in result.stdout


@pytest.mark.parametrize(
    ("source", "style", "rc", "wanted"),
    [
        (
            "import os; raise RuntimeError(os.environ['FAKE_SECRET'])",
            "safe",
            2,
            "phase=collection",
        ),
        ("def test_ok(): pass", "incomplete", 3, "final status=incomplete"),
        ("def test_ok(): pass", "invalid", 3, "final status=plugin_or_runner_error"),
        (
            "import os, signal; os.kill(os.getpid(), signal.SIGKILL)",
            "safe",
            -9,
            "F6_DIAG_V1 start\n",
        ),
    ],
)
def test_no_false_success(tmp_path, source, style, rc, wanted):
    result = _run(tmp_path, source, style)
    assert result.returncode == rc
    assert wanted in result.stdout
    if rc == -9:
        assert result.stdout == wanted


def test_reporting_is_bounded_and_opt_out_still_normal(tmp_path):
    result = _run(
        tmp_path,
        """
import os, pytest
@pytest.mark.parametrize('case', range(51), ids=lambda i: os.environ['FAKE_SECRET']+str(i))
def test_many(case):
    raise ValueError(os.environ['FAKE_SECRET'])
""",
    )
    assert result.returncode == 1
    assert result.stdout.count("case=unmapped") == 48
    assert result.stdout.count("truncated") == 1

    source = "def test_ok(): pass"
    normal = _run(tmp_path, source, style="normal")
    safe = _run(tmp_path, source)
    assert normal.returncode == safe.returncode == 0
    assert "1 passed" in normal.stdout and "F6_DIAG" not in normal.stdout
    assert safe.stdout == "F6_DIAG_V1 start\nF6_DIAG_V1 final pytest_rc=0\n"
