"""Diagnostic controller and reporter with genuine pytest child processes."""

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from offline_tests import f6_runtime_ci_reporter as diag

_ROOT = Path(__file__).resolve().parents[1]
_SECRET = "SYNTHETIC_F6_DIAG_PRIVATE_SENTINEL"
_ENTRY = """
import os, sys
from pathlib import Path
from offline_tests import f6_runtime_ci_reporter as d
output = d.seal_output()
root = Path.cwd()
style = sys.argv[1]
if style != 'real':
    d.BLOB = d.fixture_blob(root) if style != 'altered' else '0' * 40
    ordered = [(d.FOCAL, 'T001')]
    if style == 'extraneous':
        ordered.append((d.FOCAL+'[extra]','T002'))
    if style == 'duplicate':
        ordered.append((d.FOCAL,'T002'))
    if style == 'missing':
        ordered = []
    if style == 'nonfocal':
        ordered = [(d.FOCAL,'T001'), (d.FIXTURE+'::test_other','T002')]
    d.load_map = lambda label: {'files': {d.FIXTURE:d.BLOB}, 'cases':ordered}
args = ['-q', '--tb=no', '-c', '/dev/null', '--rootdir=.', '--noconftest',
        '-p','no:cacheprovider', '-p','pytest_asyncio.plugin']
if style == 'real':
    args.extend(dict.fromkeys(node.partition('::')[0] for node,_ in d.load_map('B')['cases']))
    args.insert(0, '--collect-only')
elif style == 'nonfocal':
    args.append(d.FIXTURE)
else:
    args.append(d.FOCAL)
rc, valid = d.run(args, [], output, root, 'B')
d.emit(output, 'verified' if valid else 'unverified')
raise SystemExit(rc)
"""
_HEADER = """
import asyncio, atexit, logging, os, sys, warnings
import pytest
from sqlalchemy.exc import MultipleResultsFound, NoResultFound
S = os.environ.get('SYNTHETIC_ONLY', 'missing')
atexit.register(print, S)
"""


def _case(line=382, exception="AssertionError", *, lookalike=False, teardown=False):
    lines = _HEADER.strip().splitlines()
    if teardown:
        lines += [
            "@pytest.fixture",
            "def finish():",
            "    yield",
            "    raise RuntimeError(S)",
        ]
    lines += [""] * (334 - len(lines))
    lines += [
        "@pytest.mark.parametrize('case',['lost_reserve_ack'])",
        f"def {diag.FUNCTION}(case{',finish' if teardown else ''}):",
        "    pass",
        "    async def check():",
        "        print(S); os.write(2, S.encode()); logging.warning(S); warnings.warn(S)",
    ]
    lines += [""] * (line - 1 - len(lines))
    lines += [f"        raise {exception}(S)"]
    if lookalike:
        # Same exact source filename and line, different code object.
        lines += [
            "    foreign = {}",
            f"    exec(compile('\\n' * {line-1}+'raise AssertionError(S)', __file__, 'exec'), {'{'}'S': S{'}'}, foreign)",
        ]
    else:
        lines += ["    asyncio.run(check())"]
    return "\n".join(lines) + "\n"


def _child(tmp_path, source=None, style="fixture"):
    cwd = tmp_path
    if source is not None:
        fixture = tmp_path / diag.FIXTURE
        fixture.parent.mkdir()
        fixture.write_text(source)
    elif style == "real":
        cwd = _ROOT
    env = {
        "HOME": str(tmp_path),
        "PATH": os.defpath,
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        "PYTHONPATH": os.pathsep.join(
            (str(_ROOT), str(Path(pytest.__file__).resolve().parents[1]))
        ),
        "SYNTHETIC_ONLY": _SECRET,
    }
    out = subprocess.run(
        [sys.executable, "-B", "-c", _ENTRY, style],
        cwd=cwd,
        env=env,
        text=True,
        capture_output=True,
        check=False,
        timeout=30,
    )
    assert _SECRET not in out.stdout + out.stderr
    assert "\x1b" not in out.stdout + out.stderr
    assert not out.stderr
    return out


def test_real_approved_fixture_selects_actual_rewritten_code(tmp_path):
    actual = _child(tmp_path, style="real")
    assert actual.returncode == 0
    assert actual.stdout.splitlines() == ["F6_DIAG_V3 start", "F6_DIAG_V3 verified"]


# Independent oracle for inclusive boundaries, not derived from reporter table.
@pytest.mark.parametrize(
    ("line", "point"),
    [
        (373, "unknown"),
        (374, "reserve_stub_setup"),
        (381, "reserve_stub_setup"),
        (382, "worker_status"),
        (383, "diagnostic_query_or_cardinality"),
        (390, "diagnostic_query_or_cardinality"),
        (391, "unknown"),
        (400, "diagnostic_tuple"),
        (401, "wire_count"),
        (402, "reservation"),
        (406, "reservation"),
        (407, "second_tick"),
        (408, "wire_count"),
        (409, "privacy"),
        (411, "privacy"),
        (412, "unknown"),
        (413, "unknown"),
    ],
)
def test_exact_checkpoints_from_genuine_pytest_traceback(tmp_path, line, point):
    # Early test lines use the same pinned code object's entry and origins:
    # omit side effects on line 339 for checkpoints that would precede it.
    actual = _child(tmp_path, _case(line))
    assert actual.returncode == 1
    assert f"phase=call outcome=failed point={point}" in actual.stdout


@pytest.mark.parametrize(
    ("exception", "reason"),
    [
        ("NoResultFound", "no_result"),
        ("MultipleResultsFound", "multiple_results"),
        (
            "type('NoResultFound',(Exception,),{'__module__':'sqlalchemy.exc'})",
            "unknown",
        ),
    ],
)
def test_sql_class_identity_only(tmp_path, exception, reason):
    actual = _child(tmp_path, _case(390, exception))
    assert actual.returncode == 1
    assert f"point=diagnostic_query_or_cardinality class={reason}" in actual.stdout


def test_lookalike_same_filename_is_not_attributed(tmp_path):
    actual = _child(tmp_path, _case(382, lookalike=True))
    assert actual.returncode == 1
    assert "phase=call outcome=failed point=unknown class=assertion" in actual.stdout


def test_two_failing_phases_and_raw_sinks(tmp_path):
    actual = _child(tmp_path, _case(382, teardown=True))
    assert actual.returncode == 1
    assert "phase=call outcome=failed point=worker_status" in actual.stdout
    assert "phase=teardown outcome=failed point=unknown" in actual.stdout


def test_altered_git_blob_never_classified(tmp_path):
    actual = _child(tmp_path, _case(), "altered")
    assert actual.returncode == 4
    assert "phase=collection outcome=identity" in actual.stdout
    assert "phase=call" not in actual.stdout and "unverified" in actual.stdout


def test_source_symlink_rejected(tmp_path):
    fixture = tmp_path / diag.FIXTURE
    fixture.parent.mkdir()
    target = tmp_path / "synthetic.txt"
    target.write_text(_SECRET)
    fixture.symlink_to(target)
    with pytest.raises(ValueError):
        diag.fixture_blob(tmp_path)


_IMAGE = "a" * 64
_DIGEST = "sha256:" + "b" * 64


def _result(cid, rc, count, *, valid=True):
    label = "parent" if count == 258 else "B"
    alias = diag.load_map(label)["cases"][0][1]
    event = (
        f"F6_DIAG_V3 event alias={alias} phase=call outcome=failed point=unknown class=unknown\n"
        if rc
        else ""
    )
    return (
        f"F6_DIAG_V3 pg image={_IMAGE} cid={cid}\n"
        "F6_DIAG_V3 start\n"
        f"{event}"
        f"F6_DIAG_V3 final pytest_rc={rc} shell_rc={rc} census={'pass' if rc==0 else 'fail'} "
        f"count={count} identity={'ok' if valid else 'unknown'}\n"
    ).encode()


@pytest.mark.parametrize(
    "bad", ["no_eof", "altered", "interrupt", "oversize", "raw", "non_ascii"]
)
def test_wrapper_drops_incomplete_or_raw_output(bad):
    packet = _result("c" * 64, 0, 258)
    substitutions = {
        "no_eof": packet[:-1],
        "altered": packet.replace(b"identity=ok", b"identity=unknown"),
        "interrupt": packet.splitlines(keepends=True)[0],
        "oversize": packet + b"x" * 8192,
        "raw": packet.replace(b"F6_DIAG_V3 start", _SECRET.encode()),
        "non_ascii": packet.replace(b"start", b"\xffstart"),
    }
    assert diag._safe_result(substitutions[bad], 0, 258, _IMAGE, {"T001"}) is None


@pytest.mark.parametrize(
    "case",
    [
        "both_pass",
        "parent_failed",
        "parent_lost",
        "b_failed",
        "b_fake_exit",
        "same_db",
        "parent_source",
        "b_source",
        "both_failed",
        "signal",
    ],
)
def test_paired_controller_runs_both_full_and_keeps_native_outcomes(
    monkeypatch, tmp_path, capsys, case
):
    roots = {"parent": tmp_path / "p", "B": tmp_path / "b"}
    launches = []

    def source(root, label):
        assert root == roots[label]
        if (case, label) in (("parent_source", "parent"), ("b_source", "B")):
            raise ValueError(_SECRET)
        return diag.SOURCES[label]

    def invoke(args, **kw):
        label, scope = args[-2:]
        assert scope == "full"
        assert kw["env"]["FR6_DIAG_SOURCE"] == str(roots[label])
        assert (
            kw["env"]["FR6_DIAG_IMAGE"] == _IMAGE
            and kw["env"]["FR6_DIAG_DIGEST"] == _DIGEST
        )
        launches.append((label, scope))
        cid = ("c" if case == "same_db" else str(len(launches))) * 64
        rc = 0
        if label == "parent" and case in ("parent_failed", "both_failed"):
            rc = 1
        if label == "B" and case in ("b_failed", "both_failed"):
            rc = 2
        data = _result(cid, rc, diag.expected_count(label))
        if case == "parent_lost" and label == "parent":
            data = _SECRET.encode()
        if case == "b_fake_exit" and label == "B":
            rc = 5
        if case == "signal" and label == "parent":
            rc = -9
        kw["stdout"].write(data)
        return SimpleNamespace(returncode=rc)

    monkeypatch.setattr(diag, "source_identity", source)
    monkeypatch.setattr(diag.subprocess, "run", invoke)
    actual = diag.run_matched(tmp_path / "runner", roots, _IMAGE, _DIGEST)
    expected = [("parent", "full"), ("B", "full")]
    if case == "parent_source":
        expected = expected[1:]
    if case == "b_source":
        expected = expected[:1]
    assert launches == expected
    assert actual == {
        "both_pass": 0,
        "b_failed": 2,
        "b_fake_exit": 5,
        "signal": 137,
    }.get(case, 1)
    report = capsys.readouterr().out
    assert _SECRET not in report and "${{" not in report
    assert (
        "lane label=parent scope=full" in report and "lane label=B scope=full" in report
    )


def test_full_checkpoint_map_and_object_identity():
    reference = {
        **{
            line: "reserve_stub_setup"
            for line in (374, 375, 376, 377, 378, 379, 380, 381)
        },
        382: "worker_status",
        **{
            line: "diagnostic_query_or_cardinality"
            for line in (383, 384, 385, 386, 387, 388, 389, 390)
        },
        400: "diagnostic_tuple",
        401: "wire_count",
        **{line: "reservation" for line in (402, 403, 404, 405, 406)},
        407: "second_tick",
        408: "wire_count",
        409: "privacy",
        410: "privacy",
        411: "privacy",
    }
    assert diag.CHECKPOINTS == reference
    needle = compile("raise ValueError()", "/synthetic/same/path", "exec")
    replica = compile("raise ValueError()", "/synthetic/same/path", "exec")
    assert needle is not replica and needle == replica
    from types import SimpleNamespace as Record

    for line in range(368, 418):

        def frame(code):
            return Record(lineno=line - 1, frame=Record(code=Record(raw=code)))

        out = diag.checkpoint(needle, [frame(needle)], ValueError, ())
        assert out == (reference.get(line, "unknown"), "unknown")
        assert diag.checkpoint(needle, [frame(replica)], ValueError, ()) == (
            "unknown",
            "unknown",
        )


@pytest.mark.parametrize(
    "event", ["setup_failure", "setup_skip", "xfail", "kill", "collect_error"]
)
def test_genuine_nonordinary_pytest_phase_and_crash(tmp_path, event):
    if event == "collect_error":
        body = "import os\nraise RuntimeError(os.environ['SYNTHETIC_ONLY'])\n"
    else:
        body = _case()
        lines = body.splitlines()
        if event in ("setup_failure", "setup_skip"):
            lines[329:333] = [
                "@pytest.fixture",
                "def intercept():",
                "    print(S)",
                (
                    "    pytest.skip(S)"
                    if event == "setup_skip"
                    else "    raise RuntimeError(S)"
                ),
            ]
            lines[335] = f"def {diag.FUNCTION}(case, intercept):"
        elif event == "xfail":
            lines[333] = "@pytest.mark.xfail(reason=S)"
        else:
            lines[381] = "        os.kill(os.getpid(), 9)"
        body = "\n".join(lines) + "\n"
    outcome = _child(tmp_path, body)
    if event == "kill":
        assert outcome.returncode == -9
        assert outcome.stdout == "F6_DIAG_V3 start\n"
    elif event == "collect_error":
        assert outcome.returncode in (2, 4)
        assert "phase=collection outcome=failed" in outcome.stdout
        assert "unverified" in outcome.stdout
    elif event == "setup_failure":
        assert outcome.returncode == 1
        assert "phase=setup outcome=failed" in outcome.stdout
    elif event == "setup_skip":
        assert outcome.returncode == 0
        assert "phase=setup outcome=skip" in outcome.stdout
    else:
        assert outcome.returncode == 0
        assert "phase=call outcome=xfail" in outcome.stdout


@pytest.mark.parametrize("bad", ["extraneous", "duplicate", "missing"])
def test_ordered_map_mismatch_stops_body(tmp_path, bad):
    actual = _child(tmp_path, _case(), bad)
    assert actual.returncode == 4
    assert "event alias=T000 phase=collection outcome=identity" in actual.stdout
    assert "phase=call" not in actual.stdout


def test_nonfocal_failure_keeps_alias_with_unknown_class_and_point(tmp_path):
    source = _case().replace("raise AssertionError(S)", "return")
    source += "\ndef test_other():\n    raise type('AssertionError',(Exception,),{'__module__':'builtins'})(S)\n"
    actual = _child(tmp_path, source, "nonfocal")
    assert actual.returncode == 1
    assert (
        "alias=T002 phase=call outcome=failed point=unknown class=unknown"
        in actual.stdout
    )
    assert "alias=T001 phase=call" not in actual.stdout


def test_exact_alias_sharing_and_changed_fixture_separation():
    parent = diag.load_map("parent")
    candidate = diag.load_map("B")
    reference = dict(parent["cases"])
    b = dict(candidate["cases"])
    assert len(reference) == 258 and len(b) == 284
    assert reference[diag.FOCAL] == b[diag.FOCAL]
    assert len(set(reference.values()) | set(b.values())) == 352
    for node in reference.keys() & b.keys():
        file = node.partition("::")[0]
        assert (reference[node] == b[node]) == (
            parent["files"][file] == candidate["files"][file]
        )


def test_altered_literal_map_file_fail_closed(tmp_path, monkeypatch):
    changed = tmp_path / "synthetic.json"
    changed.write_bytes(diag._MAP.read_bytes() + b" ")
    monkeypatch.setattr(diag, "_MAP", changed)
    with pytest.raises(ValueError, match="map identity"):
        diag.load_map("B")


def test_receipt_rejects_repeated_case_phase_missing_or_unmapped_alias():
    aliases = {alias for _, alias in diag.load_map("B")["cases"]}
    packet = _result("c" * 64, 1, 284)
    image, start, event, tail = packet.splitlines(keepends=True)
    assert diag._safe_result(packet, 1, 284, _IMAGE, aliases)
    for rejected in (
        image + start + tail,
        image + start + event + event + tail,
        image + start + event.replace(b"alias=T", b"alias=X") + tail,
        image + start + event + tail.replace(b"count=284", b"count=0"),
    ):
        assert diag._safe_result(rejected, 1, 284, _IMAGE, aliases) is None
