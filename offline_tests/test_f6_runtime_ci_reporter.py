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
if not style.startswith('real'):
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
    def graph(root, item):
        if d.fixture_blob(root) != d.BLOB:
            raise ValueError("fixture blob")
        outer = item.obj.__code__
        result = {'outer': outer, 'check': d._nested(outer, 'check', 338)}
        for name in ('scenario','verify','setup','seed'):
            obj = getattr(item.module, 'fixture_'+name, None)
            if obj is not None:
                result[name] = obj.__code__
        return result
    d.verified_graph = graph
args = ['-q', '--tb=no', '-c', '/dev/null', '--rootdir=.', '--noconftest',
        '-p','no:cacheprovider', '-p','pytest_asyncio.plugin']
if style.startswith('real'):
    args.extend(dict.fromkeys(node.partition('::')[0] for node,_ in d.load_map('B')['cases']))
    args.insert(0, '--collect-only')
elif style == 'nonfocal':
    args.append(d.FIXTURE)
else:
    args.append(d.FOCAL)
class Tamper:
    def pytest_collection_modifyitems(self,items):
        if style in ('real_alias','real_clone','real_blob'):
            item = next(i for i in items if i.nodeid == d.FOCAL)
            if style == 'real_alias':
                item.module.setup = item.module.scenario
            elif style == 'real_clone':
                item.module.scenario.__code__ = item.module.scenario.__code__.replace()
            else:
                d.STAGE_BLOBS[d.VK_HELPER] = '0'*40
rc, valid = d.run(args, [Tamper()], output, root, 'B')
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
    elif style.startswith("real"):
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
    assert actual.stdout.splitlines() == ["F6_DIAG_V4 start", "F6_DIAG_V4 verified"]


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
    assert f"phase=call outcome=failed primary_point={point}" in actual.stdout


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
    assert (
        f"point=diagnostic_query_or_cardinality primary_class={reason}" in actual.stdout
    )


def test_lookalike_same_filename_is_not_attributed(tmp_path):
    actual = _child(tmp_path, _case(382, lookalike=True))
    assert actual.returncode == 1
    assert (
        "phase=call outcome=failed primary_point=unknown primary_class=assertion"
        in actual.stdout
    )


def test_two_failing_phases_and_raw_sinks(tmp_path):
    actual = _child(tmp_path, _case(382, teardown=True))
    assert actual.returncode == 1
    assert "phase=call outcome=failed primary_point=worker_status" in actual.stdout
    assert "phase=teardown outcome=failed primary_point=unknown" in actual.stdout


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
        f"F6_DIAG_V4 event alias={alias} phase=call outcome=failed primary_point=unknown primary_class=unknown prior1_point=none prior1_class=none prior2_point=none prior2_class=none\n"
        if rc
        else ""
    )
    return (
        f"F6_DIAG_V4 pg image={_IMAGE} cid={cid}\n"
        "F6_DIAG_V4 start\n"
        f"{event}"
        f"F6_DIAG_V4 final pytest_rc={rc} shell_rc={rc} census={'pass' if rc==0 else 'fail'} "
        f"count={count} identity={'ok' if valid else 'unknown'}\n"
    ).encode()


@pytest.mark.parametrize(
    "bad", ["no_eof", "altered", "interrupt", "oversize", "raw", "non_ascii"]
)
def test_wrapper_drops_incomplete_or_raw_output(bad):
    packet = _result("c" * 64, 0, 284)
    substitutions = {
        "no_eof": packet[:-1],
        "altered": packet.replace(b"identity=ok", b"identity=unknown"),
        "interrupt": packet.splitlines(keepends=True)[0],
        "oversize": packet + b"x" * 8192,
        "raw": packet.replace(b"F6_DIAG_V4 start", _SECRET.encode()),
        "non_ascii": packet.replace(b"start", b"\xffstart"),
    }
    assert diag._safe_result(substitutions[bad], 0, 284, _IMAGE, {"T001"}) is None


@pytest.mark.parametrize(
    "case", ["pass", "failure", "bad_digest", "unknown_source", "fake_exit", "signal"]
)
def test_stage_controller_one_b_lane_no_parent_or_retry(
    monkeypatch, tmp_path, capsys, case
):
    root, launches = tmp_path / "source", []

    def source(path, label):
        assert path == root and label == "B"
        if case == "unknown_source":
            raise ValueError(_SECRET)
        return diag.SOURCES[label]

    def invoke(args, **kw):
        assert args[-2:] == ["B", "full"]
        assert kw["env"]["FR6_DIAG_SOURCE"] == str(root)
        assert kw["env"]["FR6_DIAG_IMAGE"] == _IMAGE
        assert kw["env"]["FR6_DIAG_DIGEST"] == diag.PIN_DIGEST
        launches.append(tuple(args))
        rc = 2 if case == "failure" else 0
        data = _result("c" * 64, rc, 284)
        if case == "signal":
            rc = -9
        if case == "fake_exit":
            rc = 5
        kw["stdout"].write(data)
        return SimpleNamespace(returncode=rc)

    monkeypatch.setattr(diag, "source_identity", source)
    monkeypatch.setattr(diag.subprocess, "run", invoke)
    result = diag.run_stage(
        tmp_path / "runner",
        root,
        _IMAGE,
        _DIGEST if case == "bad_digest" else diag.PIN_DIGEST,
    )
    assert len(launches) == (0 if case in ("bad_digest", "unknown_source") else 1)
    assert result == {"pass": 0, "failure": 2, "fake_exit": 5, "signal": 137}.get(
        case, 1
    )
    summary = capsys.readouterr().out
    assert _SECRET not in summary and "label=parent" not in summary


def test_full_checkpoint_map_and_object_identity():
    reference = {
        361: "generation_setup",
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
    for line in range(350, 418):
        assert diag.point({"check": needle}, [(needle, line)]) == reference.get(
            line, "unknown"
        )
        assert diag.point({"check": needle}, [(replica, line)]) == "unknown"

    scenario = compile("pass", "/trusted/scenario", "exec")
    verify = compile("pass", "/trusted/verify", "exec")
    seed = compile("pass", "/trusted/seed", "exec")
    setup = compile("pass", "/trusted/setup", "exec")
    graph = {
        "check": needle,
        "scenario": scenario,
        "verify": verify,
        "seed": seed,
        "setup": setup,
    }
    spans = [
        (129, 179, "connect_identity"),
        (180, 186, "schema_setup"),
        (187, 188, "seed"),
        (189, 189, "scenario_invoke"),
        (190, 198, "postcondition"),
        (201, 204, "schema_cleanup"),
        (207, 208, "dispose"),
    ]
    for line in range(125, 215):
        correct = next(
            (label for lo, hi, label in spans if lo <= line <= hi), "unknown"
        )
        assert diag.point(graph, [(scenario, line)]) == correct
    for line in range(149, 173):
        assert diag.point(graph, [(scenario, 178), (verify, line)]) == (
            "connect_identity" if 151 <= line <= 171 else "unknown"
        )
        assert diag.point(graph, [(scenario, 203), (verify, line)]) == (
            "schema_cleanup" if 151 <= line <= 171 else "unknown"
        )
    assert diag.point(graph, [(scenario, 177), (verify, 170)]) == "unknown"
    assert diag.point(graph, [(scenario, 188), (seed, 240)]) == "seed"
    assert diag.point(graph, [(scenario, 189), (seed, 240)]) == "unknown"
    assert diag.point(graph, [(needle, 361), (setup, 31)]) == "generation_setup"
    assert diag.point(graph, [(needle, 362), (setup, 31)]) == "unknown"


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
        assert outcome.stdout == "F6_DIAG_V4 start\n"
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
        "alias=T002 phase=call outcome=failed primary_point=unknown primary_class=unknown"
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


@pytest.mark.parametrize("style", ["real_alias", "real_clone", "real_blob"])
def test_real_import_alias_clone_or_blob_substitution_stops_collection(tmp_path, style):
    result = _child(tmp_path, style=style)
    assert result.returncode == 4
    assert "phase=collection outcome=identity" in result.stdout
    assert "phase=call" not in result.stdout


def _helper_fixture(cleanup):
    lines = _HEADER.strip().splitlines()
    lines += [""] * (127 - len(lines))
    lines += ["async def fixture_scenario(check):"]
    lines += [""] * (149 - len(lines))
    lines += [
        "    async def verify_connection():",
        "        raise RuntimeError(S)",
        "    global fixture_verify",
        "    fixture_verify=verify_connection",
    ]
    lines += [""] * (177 - len(lines))
    lines += ["    " + ("pass" if cleanup else "await verify_connection()")]
    lines += [""] * (187 - len(lines))
    lines += ["    try:", "        await check()"]
    lines += [""] * (199 - len(lines))
    lines += ["    finally:"]
    lines += [""] * (202 - len(lines))
    lines += ["        await verify_connection()"]
    case = _case()
    lines += case.splitlines()[len(lines) :]
    # At collection bind the actual nested helper code without running a body.
    lines[310] = (
        "fixture_verify = type(fixture_scenario)(next(c for c in fixture_scenario.__code__.co_consts if getattr(c,'co_name',None)=='verify_connection'),globals())"
    )
    lines[-1] = "    asyncio.run(fixture_scenario(check))"
    return "\n".join(lines) + "\n"


@pytest.mark.parametrize("cleanup", [False, True])
def test_genuine_async_shared_verify_point_and_cleanup_masked_context(
    tmp_path, cleanup
):
    actual = _child(tmp_path, _helper_fixture(cleanup))
    assert actual.returncode == 1
    assert (
        "primary_point=schema_cleanup" if cleanup else "primary_point=connect_identity"
    ) in actual.stdout
    assert "primary_class=runtime" in actual.stdout
    assert (
        "prior1_point=worker_status prior1_class=assertion"
        if cleanup
        else "prior1_point=none prior1_class=none"
    ) in actual.stdout


def test_chain_slot_order_suppression_cycle_and_no_dynamic_orig():
    class MimicError(RuntimeError):
        @property
        def orig(self):
            raise AssertionError(_SECRET)

        @property
        def sqlstate(self):
            raise AssertionError(_SECRET)

        @property
        def __cause__(self):
            raise AssertionError(_SECRET)

    classes = (
        (RuntimeError, "runtime"),
        (OSError, "os"),
        (AssertionError, "assertion"),
    )
    root = MimicError(_SECRET)
    cause, ctx = OSError(_SECRET), AssertionError(_SECRET)
    BaseException.__cause__.__set__(root, cause)
    BaseException.__context__.__set__(root, ctx)
    BaseException.__context__.__set__(cause, root)
    assert diag.chain_receipt(root, None, classes) == (
        ("unknown", "unknown"),
        ("unknown", "os"),
        ("none", "none"),
    )
    hidden = RuntimeError(_SECRET)
    hidden.__context__ = ctx
    hidden.__suppress_context__ = True
    assert diag.chain_receipt(hidden, None, classes) == (
        ("unknown", "runtime"),
        ("none", "none"),
        ("none", "none"),
    )
