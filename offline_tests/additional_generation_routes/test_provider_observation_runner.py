"""Offline harness controls. All podman/timeout/Python children are local fakes."""

import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

_RUNNER = Path("offline_tests/run_publication_f6_pg.sh")
_UMBRELLA = "--provider-observation-durable"
_FAKE = r"""
import json, os, signal, sys
from pathlib import Path
root = Path(__ROOT__)
path = root/"state"
s = json.loads(path.read_text())
case = s["case"]
def write():
    path.write_text(json.dumps(s))
def event(*f):
    s["trace"].append(f)
    write()
a = sys.argv[1:]
prog = Path(sys.argv[0]).name
if prog == "sleep":
    sys.exit(0)
if prog == "timeout":
    _, bound, *call = a
    assert bound in {"2","5","8","20"}
    os.execvp(call[0],call)
if prog == "fixture-python":
    if "-c" in a:
        s["token"] += 1
        write()
        print(f'{s["token"]:048x}')
        sys.exit(0)
    assert a[:2] == ["-B","-"]
    assert a[3] in {"--provider-observation-durable": ("persistence","runtime"),
                    "--provider-observation-cf-migration": ("cf_migration",),
                    "--provider-observation-vk-migration": ("vk_migration",)}[a[2]]
    value = os.environ["VK_FIXTURE_MARKER"]
    assert value != os.environ["VK_FIXTURE_PASSWORD"]
    event("cohort",a[3],value,os.environ["VK_FIXTURE_PORT"])
    if case in ("first-rc","first-rc-cleanup-unknown") and a[3] in ("persistence","cf_migration","vk_migration"):
        sys.exit(37)
    if case == "interrupt" and a[3] == "persistence":
        os.kill(os.getppid(),signal.SIGTERM)
    sys.exit(0)
assert prog == "podman" and a[0] == "--remote=false"
a=a[1:]
cmd,*rest=a
if cmd=="info":
    event("info")
    print("false" if case == "rootful" else "true")
elif cmd=="image":
    event("pin")
    print("invalid-image" if case == "unpinned" else "sha256:" + "d"*64)
elif cmd=="run":
    assert rest[-1]=="sha256:"+"d"*64 and "--pull=never" in rest
    assert "127.0.0.1::5432" in rest and "/var/lib/postgresql/data:rw,size=256m" in rest
    label=next(x for x in rest if x.startswith("io.catruler.observation-run="))
    s["starts"]+=1
    cid="abc"[s["starts"]-1]*64
    s["live"][cid]=label
    event("run",cid)
    if case=="bad-cid":
        Path(rest[rest.index("--cidfile")+1]).write_text("not-a-container\n")
    elif case=="launch-lost":
        sys.exit(124)
    else:
        Path(rest[rest.index("--cidfile")+1]).write_text(cid+"\n")
elif cmd=="exec":
    if "pg_isready" in rest:
        sys.exit(1 if case=="not-ready" else 0)
    assert "psql" in rest
    assert "COMMENT ON DATABASE vk_test IS" in sys.stdin.read()
elif cmd=="port":
    print("0.0.0.0:5434" if case=="wrong-bind" else f'127.0.0.1:{30400+s["starts"]}')
elif cmd=="ps":
    label=next(x.split("label=",1)[1] for x in rest if x.startswith("label="))
    for k,v in s["live"].items():
        if v==label:
            print(k)
elif cmd=="rm":
    cid=rest[-1]
    event("remove",cid)
    if case=="cleanup-failed":
        sys.exit(125)
    del s["live"][cid]
    write()
elif cmd=="container":
    assert rest[0]=="exists"
    cid=rest[1]
    event("confirm-gone",cid)
    sys.exit(125 if case in ("cleanup-unknown","first-rc-cleanup-unknown") else 0 if cid in s["live"] else 1)
else:
    raise AssertionError((cmd,rest))
"""


def run(tmp_path, case, *args):
    fake = "#!/usr/bin/python3\n" + _FAKE.replace("__ROOT__", repr(str(tmp_path)))
    (tmp_path / "state").write_text(
        json.dumps(dict(case=case, trace=[], token=0, starts=0, live={}))
    )
    for tool in ("fixture-python", "podman", "timeout", "sleep"):
        p = tmp_path / tool
        p.write_text(fake)
        p.chmod(0o700)
    env = os.environ | {
        "PATH": f"{tmp_path}:/usr/bin:/bin",
        "FR6_PYTHON": str(tmp_path / "fixture-python"),
    }
    process = subprocess.run(
        ["bash", str(_RUNNER), *args],
        env=env,
        text=True,
        capture_output=True,
        timeout=12,
        check=False,
    )
    return process, json.loads((tmp_path / "state").read_text())


def test_umbrella_runs_serial_with_one_pin_distinct_db_and_cleanup(tmp_path):
    p, s = run(tmp_path, "ok", _UMBRELLA)
    assert p.returncode == 0 and s["starts"] == 2 and not s["live"]
    order = [item[0] for item in s["trace"]]
    assert order == [
        "info",
        "pin",
        "run",
        "cohort",
        "remove",
        "confirm-gone",
        "run",
        "cohort",
        "remove",
        "confirm-gone",
    ]
    first, second = (item for item in s["trace"] if item[0] == "cohort")
    assert (first[1], second[1]) == ("persistence", "runtime") and first[2] != second[2]
    assert first[3] != second[3]
    assert "both fixtures removed" in p.stdout


@pytest.mark.parametrize(
    "case,rc,started,cohort",
    [
        ("rootful", 1, 0, False),
        ("unpinned", 1, 0, False),
        ("launch-lost", 124, 1, False),
        ("bad-cid", 1, 1, False),
        ("not-ready", 1, 1, False),
        ("wrong-bind", 1, 1, False),
        ("first-rc", 37, 1, True),
        ("first-rc-cleanup-unknown", 37, 1, True),
        ("cleanup-failed", 1, 1, True),
        ("cleanup-unknown", 1, 1, True),
        ("interrupt", 143, 1, True),
    ],
)
def test_failure_never_starts_second_or_claims_full_success(
    tmp_path, case, rc, started, cohort
):
    p, s = run(tmp_path, case, _UMBRELLA)
    assert (p.returncode, s["starts"]) == (rc, started)
    assert [item[1] for item in s["trace"] if item[0] == "cohort"] == (
        ["persistence"] if cohort else []
    )
    assert "both fixtures removed" not in p.stdout
    assert f"runtime: NOT_RUN (persistence not verified; rc={rc})" in p.stderr
    if not started:
        assert f"persistence: NOT_RUN (preflight failed; rc={rc})" in p.stderr
    if started:
        assert sum(item[0] == "remove" for item in s["trace"]) == 1
        assert sum(item[0] == "confirm-gone" for item in s["trace"]) == 1
    assert bool(s["live"]) == (case == "cleanup-failed")


@pytest.mark.parametrize(
    "args",
    [
        (_UMBRELLA, "runtime"),
        ("--provider-observation-runtime",),
        ("--provider-observation-persistence",),
        ("--provider-observation-cf-migration", "cf_migration"),
        ("--provider-observation-vk-migration", "vk_migration"),
    ],
)
def test_private_cohorts_not_publicly_addressable(tmp_path, args):
    p, s = run(tmp_path, "ok", *args)
    assert p.returncode != 0 and s["trace"] == []


_IDS = [
    "test_populated_migration_and_restrict_revert_preserve_authority",
    "test_exact_login_acl_epoch_caps_and_cross_scope",
    "test_exact_replay_pruning_keeps_watermark_and_clock_sessions",
    "test_detached_lane_ack_retry_loss_and_protected_parameters",
    "test_optional_lane_cancelled_sink_has_bounded_inflight_and_retains_batch",
    "test_matching_source_writes_once_and_other_scope_neither_drains_nor_writes",
]


@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "reordered",
        "omitted",
        "extra",
        "duplicate",
        "skip",
        "xfail",
        "incomplete",
    ],
)
def test_embedded_pytest_census_is_exact_and_fail_closed(fault, capsys):
    py = _RUNNER.read_text().split("<<'PYTEST'\n", 1)[1].split("\nPYTEST", 1)[0]
    scope = {}
    path = "f6_tests/test_provider_observation_persistence_pg.py"
    exact = [path + "::" + test for test in _IDS]

    def pytest_main(args, plugins):
        order = list(exact)
        if fault == "reordered":
            order.reverse()
        elif fault == "omitted":
            order.pop()
        elif fault == "extra":
            order.append(path + "::unexpected")
        elif fault == "duplicate":
            order[-1] = order[0]
        for node in order:
            scope["pytest_itemcollected"](SimpleNamespace(nodeid=node))
            for phase in ("setup", "call", "teardown"):
                if fault == "incomplete" and phase == "teardown" and node == order[-1]:
                    continue
                params = dict(
                    nodeid=node, when=phase, passed=fault != "skip" or phase != "call"
                )
                if fault == "xfail" and phase == "call":
                    params["wasxfail"] = "simulated"
                scope["pytest_runtest_logreport"](SimpleNamespace(**params))
        return 0

    with (
        patch("sys.argv", ["-", _UMBRELLA, "persistence"]),
        patch.dict("sys.modules", {"pytest": SimpleNamespace(main=pytest_main)}),
    ):
        if fault == "none":
            exec(py, scope)
            assert "persistence 6" in capsys.readouterr().out
        else:
            with pytest.raises(SystemExit, match="ordinary passes"):
                exec(py, scope)


@pytest.mark.parametrize("native", [1, 2, 3, 4, 5])
def test_embedded_selected_cohort_preserves_native_pytest_status(native, capsys):
    py = _RUNNER.read_text().split("<<'PYTEST'\n", 1)[1].split("\nPYTEST", 1)[0]
    with (
        patch("sys.argv", ["-", _UMBRELLA, "persistence"]),
        patch.dict(
            "sys.modules", {"pytest": SimpleNamespace(main=lambda *a, **k: native)}
        ),
    ):
        with pytest.raises(SystemExit) as result:
            exec(py, {})
    assert type(result.value.code) in (int,) and result.value.code == native
    assert "native pytest status" in capsys.readouterr().err


def test_embedded_existing_modes_preserve_prior_failure_receipt():
    py = _RUNNER.read_text().split("<<'PYTEST'\n", 1)[1].split("\nPYTEST", 1)[0]
    with (
        patch("sys.argv", ["-", "--modelscope-durable", ""]),
        patch.dict("sys.modules", {"pytest": SimpleNamespace(main=lambda *a, **k: 4)}),
    ):
        with pytest.raises(SystemExit, match="ordinary passes"):
            exec(py, {})


@pytest.mark.parametrize(
    "case,rc", [("ok", 0), ("first-rc", 37), ("cleanup-unknown", 1)]
)
@pytest.mark.parametrize("kind", ["cf", "vk"])
def test_provider_migration_uses_one_owned_fixture_and_preserves_receipt(
    tmp_path, case, rc, kind
):
    p, s = run(tmp_path, case, f"--provider-observation-{kind}-migration")
    assert p.returncode == rc and s["starts"] == 1
    assert [item[0] for item in s["trace"]] == [
        "info",
        "pin",
        "run",
        "cohort",
        "remove",
        "confirm-gone",
    ]
    assert [item[1] for item in s["trace"] if item[0] == "cohort"] == [
        f"{kind}_migration"
    ]
    assert ("owned fixture removed" in p.stdout) is (rc == 0)
    assert ("incomplete" in p.stderr) is (rc != 0)
