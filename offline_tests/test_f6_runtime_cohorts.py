"""CI lane integrity controls without running a container or using secrets."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from offline_tests import f6_ci_runtime_reporter as reporter
from offline_tests import f6_runtime_cohort_receipt as receipt

ROOT = Path(__file__).resolve().parents[1]
PAGES = {"A": 273, "B": 41, "C": 40}


def test_partition_is_complete_ordered_and_module_contiguous():
    _, aliases = reporter.load_map()
    parts = [reporter.cohort_plan(aliases, cohort) for cohort in PAGES]
    assert [len(x) for x in parts] == list(PAGES.values())
    assert sum(parts, []) == list(aliases)
    files = [{node.partition("::")[0] for node in part} for part in parts]
    assert (
        not files[0] & files[1] and not files[0] & files[2] and not files[1] & files[2]
    )
    assert parts[0][-1].startswith("f6_tests/test_retired_control.py::")
    assert parts[1][0].startswith("f6_tests/test_generation_quarantine.py::")
    assert parts[1][-1].startswith("f6_tests/test_photo_broker_integration.py::")
    assert all(
        node.startswith("f6_tests/test_pg_fixture_admission.py::") for node in parts[2]
    )
    with pytest.raises(ValueError):
        reporter.cohort_plan(aliases, "other")
    with pytest.raises(ValueError):
        reporter.cohort_plan(dict(list(aliases.items())[1:]), "A")


def _safe(cohort="A", *, final=None, after="same_running", cleanup="removed"):
    count = PAGES[cohort]
    final = final or f"pass native_rc=0 expected={count} ordinary_passed={count}"
    return (
        f"F6_RUNTIME_COHORT cohort={cohort} phase=before state=anchored\n"
        "F6_RUNTIME_V1 start\n"
        "F6_PG_RECOVERY gate=available used=0 outcome=clean\n"
        f"F6_RUNTIME_V1 final outcome={final}\n"
        f"F6_RUNTIME_COHORT cohort={cohort} phase=after state={after}\n"
        f"F6_RUNTIME_COHORT cohort={cohort} phase=cleanup state={cleanup}\n"
    ).encode()


@pytest.mark.parametrize("cohort", PAGES)
def test_safe_complete_requires_native_zero_and_exact_owned_cleanup(cohort):
    assert receipt.parse(_safe(cohort), cohort, 0)[1]
    assert not receipt.parse(_safe(cohort), cohort, 137)[1]
    assert not receipt.parse(_safe(cohort, after="stopped"), cohort, 0)[1]
    assert not receipt.parse(_safe(cohort, after="changed"), cohort, 0)[1]
    assert not receipt.parse(_safe(cohort, cleanup="unverified"), cohort, 0)[1]
    assert not receipt.parse(
        _safe(cohort, final="pass native_rc=0 expected=354 ordinary_passed=354"),
        cohort,
        0,
    )[1]


@pytest.mark.parametrize(
    "mutator",
    (
        lambda raw: raw[:-1],
        lambda raw: raw + b"PRIVATE sql://probe\n",
        lambda raw: b"PRIVATE" * 10000 + raw,
        lambda raw: raw.replace(b"start", b"start\x1b[31m"),
        lambda raw: raw.replace(b"start", b"start\v"),
        lambda raw: raw.replace(b"start", b"start\nF6_RUNTIME_V1 start"),
        lambda raw: raw.replace(b"phase=before", b"phase=after"),
        lambda raw: raw.replace(b"cohort=A", b"cohort=C"),
    ),
)
def test_invalid_unsafe_output_never_relays_raw(mutator):
    lines, ok = receipt.parse(mutator(_safe()), "A", 0)
    assert not lines and not ok


def _proof(tmp_path, *, healthy=True):
    env = {
        "PATH": "/usr/bin:/bin",
        "LANE": str(tmp_path),
        "CONTROL": str(ROOT / "offline_tests/f6_pg_owner_proof.sh"),
        "HEALTHY": "yes" if healthy else "no",
    }
    script = """
source "$CONTROL"
f6_owner_snapshot() { if [[ "$HEALTHY" == yes ]]; then printf '%s\\n' anchor; else return 1; fi; }
f6_owned_pg_stamp() { printf '%s\\n' boot; }
f6_serve_owner_proof fixed-cid fixed-image anchor boot fixed-marker "$LANE"
"""
    return subprocess.Popen(
        ["bash", "-c", script],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


N1 = b"1" * 32
N2 = b"2" * 32


def _exchange(handle, requests):
    output, error = handle.communicate(requests, timeout=6)
    assert not error
    return output


def test_controller_race_lends_one_winner_across_cohorts(tmp_path):
    one, two = _proof(tmp_path), _proof(tmp_path)
    for handle in (one, two):
        handle.stdin.write(b"before " + N1 + b"\nafter " + N2 + b"\n")
        handle.stdin.flush()
    results = [handle.communicate(timeout=6)[0] for handle in (one, two)]
    assert sorted(results) == [b"", b"ok " + N1 + b"\nok " + N2 + b"\n"]
    assert (tmp_path / "used").is_dir()


def test_denied_or_lost_reply_consumes_global_permit(tmp_path):
    assert _exchange(_proof(tmp_path, healthy=False), b"before " + N1 + b"\n") == b""
    assert (tmp_path / "used").is_dir()
    assert _exchange(_proof(tmp_path), b"before " + N2 + b"\n") == b""


def test_no_after_before_or_replay_and_new_cohort_cannot_follow(tmp_path):
    assert _exchange(_proof(tmp_path), b"after " + N1 + b"\n") == b""
    assert not (tmp_path / "used").exists()
    assert (
        _exchange(_proof(tmp_path), b"before " + N1 + b"\nafter " + N1 + b"\n")
        == b"ok " + N1 + b"\n"
    )
    assert _exchange(_proof(tmp_path), b"after " + N2 + b"\n") == b""
    assert _exchange(_proof(tmp_path), b"before " + N2 + b"\n") == b""


def test_positive_before_lost_consumer_cannot_reopen(tmp_path):
    process = _proof(tmp_path)
    assert _exchange(process, b"before " + N1 + b"\n") == b"ok " + N1 + b"\n"
    # EOF before any after. No proof and no reuse for any later session.
    assert _exchange(_proof(tmp_path), b"before " + N2 + b"\n") == b""


@pytest.mark.parametrize(
    ("fail", "rc", "runs"),
    [("", 0, "ABC"), ("A", 37, "A"), ("B", 37, "AB"), ("C", 37, "ABC")],
)
def test_parent_never_starts_next_after_native_failure_or_before_cleanup(
    tmp_path, fail, rc, runs
):
    local = tmp_path / "offline_tests"
    local.mkdir()
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name in (
        "f6_runtime_cohorts.sh",
        "f6_runtime_cohort_receipt.py",
        "f6_ci_runtime_reporter.py",
        "f6_ci_runtime_cases.json",
    ):
        shutil.copyfile(ROOT / "offline_tests" / name, local / name)
    (local / "f6_runtime_fixture_resources.sh").write_text(
        "f6_runtime_memory_ok() { cat >/dev/null; return 0; }\n"
    )
    podman = bindir / "podman"
    podman.write_text(
        "#!/usr/bin/env bash\ncase \"$2\" in info) echo true;; image) printf '%064d\\n' 0;; *) exit 99;; esac\n"
    )
    podman.chmod(0o700)
    stub = local / "run_publication_f6_pg.sh"
    stub.write_text(
        """#!/usr/bin/env bash
set -eu
cohort=$3
test ! -e active
touch active
printf '%s' "$cohort" >> order
case "$cohort" in A) n=273;; B) n=41;; C) n=40;; esac
printf 'F6_RUNTIME_COHORT cohort=%s phase=before state=anchored\\n' "$cohort"
printf '%s\\n' "F6_RUNTIME_V1 start" "F6_PG_RECOVERY gate=available used=0 outcome=clean"
if [[ "$cohort" == "$FAIL" ]]; then out=failed; rc=37; p=0; pytest_rc=1
else out=pass; rc=0; p=$n; pytest_rc=0; fi
printf 'F6_RUNTIME_V1 final outcome=%s native_rc=%s expected=%s ordinary_passed=%s\\n' "$out" "$pytest_rc" "$n" "$p"
printf 'F6_RUNTIME_COHORT cohort=%s phase=after state=same_running\\n' "$cohort"
rm -- active
printf 'F6_RUNTIME_COHORT cohort=%s phase=cleanup state=removed\\n' "$cohort"
exit "$rc"
"""
    )
    env = {
        "PATH": str(bindir) + ":/usr/bin:/bin",
        "HOME": str(tmp_path),
        "TMPDIR": str(tmp_path),
        "REVIEW_SHA": "1" * 40,
        "FR6_PYTHON": sys.executable,
        "FAIL": fail,
    }
    command = subprocess.run(
        ["bash", str(local / "f6_runtime_cohorts.sh")],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        timeout=15,
        check=False,
    )
    assert command.returncode == rc and not command.stderr
    assert (tmp_path / "order").read_text() == runs and not (
        tmp_path / "active"
    ).exists()
    for later in "ABC"[len(runs) :]:
        assert f"cohort={later} outcome=not_run".encode() in command.stdout
    assert (b"outcome=pass ordinary_passed=354" in command.stdout) is (rc == 0)
    if rc:
        assert b"outcome=failed native_rc=37" in command.stdout


def test_broken_reply_pipe_consumes_token_without_regrant(tmp_path):
    process = _proof(tmp_path)
    process.stdout.close()
    process.stdin.write(b"before " + N1 + b"\n")
    process.stdin.close()
    process.wait(timeout=6)
    assert (tmp_path / "used").is_dir()
    assert _exchange(_proof(tmp_path), b"before " + N2 + b"\n") == b""


def test_event_alias_and_enum_are_exact_not_only_safe_looking_strings():
    event = (
        b"F6_RUNTIME_V1 event alias=T246 phase=call outcome=failed "
        b"primary_stage=schema_ddl_execute primary_type=asyncpg_duplicate_schema primary_scope=unknown "
        b"prior1_stage=none prior1_type=none prior1_scope=none "
        b"prior2_stage=none prior2_type=none prior2_scope=none\n"
    )
    terminal = _safe("B", final="failed native_rc=1 expected=41 ordinary_passed=40")
    raw = terminal.replace(b"F6_PG_RECOVERY", event + b"F6_PG_RECOVERY")
    lines, ok = receipt.parse(raw, "B", 1)
    assert lines and not ok
    for bad in (
        event.replace(b"T246", b"T001"),
        event.replace(b"schema_ddl_execute", b"private_key_shaped_like_stage"),
        event.replace(b"asyncpg_duplicate_schema", b"private_key_shaped_like_type"),
    ):
        assert receipt.parse(
            terminal.replace(b"F6_PG_RECOVERY", bad + b"F6_PG_RECOVERY"), "B", 1
        ) == ((), False)


@pytest.mark.parametrize(
    ("case", "starts"),
    (
        ("rootful", 0),
        ("no_owner", 0),
        ("wrong_parent", 0),
        ("wrong_image", 0),
        ("wrong_revision", 0),
        ("wrong_active", 0),
        ("linked_owner", 0),
        ("reused", 0),
        ("exact", 1),
    ),
)
def test_direct_cohort_launch_checks_rootless_and_exact_current_parent(
    tmp_path, case, starts
):
    lane = tmp_path / "lane"
    lane.mkdir(mode=0o700)
    bin_path = tmp_path / "bin"
    bin_path.mkdir()
    podman = bin_path / "podman"
    podman.write_text(
        """#!/usr/bin/env bash
case "$2" in
  info) printf '%s\\n' info >> "$OBSERVED"; if [[ "$CASE" == rootful ]]; then echo false; else echo true; fi;;
  run) printf 'run\\n' >> "$OBSERVED"; exit 89;;
  *) printf 'unexpected\\n' >> "$OBSERVED"; exit 99;;
esac
"""
    )
    podman.chmod(0o700)
    observations = tmp_path / "observed"
    script = """
set -eu
umask 077
owner=$BASHPID
image=$(printf '%064d' 1)
planned_image=$image
rev=$REVIEW_SHA
want=A
case "$CASE" in
  wrong_parent) owner=1;;
  wrong_image) planned_image=$(printf '%064d' 2);;
  wrong_revision) rev=$(printf '%040d' 9);;
  wrong_active) want=B;;
esac
printf '%s\\n' "$want" > "$LANE/active"
if [[ "$CASE" != no_owner ]]; then
  printf '%s %s %s\\n' "$owner" "$planned_image" "$rev" > "$LANE/owner"
fi
if [[ "$CASE" == linked_owner ]]; then ln "$LANE/owner" "$LANE/extra"; fi
if [[ "$CASE" == reused ]]; then mkdir "$LANE/start-A"; fi
rc=0
bash "$RUNNER" --runtime-durable --safe-ci-cohort A "$image" "$LANE" || rc=$?
exit "$rc"
"""
    env = {
        "PATH": str(bin_path) + ":/usr/bin:/bin",
        "HOME": str(tmp_path),
        "TMPDIR": str(tmp_path),
        "LANE": str(lane),
        "OBSERVED": str(observations),
        "CASE": case,
        "REVIEW_SHA": "1" * 40,
        "FR6_PYTHON": sys.executable,
        "RUNNER": str(ROOT / "offline_tests/run_publication_f6_pg.sh"),
    }
    result = subprocess.run(
        ["bash", "-c", script],
        env=env,
        capture_output=True,
        timeout=15,
        check=False,
    )
    lines = observations.read_text().splitlines()
    assert lines == ["info"] + ["run"] * starts
    assert result.returncode == (89 if starts else 1)
    if starts:
        assert b"phase=cleanup state=not_created" in result.stdout
        assert (lane / "start-A").is_dir()
    else:
        assert not result.stdout
