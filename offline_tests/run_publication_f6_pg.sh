#!/usr/bin/env bash
# Run only disposable synthetic FR6 tests. Never accepts an external DB URL.
set -euo pipefail
cd "$(dirname "$0")/.."
py="${FR6_PYTHON:-python3.13}"
if [[ "${1:-}" == --vk-durable || "${1:-}" == --gen-durable || "${1:-}" == --runtime-durable || "${1:-}" == --admin-prep-durable || "${1:-}" == --admin-unstarted-durable || "${1:-}" == --dba-retirement-local-durable || "${1:-}" == --admin02-retirement-durable || "${1:-}" == --dba-admin02-retirement-local-durable ]]; then
  reporter_args=()
  cohort= lane= anchor= boot=
  pgdata_size=256m
  if [[ "$1" == --runtime-durable ]]; then
    source offline_tests/f6_runtime_fixture_resources.sh
    f6_runtime_memory_ok </proc/meminfo || { echo F6_RUNTIME_MEMORY_HOLD >&2; exit 2; }
    pgdata_size=512m
    source offline_tests/f6_pg_owner_proof.sh
  fi
  pod=(podman --remote=false)
  test "$("${pod[@]}" info --format '{{.Host.Security.Rootless}}')" = true
  if [[ "$1" == --runtime-durable && "${2:-}" == --safe-ci-cohort && $# == 5 ]]; then
    [[ "${REVIEW_SHA:-}" =~ ^[0-9a-f]{40}$ && "$3" =~ ^[ABC]$ ]]
    cohort=$3 image=$4 lane=$5
    f6_claim_cohort_launch "$lane" "$image" "$cohort" "$REVIEW_SHA" "$PPID"
    reporter_args=("$REVIEW_SHA" "$cohort")
  else
    if [[ "$1" == --runtime-durable && "${2:-}" == --safe-ci-report && $# == 2 ]]; then
      [[ "${REVIEW_SHA:-}" =~ ^[0-9a-f]{40}$ ]]
      reporter_args=("$REVIEW_SHA")
    else
      [[ $# == 1 ]]
    fi
    image=$("${pod[@]}" image inspect docker.io/library/postgres:16-alpine --format '{{.Id}}')
  fi
  [[ "$image" =~ ^(sha256:)?[0-9a-f]{64}$ ]]
  work=$(mktemp -d)
  proof_pid=
  cleanup_vk() {
    rc=$?
    trap - EXIT
    if [[ -n "$proof_pid" ]]; then
      exec 9>&- 8<&-
      wait "$proof_pid" || true
    fi
    cid=
    fixture_end=unverified
    removed=not_created
    cleanup_rc=0
    if [[ -s "$work/cid" ]]; then
      read -r cid < "$work/cid" || true
      if [[ "$cid" =~ ^[0-9a-f]{64}$ ]]; then
        if [[ -n "$cohort" ]]; then
          fixture_end=$(f6_owner_end_state "$cid" "$image" "$anchor")
        fi
        if timeout --kill-after=2 8 "${pod[@]}" rm -f "$cid" >/dev/null; then
          removed=removed
        else
          removed=unverified
          cleanup_rc=1
        fi
      else
        removed=unverified
        cleanup_rc=1
      fi
    fi
    if [[ -n "$cohort" ]]; then
      printf 'F6_RUNTIME_COHORT cohort=%s phase=after state=%s\n' "$cohort" "$fixture_end"
    fi
    rm -f -- "$work/cid"
    rmdir -- "$work" || cleanup_rc=1
    if [[ -n "$cohort" ]]; then
      if [[ "$cleanup_rc" != 0 ]]; then removed=unverified; fi
      printf 'F6_RUNTIME_COHORT cohort=%s phase=cleanup state=%s\n' "$cohort" "$removed"
      if [[ "$rc" == 0 ]]; then rc=$cleanup_rc; fi
    elif [[ "$cleanup_rc" != 0 ]]; then
      rc=$cleanup_rc
    fi
    exit "$rc"
  }
  trap cleanup_vk EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  pass=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
  marker=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
  [[ "$pass" =~ ^[a-f0-9]{48}$ && "$marker" =~ ^[a-f0-9]{48}$ && "$pass" != "$marker" ]]
  if [[ "$1" == --runtime-durable ]]; then
    f6_runtime_memory_ok </proc/meminfo || { echo F6_RUNTIME_MEMORY_HOLD >&2; exit 2; }
  fi
  POSTGRES_PASSWORD="$pass" timeout --kill-after=2 20 "${pod[@]}" run \
    --pull=never --detach --cidfile "$work/cid" --label io.catruler.test=vk-durable \
    --tmpfs "/var/lib/postgresql/data:rw,size=$pgdata_size" -p 127.0.0.1::5432 \
    -e POSTGRES_DB=vk_test -e POSTGRES_USER=vk_owner -e POSTGRES_PASSWORD \
    "$image" >/dev/null
  cid=$(<"$work/cid")
  [[ "$cid" =~ ^[0-9a-f]{64}$ ]]
  ready=false
  for ((n=0; n<30; n++)); do
    if timeout --kill-after=1 2 "${pod[@]}" exec "$cid" pg_isready -q -h 127.0.0.1 -U vk_owner -d vk_test; then
      ready=true
      break
    fi
    sleep .5
  done
  test "$ready" = true
  printf "COMMENT ON DATABASE vk_test IS '%s';\n" "$marker" | \
    timeout --kill-after=1 5 "${pod[@]}" exec -i "$cid" psql -X -v ON_ERROR_STOP=1 -U vk_owner -d vk_test >/dev/null 2>&1
  binding=$(timeout --kill-after=1 5 "${pod[@]}" port "$cid" 5432/tcp)
  [[ "$binding" =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]]
  port=${BASH_REMATCH[1]}
  (( port >= 1024 && port <= 65535 ))
  proof_env=()
  if [[ "$1" == --runtime-durable ]]; then
    lifecycle=unverified
    if anchor=$(f6_owner_snapshot "$cid" "$image") &&
       boot=$(f6_owned_pg_stamp "$cid" "$marker") &&
       [[ "$(f6_owner_snapshot "$cid" "$image")" == "$anchor" ]]; then
      lifecycle=anchored
      coproc F6_PROOF {
        trap - EXIT
        f6_serve_owner_proof "$cid" "$image" "$anchor" "$boot" "$marker" "$lane"
      }
      proof_pid=$F6_PROOF_PID
      proof_read=${F6_PROOF[0]}
      proof_write=${F6_PROOF[1]}
      if f6_open_proof_fds "$proof_read" "$proof_write"; then
        proof_env=(F6_PG_PROOF_IN=8 F6_PG_PROOF_OUT=9
          "F6_PG_PROOF_IN_LINK=$F6_OWNED_RX_LINK" "F6_PG_PROOF_OUT_LINK=$F6_OWNED_TX_LINK")
      else
        exec 8<&- 9>&-
      fi
      exec {proof_read}<&- {proof_write}>&-
    fi
    if [[ -n "$cohort" ]]; then
      printf 'F6_RUNTIME_COHORT cohort=%s phase=before state=%s\n' "$cohort" "$lifecycle"
    fi
  fi
  if [[ "$1" == --dba-retirement-local-durable || "$1" == --dba-admin02-retirement-local-durable ]]; then
    proof_env+=("VK_DBA_SQL_FIXTURE_ID=$cid" "VK_DBA_SQL_IMAGE_ID=$image")
    proof_env+=("VK_DBA_PODMAN_HOME=$HOME" "VK_DBA_PODMAN_RUNTIME=${XDG_RUNTIME_DIR:-}")
  fi
  env -i "${proof_env[@]}" HOME="$work" PATH=/usr/bin:/bin LANG=C.UTF-8 PYTHONDONTWRITEBYTECODE=1 \
    PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONPATH="$PWD" VK_FIXTURE_PORT="$port" \
    VK_FIXTURE_PASSWORD="$pass" VK_FIXTURE_MARKER="$marker" "$py" -B - "$1" "${reporter_args[@]}" <<'PYTEST'
import sys
if len(sys.argv) in (3, 4):
    import os
    with open(os.devnull, "wb") as sink:
        receipt = os.fdopen(os.dup(1), "w", encoding="ascii", buffering=1)
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
from collections import Counter, defaultdict

minimum = {
    "f6_tests/test_vk_durable.py": 25,
    "f6_tests/test_vk_diagnostic_db.py": 30,
    "f6_tests/test_vk_temp_diagnostics_v4.py": 14,
    "f6_tests/test_vk_temp_blank_v5.py": 26,
    "f6_tests/test_vk_blank_db_v5.py": 8,
    "f6_tests/test_vk_identity_v1.py": 83,
    "f6_tests/test_vk_identity_db_composed.py": 14,
    "f6_tests/test_vk_adapter.py": 162,
    "tests/test_vk_upload_retry.py": 1,
    "offline_tests/test_vk_gallery_once.py": 1,
}
if sys.argv[1] == "--gen-durable":
    minimum = {
        "f6_tests/test_generation_adapter.py": 18,
        "f6_tests/test_generation_pg.py": 10,
        "f6_tests/test_caption_fallback.py": 40,
        "f6_tests/test_caption_projection_v2.py": 11,
        "f6_tests/test_caption_body_v3.py": 30,
        "f6_tests/test_shared_response_body.py": 48,
        "f6_tests/test_provider_wire_trace.py": 70,
        "f6_tests/test_provider_wire_integration.py": 31,
        "f6_tests/test_provider_wire_resolver.py": 4,
        "f6_tests/test_provider_wire_pg.py": 5,
    }
if sys.argv[1] == "--admin-prep-durable":
    minimum = {"f6_tests/test_admin_prep_pg.py": 16}
if sys.argv[1] == "--admin-unstarted-durable":
    minimum = {"f6_tests/test_admin_unstarted_pg.py": 26}
if sys.argv[1] == "--dba-retirement-local-durable":
    minimum = {"f6_tests/test_retirement_dba_local_pg.py": 5}
if sys.argv[1] == "--admin02-retirement-durable":
    minimum = {"f6_tests/test_admin02_retirement_pg.py": 32}
if sys.argv[1] == "--dba-admin02-retirement-local-durable":
    minimum = {"f6_tests/test_admin02_retirement_local_pg.py": 5}
if sys.argv[1] == "--runtime-durable":
    minimum = {
        "f6_tests/test_runtime_queue.py": 50,
        "f6_tests/test_prepare_claim.py": 26,
        "f6_tests/test_shared_response_pg.py": 15,
        "f6_tests/test_deployment_resolver.py": 34,
        "f6_tests/test_queue_supervisor.py": 51,
        "f6_tests/test_expiry_reconcile.py": 14,
        "f6_tests/test_expiry_caption_composite.py": 13,
        "f6_tests/test_cloudflare_billing_evidence.py": 38,
        "f6_tests/test_retired_control.py": 32,
        "f6_tests/test_generation_quarantine.py": 30,
        "f6_tests/test_photo_broker.py": 5,
        "f6_tests/test_photo_broker_integration.py": 6,
        "f6_tests/test_pg_fixture_admission.py": 40,
    }
args = [
    "-q", "--tb=no", "-c", "/dev/null", "--rootdir=.",
    "--noconftest", "-p", "no:cacheprovider", "-p", "pytest_asyncio.plugin",
    "-o", "xfail_strict=true", *minimum,
]
if len(sys.argv) in (3, 4):
    try:
        from pathlib import Path
        from offline_tests.f6_ci_runtime_reporter import run
        result = run(receipt, Path.cwd().resolve(), args, sys.argv[2],
                     cohort=sys.argv[3] if len(sys.argv) == 4 else None)
    except BaseException:
        print("F6_RUNTIME_V1 final outcome=bootstrap_error", file=receipt, flush=True)
        result = 3
    raise SystemExit(result)

import pytest

collected, reports, problems = [], defaultdict(list), []


def pytest_itemcollected(item):
    collected.append(item.nodeid)


def pytest_deselected(items):
    problems.extend(item.nodeid for item in items)


def pytest_runtest_logreport(report):
    reports[report.nodeid].append(report.when)
    if not report.passed or hasattr(report, "wasxfail"):
        problems.append(report.nodeid)


status = pytest.main(args, plugins=[sys.modules[__name__]])
if sys.argv[1] == "--runtime-durable":
    from f6_tests.pg_fixture_admission import RECOVERY
    print(RECOVERY.summary())
counts = Counter(node.partition("::")[0] for node in collected)
if sys.argv[1] == "--admin-prep-durable" and len(collected) != 16:
    raise SystemExit("Admin prep fixture did not collect exactly 16 required cases")
if sys.argv[1] == "--admin-unstarted-durable" and len(collected) != 26:
    raise SystemExit("Admin retirement fixture did not collect exactly 26 required cases")
if sys.argv[1] == "--admin02-retirement-durable" and len(collected) != 32:
    raise SystemExit("Admin02 retirement fixture must collect exactly 32 required cases")
if sys.argv[1] == "--dba-admin02-retirement-local-durable" and len(collected) != 5:
    raise SystemExit("Admin02 local DBA fixture must collect exactly 5 required cases")
if sys.argv[1] == "--dba-retirement-local-durable" and len(collected) != 5:
    raise SystemExit("Local DBA UNIX fixture must collect exactly 5 required cases")
if sys.argv[1] == "--vk-durable" and counts["f6_tests/test_vk_diagnostic_db.py"] != 30:
    raise SystemExit("Native VK diagnostic fixture must collect exactly 30 required cases")
if sys.argv[1] == "--vk-durable" and counts["f6_tests/test_vk_temp_diagnostics_v4.py"] != 14:
    raise SystemExit("Temp V4 diagnostic fixture must collect exactly 14 required cases")
if sys.argv[1] == "--vk-durable" and counts["f6_tests/test_vk_temp_blank_v5.py"] != 26:
    raise SystemExit("Temp V5 composed fixture must collect exactly 26 required cases")
if sys.argv[1] == "--vk-durable" and counts["f6_tests/test_vk_blank_db_v5.py"] != 8:
    raise SystemExit("Temp V5 DB fixture must collect exactly 8 required cases")
if sys.argv[1] == "--vk-durable" and counts["f6_tests/test_vk_identity_v1.py"] != 83:
    raise SystemExit("Identity V1 composed fixture must collect exactly 83 required cases")
if sys.argv[1] == "--vk-durable" and counts["f6_tests/test_vk_identity_db_composed.py"] != 14:
    raise SystemExit("Identity V1 DB composed fixture must collect exactly 14 required cases")
if sys.argv[1] == "--gen-durable" and any(
    counts[path] != expected for path, expected in {
        "f6_tests/test_provider_wire_trace.py": 70,
        "f6_tests/test_provider_wire_integration.py": 31,
        "f6_tests/test_provider_wire_resolver.py": 4,
        "f6_tests/test_provider_wire_pg.py": 5,
    }.items()
):
    raise SystemExit("Provider wire trace fixture did not collect every required exact case")
if (status or problems or len(collected) != len(set(collected))
        or set(counts) != set(minimum)
        or any(counts[path] < count for path, count in minimum.items())
        or set(reports) != set(collected)
        or any(phases != ["setup", "call", "teardown"] for phases in reports.values())):
    raise SystemExit("Durable VK fixture did not run all required tests as ordinary passes")
print("Durable VK ordinary pass census:", dict(sorted(counts.items())))
PYTEST
  exit 0
fi
img=$(podman --remote=false image inspect docker.io/library/postgres:16-alpine --format '{{.Id}}')
test -n "$img"
id=""
trap 'if test -n "$id"; then podman --remote=false rm -f "$id" >/dev/null; fi' EXIT
pass=$("$py" -c 'import secrets; print(secrets.token_hex(18))')
id=$(podman --remote=false run --pull=never -d --name "fr6-offline-$$" --label io.catruler.test=fr6 --tmpfs /var/lib/postgresql/data:rw,size=256m -p 127.0.0.1::5432 -e POSTGRES_DB=fr6_fixture -e POSTGRES_USER=fr6_fixture -e POSTGRES_PASSWORD="$pass" "$img")
ready=false
for n in $(seq 1 36); do
  if podman --remote=false exec "$id" pg_isready -q -h 127.0.0.1 -U fr6_fixture -d fr6_fixture; then ready=true; break; fi
  sleep .5
done
test "$ready" = true
podman --remote=false exec "$id" psql -v ON_ERROR_STOP=1 -U fr6_fixture -d fr6_fixture -c "COMMENT ON DATABASE fr6_fixture IS 'disposable fr6 fixture';" >/dev/null
port=$(podman --remote=false port "$id" 5432/tcp | sed -n 's/^127\.0\.0\.1://p')
test -n "$port"
printf 'Disposable PG16 rootless Podman, localhost:%s, database fr6_fixture, cached image %s\n' "$port" "${img:0:16}"
env -i HOME="$HOME" PATH=/usr/bin:/bin LANG=C.UTF-8 PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" FR6_TEST_PORT="$port" FR6_TEST_PASSWORD="$pass" "$py" -m pytest --confcutdir=f6_tests -p no:cacheprovider -q f6_tests/test_publication_f6.py
