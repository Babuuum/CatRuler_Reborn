#!/usr/bin/env bash
# Run only disposable synthetic FR6 tests. Never accepts an external DB URL.
set -euo pipefail
cd "$(dirname "$0")/.."
py="${FR6_PYTHON:-python3.13}"
if [[ "${1:-}" == --provider-observation-* && "${1:-}" != --provider-observation-durable && "${1:-}" != --provider-observation-cf-migration && "${1:-}" != --provider-observation-vk-migration ]]; then
  echo "Provider observation supports only its named public runners" >&2
  exit 2
fi
if [[ "${1:-}" == --vk-durable || "${1:-}" == --gen-durable || "${1:-}" == --runtime-durable || "${1:-}" == --modelscope-durable || "${1:-}" == --provider-observation-durable || "${1:-}" == --provider-observation-cf-migration || "${1:-}" == --provider-observation-vk-migration ]]; then
  [[ $# == 1 ]]
  if [[ "$1" == --provider-observation-durable || "$1" == --provider-observation-cf-migration || "$1" == --provider-observation-vk-migration ]]; then
    receipts=
    active_pid=
    provider_phase=startup
    provider_mode="$1"
    provider_exit() {
      local status=$?
      trap - EXIT
      if [[ -n "$receipts" ]]; then
        rm -f -- "$receipts/persistence" "$receipts/runtime" "$receipts/cf_migration" "$receipts/vk_migration" || { if [[ "$status" == 0 ]]; then status=1; fi; }
        rmdir -- "$receipts" || { if [[ "$status" == 0 ]]; then status=1; fi; }
      fi
      if [[ "$status" != 0 && "$provider_mode" == --provider-observation-vk-migration ]]; then
        printf 'Provider VK migration: incomplete (rc=%s)\n' "$status" >&2
      elif [[ "$status" != 0 && "$provider_mode" == --provider-observation-cf-migration ]]; then
        printf 'Provider Cloudflare migration: incomplete (rc=%s)\n' "$status" >&2
      elif [[ "$status" != 0 ]]; then
        if [[ "$provider_phase" == startup ]]; then
          printf 'Provider observation persistence: NOT_RUN (preflight failed; rc=%s)\n' "$status" >&2
        fi
        if [[ "$provider_phase" != runtime ]]; then
          printf 'Provider observation runtime: NOT_RUN (persistence not verified; rc=%s)\n' "$status" >&2
        fi
      fi
      exit "$status"
    }
    abort_owned() {
      local status=$1
      trap '' INT TERM
      if [[ -n "$active_pid" ]]; then
        # Async bash jobs may inherit SIGINT blocked; TERM still reaches their cleanup.
        kill -TERM "$active_pid" 2>/dev/null || true
        wait "$active_pid" || true
      fi
      exit "$status"
    }
    trap provider_exit EXIT
    trap 'abort_owned 130' INT
    trap 'abort_owned 143' TERM
  fi
  pod=(podman --remote=false)
  test "$("${pod[@]}" info --format '{{.Host.Security.Rootless}}')" = true
  image=$("${pod[@]}" image inspect docker.io/library/postgres:16-alpine --format '{{.Id}}')
  [[ "$image" =~ ^(sha256:)?[0-9a-f]{64}$ ]]
  # Internal cohorts are reachable only through the exact public umbrella.
  # Invoke as a standalone command, never in an if/|| context (errexit is required).
  owned_pg() {
    mode=$1 cohort=$2 previous=$3 receipt=$4 supplied_pass=$5 supplied_marker=$6
    work=$(mktemp -d)
    tracked=()
    label=
    if [[ -n "$cohort" ]]; then
      label="io.catruler.observation-run=${work##*/}"
      tracked=(--label "$label")
    fi
    cleanup_vk() {
      rc=$?
      trap - EXIT
      trap '' INT TERM
      cid=
      if [[ -s "$work/cid" ]]; then
        read -r cid < "$work/cid" || true
        if [[ ! "$cid" =~ ^[0-9a-f]{64}$ ]]; then
          rc=1
          cid=
        fi
      fi
      if [[ -n "$cohort" ]]; then
        cleanup_bad() { if [[ "$rc" == 0 ]]; then rc=1; fi; }
        # The unique owned label also covers a partial launch without a CID.
        if ! labelled=$(timeout --kill-after=1 5 "${pod[@]}" ps -a --no-trunc --filter "label=$label" --format '{{.ID}}'); then
          echo "Provider observation fixture cleanup ownership unknown" >&2
          cleanup_bad
        elif [[ -n "$labelled" ]]; then
          if [[ "$labelled" =~ ^[0-9a-f]{64}$ && ( -z "$cid" || "$cid" == "$labelled" ) ]]; then
            cid=$labelled
            timeout --kill-after=2 8 "${pod[@]}" rm -f "$cid" >/dev/null || cleanup_bad
          else
            echo "Provider observation fixture cleanup identity mismatch" >&2
            cleanup_bad
          fi
        fi
        if [[ -n "$cid" ]]; then
          exists_rc=0
          timeout --kill-after=1 5 "${pod[@]}" container exists "$cid" || exists_rc=$?
          if [[ "$exists_rc" != 1 ]]; then
            echo "Provider observation fixture teardown not verified" >&2
            cleanup_bad
          fi
        fi
        if ! labelled=$(timeout --kill-after=1 5 "${pod[@]}" ps -a --no-trunc --filter "label=$label" --format '{{.ID}}') ||
           [[ -n "$labelled" ]]; then
          echo "Provider observation fixture label still present or unknown" >&2
          cleanup_bad
        fi
        if [[ "$rc" == 0 ]]; then
          [[ "$cid" =~ ^[0-9a-f]{64}$ ]] && printf '%s\n' "$cid" > "$receipt" || cleanup_bad
        fi
      elif [[ -n "$cid" ]]; then
        timeout --kill-after=2 8 "${pod[@]}" rm -f "$cid" >/dev/null || rc=1
      fi
      if [[ -n "$cohort" ]]; then
        rm -f -- "$work/cid" || cleanup_bad
        rmdir -- "$work" || cleanup_bad
      else
        rm -f -- "$work/cid"
        rmdir -- "$work" || rc=1
      fi
      exit "$rc"
    }
    trap cleanup_vk EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    if [[ -n "$cohort" ]]; then
      pass=$supplied_pass marker=$supplied_marker
    else
      pass=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
      marker=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
    fi
    [[ "$pass" =~ ^[a-f0-9]{48}$ && "$marker" =~ ^[a-f0-9]{48}$ && "$pass" != "$marker" ]]
    POSTGRES_PASSWORD="$pass" timeout --kill-after=2 20 "${pod[@]}" run \
      --pull=never --detach --cidfile "$work/cid" --label io.catruler.test=vk-durable "${tracked[@]}" \
      --tmpfs /var/lib/postgresql/data:rw,size=256m -p 127.0.0.1::5432 \
      -e POSTGRES_DB=vk_test -e POSTGRES_USER=vk_owner -e POSTGRES_PASSWORD \
      "$image" >/dev/null
    cid=$(<"$work/cid")
    [[ "$cid" =~ ^[0-9a-f]{64}$ && "$cid" != "$previous" ]]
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
    env -i HOME="$work" PATH=/usr/bin:/bin LANG=C.UTF-8 PYTHONDONTWRITEBYTECODE=1 \
      PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONPATH="$PWD" VK_FIXTURE_PORT="$port" \
      VK_FIXTURE_PASSWORD="$pass" VK_FIXTURE_MARKER="$marker" "$py" -B - "$mode" "$cohort" <<'PYTEST'
from collections import Counter, defaultdict
import sys
import pytest

minimum = {
    "f6_tests/test_vk_durable.py": 25,
    "f6_tests/test_vk_adapter.py": 100,
    "tests/test_vk_upload_retry.py": 1,
    "offline_tests/test_vk_gallery_once.py": 1,
}
if sys.argv[1] == "--gen-durable":
    minimum = {
        "f6_tests/test_generation_adapter.py": 18,
        "f6_tests/test_generation_pg.py": 10,
    }
if sys.argv[1] == "--runtime-durable":
    minimum = {
        "f6_tests/test_runtime_queue.py": 29,
        "f6_tests/test_deployment_resolver.py": 34,
        "f6_tests/test_queue_supervisor.py": 29,
        "f6_tests/test_cloudflare_billing_evidence.py": 38,
        "f6_tests/test_retired_control.py": 32,
        "f6_tests/test_photo_broker.py": 5,
        "f6_tests/test_photo_broker_integration.py": 6,
    }
if sys.argv[1] == "--modelscope-durable":
    minimum = {
        "f6_tests/test_modelscope_durable.py": 12,
        "f6_tests/test_modelscope_ranked_durable.py": 44,
        "f6_tests/test_provider_observation_pg.py": 38,
    }
expected = None
cohort = sys.argv[2]
if sys.argv[1] == "--provider-observation-durable":
    cohorts = {
        "persistence": (
            "f6_tests/test_provider_observation_persistence_pg.py",
            (
                "test_populated_migration_and_restrict_revert_preserve_authority",
                "test_exact_login_acl_epoch_caps_and_cross_scope",
                "test_exact_replay_pruning_keeps_watermark_and_clock_sessions",
                "test_detached_lane_ack_retry_loss_and_protected_parameters",
                "test_optional_lane_cancelled_sink_has_bounded_inflight_and_retains_batch",
                "test_matching_source_writes_once_and_other_scope_neither_drains_nor_writes",
            ),
        ),
        "runtime": (
            "f6_tests/test_provider_observation_runtime_pg.py",
            (
                "test_real_preparation_commit_and_wire_parity_with_detached_sink[absent]",
                "test_real_preparation_commit_and_wire_parity_with_detached_sink[full]",
                "test_real_preparation_commit_and_wire_parity_with_detached_sink[stalled_cancelled]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[pending-missed]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[ready-missed]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[preparing-prep_unknown]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[uploading-upload_unknown]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[intent-unknown]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[locked-None]",
                "test_actual_scoped_legacy_sweep_outcomes_without_provider_or_replay[repeat-missed]",
                "test_projection_is_separate_exact_epoch_read_only_and_reversible",
                "test_retire_install_commit_and_readback_sensitive_to_actual_domain_state[clean]",
                "test_retire_install_commit_and_readback_sensitive_to_actual_domain_state[lost_ack]",
                "test_retire_install_commit_and_readback_sensitive_to_actual_domain_state[rollback]",
                "test_actual_scope_epoch_two_sweep_does_not_confirm_historical_row[1-stale]",
                "test_actual_scope_epoch_two_sweep_does_not_confirm_historical_row[None-unresolved]",
                "test_old_generation_row_not_visible_to_current_exact_epoch_projection",
            ),
        ),
    }
    if cohort not in cohorts:
        raise SystemExit("Provider observation fixture requires a private selected cohort")
    path, identities = cohorts[cohort]
    expected = [f"{path}::{test}" for test in identities]
    minimum = {path: len(expected)}
elif sys.argv[1] == "--provider-observation-cf-migration":
    if cohort != "cf_migration":
        raise SystemExit("Cloudflare migration requires its private selected cohort")
    path = "f6_tests/test_provider_observation_cf_migration_pg.py"
    expected = [f"{path}::test_cf_telemetry_constraint_forward_and_revert"]
    minimum = {path: 1}
elif sys.argv[1] == "--provider-observation-vk-migration":
    if cohort != "vk_migration":
        raise SystemExit("VK migration requires its private selected cohort")
    path = "f6_tests/test_provider_observation_vk_migration_pg.py"
    expected = [f"{path}::test_vk_telemetry_constraint_forward_and_revert"]
    minimum = {path: 1}
elif cohort:
    raise SystemExit("Unexpected private fixture cohort")
collected, reports, problems = [], defaultdict(list), []


def pytest_itemcollected(item):
    collected.append(item.nodeid)


def pytest_deselected(items):
    problems.extend(item.nodeid for item in items)


def pytest_runtest_logreport(report):
    reports[report.nodeid].append(report.when)
    if not report.passed or hasattr(report, "wasxfail"):
        problems.append(report.nodeid)


status = pytest.main([
    "-q", "--tb=no", "-c", "/dev/null", "--rootdir=.",
    "--noconftest", "-p", "no:cacheprovider", "-p", "pytest_asyncio.plugin",
    "-o", "xfail_strict=true", *minimum,
], plugins=[sys.modules[__name__]])
counts = Counter(node.partition("::")[0] for node in collected)
if expected is not None and status:
    print("Provider observation cohort did not pass (native pytest status)", file=sys.stderr)
    raise SystemExit(int(status))
if (status or problems or (expected is not None and collected != expected)
        or len(collected) != len(set(collected))
        or set(counts) != set(minimum)
        or any(counts[path] < count for path, count in minimum.items())
        or set(reports) != set(collected)
        or any(phases != ["setup", "call", "teardown"] for phases in reports.values())):
    raise SystemExit("Durable VK fixture did not run all required tests as ordinary passes")
if expected is None:
    print("Durable VK ordinary pass census:", dict(sorted(counts.items())))
else:
    print("Provider observation cohort ordinary pass census:", cohort, len(collected))
PYTEST
  }
  if [[ "$1" == --provider-observation-durable || "$1" == --provider-observation-cf-migration || "$1" == --provider-observation-vk-migration ]]; then
    receipts=$(mktemp -d)
    run_cohort() {
      owned_pg "$@" &
      active_pid=$!
      wait "$active_pid"
      active_pid=
    }
    tokens=()
    count=4
    if [[ "$1" != --provider-observation-durable ]]; then count=2; fi
    for ((i=0; i<count; i++)); do
      token=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
      [[ "$token" =~ ^[a-f0-9]{48}$ ]]
      for prior in "${tokens[@]}"; do [[ "$prior" != "$token" ]]; done
      tokens+=("$token")
    done
    if [[ "$1" == --provider-observation-cf-migration ]]; then
      provider_phase=cf_migration
      run_cohort "$1" cf_migration "" "$receipts/cf_migration" "${tokens[0]}" "${tokens[1]}"
      read -r final < "$receipts/cf_migration"
      [[ "$final" =~ ^[0-9a-f]{64}$ ]]
      rm -f -- "$receipts/cf_migration"
      rmdir -- "$receipts"
      trap - EXIT INT TERM
      printf 'Provider Cloudflare migration ordinary pass: 1; owned fixture removed\n'
      exit 0
    fi
    if [[ "$1" == --provider-observation-vk-migration ]]; then
      provider_phase=vk_migration
      run_cohort "$1" vk_migration "" "$receipts/vk_migration" "${tokens[0]}" "${tokens[1]}"
      read -r final < "$receipts/vk_migration"
      [[ "$final" =~ ^[0-9a-f]{64}$ ]]
      rm -f -- "$receipts/vk_migration"
      rmdir -- "$receipts"
      trap - EXIT INT TERM
      printf 'Provider VK migration ordinary pass: 1; owned fixture removed\n'
      exit 0
    fi
    provider_phase=persistence
    run_cohort "$1" persistence "" "$receipts/persistence" "${tokens[0]}" "${tokens[1]}"
    read -r previous < "$receipts/persistence"
    [[ "$previous" =~ ^[0-9a-f]{64}$ ]]
    provider_phase=runtime
    run_cohort "$1" runtime "$previous" "$receipts/runtime" "${tokens[2]}" "${tokens[3]}"
    read -r final < "$receipts/runtime"
    [[ "$final" =~ ^[0-9a-f]{64}$ && "$final" != "$previous" ]]
    rm -f -- "$receipts/persistence" "$receipts/runtime"
    rmdir -- "$receipts"
    trap - EXIT INT TERM
    printf 'Provider observation durable ordinary pass: persistence 6, runtime 17; both fixtures removed\n'
  else
    owned_pg "$1" "" "" "" "" ""
  fi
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
