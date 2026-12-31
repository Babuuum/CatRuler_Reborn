#!/usr/bin/env bash
# Parent control of the fixed CI lane. No fixture or test can create cohorts.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 0 && "${REVIEW_SHA:-}" =~ ^[0-9a-f]{40}$ ]]
source offline_tests/f6_runtime_fixture_resources.sh
f6_runtime_memory_ok </proc/meminfo || { echo F6_RUNTIME_MEMORY_HOLD >&2; exit 2; }
pod=(podman --remote=false)
test "$("${pod[@]}" info --format '{{.Host.Security.Rootless}}')" = true
pinned=$("${pod[@]}" image inspect docker.io/library/postgres:16-alpine --format '{{.Id}}')
[[ "$pinned" =~ ^(sha256:)?[0-9a-f]{64}$ ]]
py="${FR6_PYTHON:-python3.13}"
umask 077
lane=$(mktemp -d)
clear_lane() {
  local rc=$?
  trap - EXIT
  cleanup_rc=0
  rm -f -- "$lane/A.log" "$lane/B.log" "$lane/C.log" "$lane/owner" "$lane/active" 2>/dev/null || cleanup_rc=1
  for marker in used start-A start-B start-C; do
    if [[ -d "$lane/$marker" ]]; then rmdir -- "$lane/$marker" 2>/dev/null || cleanup_rc=1; fi
  done
  rmdir -- "$lane" 2>/dev/null || cleanup_rc=1
  if [[ "$rc" == 0 ]]; then rc=$cleanup_rc; fi
  exit "$rc"
}
trap clear_lane EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf '%s %s %s\n' "$BASHPID" "$pinned" "$REVIEW_SHA" > "$lane/owner"
blocked=false
passed=0
rc=0
SECONDS=0
for cohort in A B C; do
  if [[ "$blocked" == true ]]; then
    printf 'F6_RUNTIME_LANE cohort=%s outcome=not_run\n' "$cohort"
    continue
  fi
  native=0
  printf '%s\n' "$cohort" > "$lane/active"
  bash offline_tests/run_publication_f6_pg.sh --runtime-durable --safe-ci-cohort "$cohort" "$pinned" "$lane" \
    >"$lane/$cohort.log" 2>/dev/null || native=$?
  checked=0
  env -i HOME="$lane" PATH=/usr/bin:/bin LANG=C.UTF-8 PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH="$PWD" "$py" -B offline_tests/f6_runtime_cohort_receipt.py "$cohort" "$native" \
    "$lane/$cohort.log" 2>/dev/null || checked=$?
  if [[ "$native" != 0 || "$checked" != 0 ]]; then
    blocked=true
    rc=$native
    if [[ "$rc" == 0 ]]; then rc=$checked; fi
    printf 'F6_RUNTIME_LANE cohort=%s outcome=failed native_rc=%s\n' "$cohort" "$native"
  else
    case "$cohort" in
      A) passed=$((passed + 273));;
      B) passed=$((passed + 41));;
      C) passed=$((passed + 40));;
    esac
    printf 'F6_RUNTIME_LANE cohort=%s outcome=pass native_rc=0\n' "$cohort"
  fi
done
token=unused
if [[ -d "$lane/used" ]]; then token=consumed; fi
if [[ "$rc" == 0 && "$passed" == 354 ]]; then
  printf 'F6_RUNTIME_LANE outcome=pass ordinary_passed=354 elapsed_seconds=%s recovery_token=%s\n' "$SECONDS" "$token"
else
  printf 'F6_RUNTIME_LANE outcome=failed completed_cohort_passed=%s elapsed_seconds=%s recovery_token=%s\n' "$passed" "$SECONDS" "$token"
  if [[ "$rc" == 0 ]]; then rc=1; fi
fi
exit "$rc"
