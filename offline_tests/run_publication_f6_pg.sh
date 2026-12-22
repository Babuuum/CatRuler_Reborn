#!/usr/bin/env bash
# Run only disposable synthetic FR6 tests. Never accepts an external DB URL.
set -euo pipefail
cd "$(dirname "$0")/.."
diag_reporter=
diag_label=
diag_scope=
diag_seed=
if [[ "${1:-}" == --runtime-durable && "${2:-}" == --diagnostic ]]; then
  [[ $# == 4 && ( "$3" == parent || "$3" == B ) ]]
  [[ "$4" == target || ( "$3" == B && "$4" == full ) ]]
  diag_reporter="$PWD/offline_tests/f6_runtime_ci_reporter.py"
  diag_label="$3"
  diag_scope="$4"
  diag_seed=0
  cd -- "${FR6_DIAG_SOURCE:?}"
fi
py="${FR6_PYTHON:-python3.13}"
if [[ "${1:-}" == --vk-durable || "${1:-}" == --gen-durable || "${1:-}" == --runtime-durable ]]; then
  [[ $# == 1 || -n "$diag_scope" ]]
  pod=(podman --remote=false)
  test "$("${pod[@]}" info --format '{{.Host.Security.Rootless}}')" = true
  image=$("${pod[@]}" image inspect docker.io/library/postgres:16-alpine --format '{{.Id}}')
  [[ "$image" =~ ^(sha256:)?[0-9a-f]{64}$ ]]
  if [[ -n "$diag_scope" ]]; then
    [[ "${image#sha256:}" == "${FR6_DIAG_IMAGE:?}" ]]
    [[ "$("${pod[@]}" image inspect "$image" --format '{{.Digest}}')" == "${FR6_DIAG_DIGEST:?}" ]]
  fi
  work=$(mktemp -d)
  cleanup_vk() {
    rc=$?
    trap - EXIT
    cid=
    if [[ -s "$work/cid" ]]; then
      read -r cid < "$work/cid" || true
      if [[ "$cid" =~ ^[0-9a-f]{64}$ ]]; then
        timeout --kill-after=2 8 "${pod[@]}" rm -f "$cid" >/dev/null || rc=1
      else
        rc=1
      fi
    fi
    rm -f -- "$work/cid"
    rmdir -- "$work" || rc=1
    exit "$rc"
  }
  trap cleanup_vk EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  pass=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
  marker=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
  [[ "$pass" =~ ^[a-f0-9]{48}$ && "$marker" =~ ^[a-f0-9]{48}$ && "$pass" != "$marker" ]]
  POSTGRES_PASSWORD="$pass" timeout --kill-after=2 20 "${pod[@]}" run \
    --pull=never --detach --cidfile "$work/cid" --label io.catruler.test=vk-durable \
    --tmpfs /var/lib/postgresql/data:rw,size=256m -p 127.0.0.1::5432 \
    -e POSTGRES_DB=vk_test -e POSTGRES_USER=vk_owner -e POSTGRES_PASSWORD \
    "$image" >/dev/null
  cid=$(<"$work/cid")
  [[ "$cid" =~ ^[0-9a-f]{64}$ ]]
  if [[ -n "$diag_scope" ]]; then
    [[ "$("${pod[@]}" container inspect "$cid" --format '{{.Image}}')" =~ ^(sha256:)?$FR6_DIAG_IMAGE$ ]]
    printf 'F6_DIAG_V2 pg image=%s cid=%s\n' "$FR6_DIAG_IMAGE" "$cid"
  fi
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
  diag_env=()
  diag_argv=()
  if [[ -n "$diag_scope" ]]; then
    diag_env=(PYTHONHASHSEED="$diag_seed")
    diag_argv=("$diag_reporter" "$diag_label" "$diag_scope")
  fi
  env -i "${diag_env[@]}" HOME="$work" PATH=/usr/bin:/bin LANG=C.UTF-8 PYTHONDONTWRITEBYTECODE=1 \
    PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONPATH="$PWD" VK_FIXTURE_PORT="$port" \
    VK_FIXTURE_PASSWORD="$pass" VK_FIXTURE_MARKER="$marker" "$py" -B - "$1" "${diag_argv[@]}" <<'PYTEST'
from collections import Counter, defaultdict
import importlib.util
from pathlib import Path
import sys

mode, *diagnostic_args = sys.argv[1:]
diag_scope = ""
diagnostic = output = None
if diagnostic_args:
    diag_reporter, diag_label, diag_scope = diagnostic_args
    loader = importlib.util.spec_from_file_location("f6_runtime_ci_reporter", diag_reporter)
    diagnostic = importlib.util.module_from_spec(loader)
    loader.loader.exec_module(diagnostic)
    output = diagnostic.seal_output()
    diagnostic.source_identity(Path.cwd(), diag_label)
import pytest

minimum = {
    "f6_tests/test_vk_durable.py": 25,
    "f6_tests/test_vk_adapter.py": 162,
    "tests/test_vk_upload_retry.py": 1,
    "offline_tests/test_vk_gallery_once.py": 1,
}
if mode == "--gen-durable":
    minimum = {
        "f6_tests/test_generation_adapter.py": 18,
        "f6_tests/test_generation_pg.py": 10,
        "f6_tests/test_caption_fallback.py": 40,
        "f6_tests/test_caption_projection_v2.py": 11,
        "f6_tests/test_caption_body_v3.py": 30,
        "f6_tests/test_shared_response_body.py": 48,
    }
if mode == "--runtime-durable":
    minimum = {
        "f6_tests/test_runtime_queue.py": 37,
        "f6_tests/test_prepare_claim.py": 26,
        "f6_tests/test_shared_response_pg.py": 15,
        "f6_tests/test_deployment_resolver.py": 34,
        "f6_tests/test_queue_supervisor.py": 34,
        "f6_tests/test_expiry_reconcile.py": 14,
        "f6_tests/test_expiry_caption_composite.py": 13,
        "f6_tests/test_cloudflare_billing_evidence.py": 38,
        "f6_tests/test_retired_control.py": 32,
        "f6_tests/test_generation_quarantine.py": 30,
        "f6_tests/test_photo_broker.py": 5,
        "f6_tests/test_photo_broker_integration.py": 6,
    }
collected, reports, problems = [], defaultdict(list), []


def pytest_itemcollected(item):
    collected.append(item.nodeid)


def pytest_deselected(items):
    problems.extend(item.nodeid for item in items)


def pytest_runtest_logreport(report):
    reports[report.nodeid].append(report.when)
    if not report.passed or hasattr(report, "wasxfail"):
        problems.append(report.nodeid)


if diag_scope == "target":
    minimum = {diagnostic.FIXTURE: 1}
args = [
    "-q", "--tb=no", "-c", "/dev/null", "--rootdir=.",
    "--noconftest", "-p", "no:cacheprovider", "-p", "pytest_asyncio.plugin",
    "-o", "xfail_strict=true",
    *([diagnostic.FOCAL] if diag_scope == "target" else minimum),
]
plugins = [sys.modules[__name__]]
if diagnostic:
    status, identified = diagnostic.run(args, plugins, output, Path.cwd())
else:
    status = pytest.main(args, plugins=plugins)
counts = Counter(node.partition("::")[0] for node in collected)
failed = (status or problems or len(collected) != len(set(collected))
        or set(counts) != set(minimum)
        or any(counts[path] < count for path, count in minimum.items())
        or set(reports) != set(collected)
        or any(phases != ["setup", "call", "teardown"] for phases in reports.values()))
if diagnostic:
    required = 1 if diag_scope == "target" else 284
    scope_ok = (collected == [diagnostic.FOCAL] if diag_scope == "target"
                else len(collected) == required)
    passed = not failed and identified and scope_ok
    rc = int(status) or int(not passed)
    count = len(collected) if len(collected) in (0, 1, 284) else 0
    census = "pass" if passed else "fail"
    identity = "ok" if identified else "unknown"
    diagnostic.emit(output, f"final pytest_rc={int(status)} shell_rc={rc} census={census} count={count} identity={identity}")
    raise SystemExit(rc)
if failed:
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
