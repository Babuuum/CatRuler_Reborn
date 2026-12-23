#!/usr/bin/env bash
# The composition gate owns one isolated PostgreSQL 16 container, no IP
# network and a distinct-UID actual supervisor/CLI child. Never accepts DSNs.
set -euo pipefail
cd "$(dirname "$0")/.."
py="${FR6_PYTHON:?}"
export FR6_ADMIN02_CASE="${1:-good}"
[[ "$FR6_ADMIN02_CASE" =~ ^(good|wrong-wall|lost-ack|caption-lost-ack|kill-before-upload-wire|kill-after-first-upload-receipt)$ && $# -le 1 ]]
pod=(podman --remote=false)
test "$("${pod[@]}" info --format '{{.Host.Security.Rootless}}')" = true
image=$("${pod[@]}" image inspect docker.io/library/postgres:16-alpine --format '{{.Id}}')
[[ "$image" =~ ^(sha256:)?[0-9a-f]{64}$ ]]
work=$(mktemp -d /tmp/catruler-admin02-joint.XXXXXX)
cleanup() {
  rc=$?
  trap - EXIT
  if [[ -s "$work/cid" ]]; then
    cid=$(<"$work/cid")
    [[ "$cid" =~ ^[0-9a-f]{64}$ ]] || exit 3
    timeout --kill-after=2 15 "${pod[@]}" rm -f "$cid" >/dev/null || rc=3
  fi
  rm -f -- "$work/cid"
  rm -rf -- "$work/socket"
  rmdir -- "$work" || rc=3
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
chmod 0755 "$work"
mkdir -m 0777 "$work/socket"
chmod 0777 "$work/socket"
pass=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
marker=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
[[ "$pass" =~ ^[a-f0-9]{48}$ && "$marker" =~ ^[a-f0-9]{48}$ && "$pass" != "$marker" ]]
export POSTGRES_PASSWORD="$pass"
timeout --kill-after=2 30 "${pod[@]}" run --pull=never --detach --network none \
  --cidfile "$work/cid" --label io.catruler.test=admin02-joint \
  --tmpfs /var/lib/postgresql/data:rw,size=256m \
  -v "$work/socket:/fixture-socket:Z" \
  -e POSTGRES_DB=vk_test -e POSTGRES_USER=vk_owner -e POSTGRES_PASSWORD \
  -e POSTGRES_INITDB_ARGS='--auth-local=scram-sha-256 --auth-host=scram-sha-256' \
  "$image" -c listen_addresses= -c unix_socket_directories=/var/run/postgresql,/fixture-socket \
  -c unix_socket_permissions=0777 >/dev/null
cid=$(<"$work/cid")
[[ "$cid" =~ ^[0-9a-f]{64}$ ]]
[[ "$("${pod[@]}" inspect "$cid" --format '{{.HostConfig.NetworkMode}}')" == none ]]
ready=false
for ((n=0;n<40;n++)); do
  if [[ "$("${pod[@]}" inspect "$cid" --format '{{.State.Running}}')" != true ]]; then
    "${pod[@]}" logs --tail 30 "$cid" >&2
    exit 3
  fi
  if timeout --kill-after=1 2 "${pod[@]}" exec "$cid" sh -ec 'test "$(cat /proc/1/comm)" = postgres; exec pg_isready -q -h /fixture-socket -U vk_owner -d vk_test'; then
    ready=true
    break
  fi
  sleep .5
done
test "$ready" = true
printf "COMMENT ON DATABASE vk_test IS '%s';\n" "$marker" | \
  timeout --kill-after=1 5 "${pod[@]}" exec -i "$cid" sh -ec \
  'PGPASSWORD="$POSTGRES_PASSWORD" exec psql -X -w -v ON_ERROR_STOP=1 -h /fixture-socket -U vk_owner -d vk_test' >/dev/null
unset POSTGRES_PASSWORD
export FR6_ADMIN02_SOCKET="$work/socket" FR6_ADMIN02_PASSWORD="$pass" FR6_ADMIN02_MARKER="$marker"
export FR6_ADMIN02_PARENT_NET
FR6_ADMIN02_PARENT_NET=$(readlink /proc/self/ns/net)
podman unshare unshare --mount --propagation private --net bash -ceu '
  test "$(id -u)" = 0
  test "$(readlink /proc/self/ns/net)" != "$FR6_ADMIN02_PARENT_NET"
  mount -t tmpfs -o mode=0755,size=768m tmpfs /run
  export PYTHONPATH="${PYTHONPATH:-}" PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
  exec "$1" -B - <<'"'"'PY'"'"'
import pytest
from collections import defaultdict
class Strict:
    def __init__(self):
        self.items = ()
        self.phases = defaultdict(list)
        self.bad = False
    def pytest_collection_finish(self, session):
        self.items = tuple(item.nodeid for item in session.items)
    def pytest_runtest_logreport(self, report):
        self.phases[report.nodeid].append(report.when)
        self.bad |= not report.passed or hasattr(report, "wasxfail")
strict = Strict()
code = pytest.main(["-q", "--tb=short", "-c", "/dev/null", "--rootdir=.",
    "--noconftest", "-p", "no:cacheprovider", "-p", "pytest_asyncio.plugin",
    "offline_tests/test_admin02_joint.py"], plugins=[strict])
if code or strict.bad or len(strict.items) != 1 or list(strict.phases.values()) != [["setup", "call", "teardown"]]:
    raise SystemExit(code or 3)
PY
' bash "$py"
