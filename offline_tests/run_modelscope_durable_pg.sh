#!/usr/bin/env bash
# Explicit disposable-only ModelScope PG fixture. No external DSN, provider traffic, or pulls.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 0 ]]
[[ "$(id -u)" != 0 ]]
mem=$(awk '/^MemAvailable:/{print $2}' /proc/meminfo)
[[ "$mem" =~ ^[0-9]+$ ]]
(( mem >= 1572864 ))
py="${FR6_PYTHON:-python3.13}"
pod=(podman --remote=false)
img=sha256:667495ca2ac33180ad3690178da1bf274f481d0c43849d4c1941f0176983bd2e
test "$("${pod[@]}" info --format '{{.Host.Security.Rootless}}')" = true
actual=$("${pod[@]}" image inspect "$img" --format '{{.Id}}')
[[ "${actual#sha256:}" == "${img#sha256:}" ]]
umask 077
work=$(mktemp -d)
pass=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
marker=$("$py" -B -c 'import secrets; print(secrets.token_hex(24))')
[[ "$pass" =~ ^[a-f0-9]{48}$ && "$marker" =~ ^[a-f0-9]{48}$ && "$pass" != "$marker" ]]
name=catruler-modelscope-test-${marker:0:20}
label=io.catruler.modelscope.fixture
cid=
verify_owned() {
    [[ "$cid" =~ ^[a-f0-9]{64}$ ]]
    timeout --kill-after=2 8 "${pod[@]}" inspect --type container "$cid" |         "$py" -B -c '
import json,sys
cid,img,name,label,marker=sys.argv[1:]
x=json.load(sys.stdin)[0]; h=x["HostConfig"]
assert x["Id"]==cid and x["Image"].removeprefix("sha256:")==img.removeprefix("sha256:")
assert x["Name"].lstrip("/")==name and x["Config"]["Labels"][label]==marker
assert h["Privileged"] is False and h["ReadonlyRootfs"] is True and not h.get("Binds")
assert all(m["Type"]=="tmpfs" and m["Destination"] in ("/var/lib/postgresql/data","/var/run/postgresql") for m in x["Mounts"])
assert set(h.get("Tmpfs") or {})=={"/var/lib/postgresql/data","/var/run/postgresql"}
assert set(h["PortBindings"])=={"5432/tcp"}
assert all(p["HostIp"]=="127.0.0.1" for p in h["PortBindings"]["5432/tcp"])
' "$cid" "$img" "$name" "$label" "$marker"
}
cleanup() {
    status=$?
    trap - EXIT
    if [[ -s "$work/cid" ]]; then
        read -r owned < "$work/cid" || true
        if [[ -z "$cid" ]]; then cid="$owned"; fi
        if [[ "$owned" == "$cid" ]] && verify_owned; then
            if ! timeout --kill-after=2 8 "${pod[@]}" rm -f "$cid" >/dev/null; then
                status=1
            elif [[ -n "$("${pod[@]}" ps -aq --filter "id=$cid")" ]]; then
                status=1
            else
                echo "OWNED_MODELSCOPE_FIXTURE_REMOVED"
                rm -- "$work/cid"
            fi
        else
            # Keep unverified ownership evidence, never remove an unknown ID.
            echo "MODELSCOPE_FIXTURE_CLEANUP_UNVERIFIED" >&2
            status=1
        fi
    fi
    if [[ ! -e "$work/cid" ]]; then rmdir -- "$work" || status=1; fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
# Private fixture credentials are generated for this disposable DB only.
POSTGRES_PASSWORD="$pass" timeout --kill-after=2 25 "${pod[@]}" run     --pull=never --detach --cidfile "$work/cid" --name "$name" --label "$label=$marker"     --read-only --user=postgres --security-opt=no-new-privileges --cap-drop=ALL     --memory=768m --pids-limit=64 --restart=no --log-driver=none     --tmpfs /var/lib/postgresql/data:rw,nosuid,nodev,noexec,size=256m,mode=1777     --tmpfs /var/run/postgresql:rw,nosuid,nodev,noexec,size=16m,mode=1777     -p 127.0.0.1::5432 -e POSTGRES_DB=vk_test -e POSTGRES_USER=vk_owner -e POSTGRES_PASSWORD     -e PGDATA=/var/lib/postgresql/data/fixture "$img" >/dev/null
cid=$(<"$work/cid")
verify_owned
ready=false
for ((n=0; n<40; n++)); do
    if [[ "$(timeout --kill-after=1 2 "${pod[@]}" exec "$cid" /bin/cat /proc/1/comm)" == postgres ]] &&
       timeout --kill-after=1 2 "${pod[@]}" exec "$cid" pg_isready -q -h 127.0.0.1 -U vk_owner -d vk_test; then
        ready=true
        break
    fi
    sleep .5
done
test "$ready" = true
verify_owned
printf "COMMENT ON DATABASE vk_test IS '%s';\n" "$marker" |     timeout --kill-after=1 5 "${pod[@]}" exec -i "$cid" psql -X -v ON_ERROR_STOP=1 -U vk_owner -d vk_test >/dev/null 2>&1
binding=$(timeout --kill-after=1 5 "${pod[@]}" port "$cid" 5432/tcp)
[[ "$binding" =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]]
port=${BASH_REMATCH[1]}
(( port >= 1024 && port <= 65535 ))
verify_owned
env -i HOME="$work" PATH=/usr/bin:/bin LANG=C.UTF-8 PYTHONDONTWRITEBYTECODE=1     PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONPATH="$PWD" VK_FIXTURE_PORT="$port"     VK_FIXTURE_PASSWORD="$pass" VK_FIXTURE_MARKER="$marker"     "$py" -B offline_tests/modelscope_test_guard.py --durable
