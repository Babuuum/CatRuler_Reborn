#!/usr/bin/env bash
# Run only disposable synthetic FR6 tests. Never accepts an external DB URL.
set -euo pipefail
cd "$(dirname "$0")/.."
py="${FR6_PYTHON:-python3.13}"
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
