#!/usr/bin/env bash
# Real protected handoff without PostgreSQL or external network access.
set -euo pipefail
test -n "${FR6_PYTHON:-}"
test "$(podman --remote=false info --format '{{.Host.Security.Rootless}}')" = true
export FR6_PREP_PARENT_NET
FR6_PREP_PARENT_NET=$(readlink /proc/self/ns/net)
exec podman unshare unshare --mount --propagation private --net bash -ceu '
    mount -t tmpfs -o mode=0755,size=16m tmpfs /run
    export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
    exec "$1" -B - "$2" <<'"'"'PY'"'"'
import os
import sys
from collections import defaultdict

import pytest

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

s = Strict()
if os.readlink("/proc/self/ns/net") == sys.argv[1] or os.geteuid() != 0:
    raise SystemExit(2)
code = pytest.main([
    "-q", "--tb=short", "-p", "no:cacheprovider", "-p", "pytest_asyncio.plugin",
    "-p", "pytest_env.plugin", "offline_tests/test_prep_handoff_subprocess.py",
    "offline_tests/test_prep_handoff_cleanup.py",
], plugins=[s])
if code:
    raise SystemExit(int(code))
if (s.bad or len(s.items) != 50 or len(set(s.items)) != 50
        or set(s.items) != set(s.phases)
        or any(phase != ["setup", "call", "teardown"] for phase in s.phases.values())):
    raise SystemExit("invalid protected handoff census")
PY
' bash "$FR6_PYTHON" "$FR6_PREP_PARENT_NET"
