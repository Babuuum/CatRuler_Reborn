"""Pure T22/T23 fixture admissions, no database or real Podman."""

import asyncio
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from f6_tests.test_runtime_queue import grant_identity_fixture

ROOT = Path(__file__).resolve().parents[1]
RESOURCE = ROOT / "offline_tests" / "f6_runtime_fixture_resources.sh"


@pytest.mark.parametrize("expected", [True, False])
@pytest.mark.parametrize(
    "pair", [(False, False), (False, True), (True, False), (True, True)]
)
def test_exact_schema_fixture_grant(expected, pair):
    calls = []

    async def sql(statement):
        calls.append(statement)
        if statement.startswith("SELECT"):
            return SimpleNamespace(one=lambda: pair)
        assert (
            statement
            == "GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO synthetic_worker"
        )

    fixture = SimpleNamespace(sql=sql)
    if pair == (expected, expected):
        asyncio.run(grant_identity_fixture(fixture, "synthetic_worker", expected))
        assert len(calls) == (2 if expected else 1)
    else:
        with pytest.raises(AssertionError):
            asyncio.run(grant_identity_fixture(fixture, "synthetic_worker", expected))
        assert len(calls) == 1
    assert calls[0].count("to_regclass(") == 2


@pytest.mark.parametrize(
    ("raw", "ok"),
    [
        (b"MemAvailable: 2097151 kB\n", False),
        (b"MemAvailable: 2097152 kB\n", True),
        (b"MemTotal: 9000000 kB\nMemAvailable: 4000000 kB\n", True),
        (b"MemTotal: 9000000 kB\n", False),
        (b"MemAvailable: 4000000 kB\nMemAvailable: 4000000 kB\n", False),
        (b"MemAvailable: 4000000 MB\n", False),
        (b"MemAvailable: 4e6 kB\n", False),
        (b"MemAvailable: -4000000 kB\n", False),
        (b"MemAvailable: 4000000000000 kB\n", False),
        (b"MemAvailable: 4000000 kB extra\n", False),
        (b" MemAvailable: 4000000 kB\n", False),
        (b"MemAvailable: 4000000 kB\n MemAvailable: malformed\n", False),
    ],
)
def test_memory_gate_before_mock_podman(tmp_path, raw, ok):
    marker = tmp_path / "podman-called"
    podman = tmp_path / "podman"
    podman.write_text('#!/bin/sh\n: > "$PODMAN_MARKER"\n')
    podman.chmod(0o700)
    result = subprocess.run(
        [
            "bash",
            "-c",
            'set -eu; source "$1"; f6_runtime_memory_ok || exit 2; podman run',
            "gate",
            str(RESOURCE),
        ],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "PODMAN_MARKER": os.fspath(marker)},
        input=raw,
        capture_output=True,
        timeout=3,
        check=False,
    )
    assert result.returncode == (0 if ok else 2)
    assert marker.exists() is ok
    assert result.stdout == result.stderr == b""


def test_hosted_guards_precede_podman_and_runtime_only_capacity():
    parent = (ROOT / "offline_tests/f6_runtime_cohorts.sh").read_text()
    child = (ROOT / "offline_tests/run_publication_f6_pg.sh").read_text()
    guard = "f6_runtime_memory_ok </proc/meminfo"
    assert parent.index(guard) < parent.index("pod=(podman --remote=false)")
    assert child.count(guard) == 2
    assert child.index(guard) < child.index("pod=(podman --remote=false)")
    assert child.rindex(guard) < child.index(
        'POSTGRES_PASSWORD="$pass" timeout --kill-after=2 20'
    )
    assert child.count("pgdata_size=512m") == 1
    assert child.count("pgdata_size=256m") == 1
    assert '--tmpfs "/var/lib/postgresql/data:rw,size=$pgdata_size"' in child
    assert "--tmpfs /var/lib/postgresql/data:rw,size=256m" in child
