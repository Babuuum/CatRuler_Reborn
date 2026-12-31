"""Explicit synthetic provider tests; no provider sockets and no real DB URL."""

import os
import re
import socket
import sys
from collections import Counter, defaultdict
from pathlib import Path

PURE = {
    "offline_tests/additional_generation_routes/test_expansion.py": 26,
    "offline_tests/additional_generation_routes/test_modelscope_ranked_registry.py": 7,
    "offline_tests/additional_generation_routes/test_provider_observation.py": 61,
    "offline_tests/additional_generation_routes/test_dormant_integration.py": 4,
}
DURABLE = {
    "f6_tests/test_modelscope_durable.py": 12,
    "f6_tests/test_modelscope_ranked_durable.py": 44,
}


def run(mode):
    if mode not in ("--offline", "--durable") or not __debug__:
        raise SystemExit("explicit synthetic test mode required")
    root = Path(__file__).resolve().parents[1]
    if Path.cwd().resolve() != root:
        raise SystemExit("run from exact repository root")
    port = None
    if mode == "--durable":
        raw = os.environ.get("VK_FIXTURE_PORT", "")
        password = os.environ.get("VK_FIXTURE_PASSWORD", "")
        marker = os.environ.get("VK_FIXTURE_MARKER", "")
        if (
            not re.fullmatch(r"[1-9][0-9]{0,4}", raw)
            or not 1024 <= int(raw) <= 65535
            or not re.fullmatch(r"[a-f0-9]{48}", password)
            or not re.fullmatch(r"[a-f0-9]{48}", marker)
            or password == marker
            or "F6_PG16_BIN" in os.environ
            or any(
                k.startswith("PG") or k in ("DATABASE_URL", "DB_DSN")
                for k in os.environ
            )
        ):
            raise SystemExit("exact disposable local DB tuple required")
        port = int(raw)
    elif any(
        k.startswith("VK_FIXTURE_")
        or k.startswith("PG")
        or k in ("DATABASE_URL", "DB_DSN", "F6_PG16_BIN")
        for k in os.environ
    ):
        raise SystemExit("offline mode must not receive database configuration")

    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    original_dns = socket.getaddrinfo

    def allowed(sock, address):
        if sock.family not in (socket.AF_INET, socket.AF_INET6):
            return False
        return (
            port is not None
            and sock.family == socket.AF_INET
            and type(address) is tuple
            and len(address) == 2
            and address == ("127.0.0.1", port)
        )

    def connect(sock, address):
        if not allowed(sock, address):
            raise AssertionError("synthetic fixture forbids socket connection")
        return original_connect(sock, address)

    def connect_ex(sock, address):
        if not allowed(sock, address):
            raise AssertionError("synthetic fixture forbids socket connection")
        return original_connect_ex(sock, address)

    def getaddrinfo(host, service, *args, **kwargs):
        if port is None or host != "127.0.0.1" or str(service) != str(port):
            raise AssertionError("synthetic fixture forbids DNS")
        return original_dns(host, service, *args, **kwargs)

    socket.socket.connect = connect
    socket.socket.connect_ex = connect_ex
    socket.getaddrinfo = getaddrinfo
    os.environ["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    import pytest

    collected, reports, problems = [], defaultdict(list), []

    class Census:
        def pytest_itemcollected(self, item):
            collected.append(item.nodeid)

        def pytest_deselected(self, items):
            problems.extend(item.nodeid for item in items)

        def pytest_runtest_logreport(self, report):
            reports[report.nodeid].append(report.when)
            if not report.passed or hasattr(report, "wasxfail"):
                problems.append(report.nodeid)

    expected = PURE if mode == "--offline" else DURABLE
    files = tuple(expected)
    args = [
        "-q",
        "--tb=short",
        "-c",
        "/dev/null",
        "--rootdir=.",
        "--noconftest",
        "-p",
        "no:cacheprovider",
        "-p",
        "pytest_asyncio.plugin",
        "-o",
        "xfail_strict=true",
        *files,
    ]
    try:
        status = pytest.main(args, plugins=[Census()])
    finally:
        socket.socket.connect = original_connect
        socket.socket.connect_ex = original_connect_ex
        socket.getaddrinfo = original_dns
    counts = Counter(node.partition("::")[0] for node in collected)
    if (
        status
        or problems
        or len(collected) != len(set(collected))
        or set(counts) != set(files)
        or set(reports) != set(collected)
        or any(phases != ["setup", "call", "teardown"] for phases in reports.values())
        or counts != expected
    ):
        raise SystemExit("synthetic fixture did not run all required ordinary tests")
    print("ModelScope synthetic ordinary pass census:", dict(sorted(counts.items())))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("use exactly --offline or --durable")
    run(sys.argv[1])
