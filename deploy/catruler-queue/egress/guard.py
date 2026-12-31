"""Optional fixed-endpoint relay checks. Never print configuration or exceptions."""

import ipaddress
import json
import os
import re
import select
import signal
import socket
import socketserver
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

API = "api.cloudflare.com"


def protected_path(name, owner=None):
    path = Path(name)
    if not path.is_absolute():
        raise ValueError("absolute path required")
    uid = os.getuid() if owner is None else owner
    for part in (path, *path.parents):
        info = part.lstat()
        if stat.S_ISLNK(info.st_mode) or info.st_uid not in (0, uid):
            raise ValueError("unsafe owner or symlink")
        if info.st_mode & 0o022:
            raise ValueError("writable authority")
    return path


def protected(name, owner=None):
    path = protected_path(name, owner)
    if not path.is_file():
        raise ValueError("regular file required")
    return path


def addresses():
    values = {
        row[4][0] for row in socket.getaddrinfo(API, 443, type=socket.SOCK_STREAM)
    }
    if not values:
        raise ValueError("empty DNS")
    return values


def route(interface, address=None):
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,15}", interface):
        raise ValueError("invalid interface")
    link = json.loads(
        subprocess.check_output(["ip", "-j", "link", "show", "dev", interface])
    )
    if len(link) != 1 or "UP" not in link[0].get("flags", []):
        raise ValueError("interface down")
    candidates = [address] if address is not None else sorted(addresses())
    for candidate in candidates:
        parsed = ipaddress.ip_address(candidate)
        if parsed.version != 4 or not parsed.is_global:
            continue
        try:
            rows = json.loads(
                subprocess.check_output(["ip", "-4", "-j", "route", "get", candidate])
            )
        except subprocess.CalledProcessError:
            continue
        if (
            len(rows) == 1
            and rows[0].get("dev") == interface
            and rows[0].get("type", "unicast") == "unicast"
        ):
            return candidate
    raise ValueError("API IPv4 tunnel route lost")


def ssh_args(config, local_socket):
    cfg = json.loads(protected(config).read_text())
    if set(cfg) != {"ssh_config", "host", "identity", "known_hosts", "tun_interface"}:
        raise ValueError("invalid settings")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", cfg["host"]):
        raise ValueError("invalid SSH alias")
    ssh_config = protected(cfg["ssh_config"])
    identity = protected(cfg["identity"])
    if identity.stat().st_uid != os.getuid() or identity.stat().st_mode & 0o077:
        raise ValueError("unsafe key")
    known = protected(cfg["known_hosts"])
    # Deliberately narrow existing config subset: no includes, commands, forwards,
    # Match/exec, alternate authority or proxy mechanisms.
    allowed = {"host", "hostname", "user", "port", "identityfile", "hostkeyalias"}
    for line in ssh_config.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and line.split()[0].lower() not in allowed:
            raise ValueError("unsupported SSH configuration")
    address = route(cfg["tun_interface"])
    args = ["ssh", "-4", "-F", str(ssh_config), "-N", "-T"]
    options = {
        "BatchMode": "yes",
        "StrictHostKeyChecking": "yes",
        "UserKnownHostsFile": str(known),
        "GlobalKnownHostsFile": "/dev/null",
        "UpdateHostKeys": "no",
        "IdentitiesOnly": "yes",
        "IdentityAgent": "none",
        "PasswordAuthentication": "no",
        "KbdInteractiveAuthentication": "no",
        "ExitOnForwardFailure": "yes",
        "ServerAliveInterval": "5",
        "ServerAliveCountMax": "2",
        "ConnectTimeout": "5",
        "ForwardAgent": "no",
        "ForwardX11": "no",
        "PermitLocalCommand": "no",
        "LogLevel": "QUIET",
    }
    for key, value in options.items():
        args += ["-o", key + "=" + value]
    local_socket = str(local_socket)
    if (
        not local_socket.startswith("/")
        or ":" in local_socket
        or len(os.fsencode(local_socket)) > 100
    ):
        raise ValueError("unsafe local socket address")
    args += ["-i", str(identity), "-R", f"127.0.0.1:18443:{local_socket}", cfg["host"]]
    return cfg["tun_interface"], address, args


def bound_connection(interface, address):
    # Route polling alone does not prevent an off-tunnel connect between polls.
    # The kernel binds every API TCP socket to this interface before connect.
    route(interface, address)
    conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        expected = interface.encode()
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_BINDTODEVICE, expected + b"\0")
        if (
            conn.getsockopt(socket.SOL_SOCKET, socket.SO_BINDTODEVICE, 16).rstrip(b"\0")
            != expected
        ):
            raise ValueError("API socket interface mismatch")
        conn.settimeout(10)
        conn.connect((address, 443))
        return conn
    except BaseException:
        conn.close()
        raise


def bridge(left, right):
    # TLS bytes only. No inspection, alternate destination, retry, or buffering
    # beyond one bounded chunk. A complete image request may need five minutes.
    left.settimeout(15)
    right.settimeout(15)
    readers = [left, right]
    stop = time.monotonic() + 660
    while readers:
        remaining = stop - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("relay connection expired")
        readable, _, _ = select.select(readers, [], [], min(330, remaining))
        if not readable:
            raise TimeoutError("relay connection idle")
        for source in readable:
            peer = right if source is left else left
            data = source.recv(65536)
            if data:
                peer.sendall(data)
            else:
                readers.remove(source)
                peer.shutdown(socket.SHUT_WR)


class RelayHandler(socketserver.BaseRequestHandler):
    def handle(self):
        with bound_connection(self.server.interface, self.server.address) as upstream:
            bridge(self.request, upstream)


class FixedRelay(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    block_on_close = False
    request_queue_size = 8

    def __init__(self, path, interface, address):
        self.interface = interface
        self.address = address
        self.slots = threading.BoundedSemaphore(8)
        super().__init__(str(path), RelayHandler)
        os.chmod(path, 0o600)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def handle_error(self, request, client_address):
        # Never log forwarded bytes, endpoint configuration, or exceptions.
        pass


def forward(config, runtime_dir):
    runtime = protected_path(runtime_dir)
    info = runtime.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
    ):
        raise ValueError("private relay directory required")
    with tempfile.TemporaryDirectory(prefix="relay-", dir=runtime) as directory:
        path = Path(directory) / "api.sock"
        interface, address, args = ssh_args(config, path)
        route(interface, address)
        # Fail before exposing the SSH listener if kernel device binding is unsupported.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.setsockopt(
                socket.SOL_SOCKET, socket.SO_BINDTODEVICE, interface.encode() + b"\0"
            )
            if (
                probe.getsockopt(socket.SOL_SOCKET, socket.SO_BINDTODEVICE, 16).rstrip(
                    b"\0"
                )
                != interface.encode()
            ):
                raise ValueError("API device binding unavailable")
        with FixedRelay(path, interface, address) as relay:
            thread = threading.Thread(target=relay.serve_forever, daemon=True)
            thread.start()
            child = None

            def stop(*unused):
                raise SystemExit(1)

            signal.signal(signal.SIGTERM, stop)
            signal.signal(signal.SIGINT, stop)
            try:
                child = subprocess.Popen(
                    args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                )
                while child.poll() is None and thread.is_alive():
                    route(interface, address)
                    time.sleep(2)
                raise ValueError("SSH or relay exited")
            finally:
                if child is not None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                relay.shutdown()
                thread.join(timeout=3)


def queue():
    protected("/etc/hosts", owner=0)
    if addresses() != {"127.0.0.1"}:
        raise ValueError("API resolution must be exclusively fixed loopback")
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ssl.create_default_context()),
        NoRedirect(),
    )
    with opener.open(
        "https://api.cloudflare.com/client/v4/ips", timeout=10
    ) as response:
        body = response.read(1048577)
        if response.status != 200 or len(body) > 1048576:
            raise ValueError("incomplete public probe")
        if response.headers.get("Content-Length") and len(body) != int(
            response.headers["Content-Length"]
        ):
            raise ValueError("truncated response")
        payload = json.loads(body)
        if payload.get("success") is not True or not payload.get("result", {}).get(
            "ipv4_cidrs"
        ):
            raise ValueError("invalid public probe")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise ValueError("redirect denied")


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["queue"]:
            queue()
        elif len(sys.argv) == 4 and sys.argv[1] == "forward":
            forward(sys.argv[2], sys.argv[3])
        else:
            raise ValueError("invalid invocation")
    except Exception:
        sys.exit(78)
